//! The task that owns one group's machine: it turns requests into events, timers into events, and effects into
//! answers on the channels the requests came with.

use kafka_wire::ids::TimestampMs;
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use kafka_wire::ResponseError;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until};

use super::consumer::{Heartbeat, HeartbeatAnswer, TopicSource};
use super::events::Events;
use super::group::{Group, Kept};
use super::machine::{
    Answer, CommitRequest, Effect, Event, Force, HeartbeatRequest, JoinAnswer, JoinRequest,
    LeaveTarget, Millis, SyncRequest, TimerKey, TimerKind, Token,
};
use super::share::{ShareAnswer, ShareHeartbeat};
use super::streams::{StreamsAnswer, StreamsHeartbeat};

/// A request for the group.
pub(crate) enum Req {
    Join(JoinRequest),
    Sync(SyncRequest),
    Heartbeat(HeartbeatRequest),
    Leave(Vec<LeaveTarget>),
    Commit(CommitRequest),
    Describe,
    Delete,
    ConsumerHeartbeat(Heartbeat),
    ShareHeartbeat(ShareHeartbeat),
    StreamsHeartbeat(Box<StreamsHeartbeat>),
    TopicsChanged,
    /// A step the Lab forces.
    Force(Force),
    /// What the group has said of itself (answered by the task, not the machine).
    Events,
    /// The broker is stopping: the group's record is brought up to date, so the next run starts the group at the epoch
    /// it has now. Not answered: the reply is dropped when the record is written.
    Keep,
}

/// What a group's task says to a request.
pub(super) enum Reply {
    Answer(Answer),
    /// The group was deleted with this request queued behind the deletion: it is handed back whole, to be put to whatever
    /// group there is now.
    Retired(Req),
    /// A commit the group allows, and the group's word that nothing changes it until the [`Permit`] is dropped.
    Held(Answer, Permit),
}

/// Held by a committer the group has allowed, until its offsets are stored: the group takes no other request meanwhile.
/// The check of the committer's place and the store of its offsets are one step, as in Kafka's group coordinator, where
/// both are done under the group's lock; without it a commit allowed just before a rebalance or a deletion was stored
/// after it (offsets back for a deleted group, or a stale member's over the new owner's).
#[derive(Debug)]
pub(crate) struct Permit {
    _held: mpsc::Sender<Infallible>,
}

/// A request and where its answer goes. If the sender is dropped without an answer the request was replaced by a
/// later one and will never be answered.
pub(super) struct Command {
    pub(super) req: Req,
    pub(super) reply: oneshot::Sender<Reply>,
}

/// The timers the machine has asked for, in the order they run out.
#[derive(Default)]
struct Timers {
    by_time: BTreeMap<(Millis, u64), TimerKey>,
    by_kind: HashMap<TimerKind, (Millis, u64)>,
    arming: u64,
}

impl Timers {
    fn arm(&mut self, key: TimerKey, at: Millis) {
        self.disarm(&key.kind);
        self.arming += 1;
        self.by_kind.insert(key.kind.clone(), (at, self.arming));
        self.by_time.insert((at, self.arming), key);
    }

    fn disarm(&mut self, kind: &TimerKind) {
        if let Some(slot) = self.by_kind.remove(kind) {
            self.by_time.remove(&slot);
        }
    }

    /// When the first runs out.
    fn next(&self) -> Option<Millis> {
        self.by_time.keys().next().map(|(at, _)| *at)
    }

    /// The first, if it has run out by `now`.
    fn pop_due(&mut self, now: Millis) -> Option<TimerKey> {
        let slot = *self.by_time.keys().next().filter(|(at, _)| *at <= now)?;
        let key = self.by_time.remove(&slot)?;
        self.by_kind.remove(&key.kind);
        Some(key)
    }
}

/// Writes down what the offsets retention needs to know of a group's members.
pub(super) trait Records: Send + Sync + 'static {
    /// The group is about to have members, the longest session being `session_ms`.
    fn live(&self, session_ms: u32, protocol_type: &str, kept: &Kept) -> bool;
    /// The group has lost its last member, at `now_ms`.
    fn empty(&self, protocol_type: &str, kept: &Kept, now_ms: i64) -> bool;
}

/// How long after a failed write of the group's emptiness it is tried again.
const RETRY: Duration = Duration::from_millis(500);

/// What has been written down of the group, and what still has to be.
struct Keeper<R: Records> {
    records: R,
    /// The longest session written down.
    session: u32,
    /// The group has lost its last member and the record of that is not yet written; when to try again.
    unwritten_empty: Option<Instant>,
    /// The kind of group the record says it is ([`Kept::tag`]).
    kind: u8,
    /// The epochs the record has, for a group that keeps them up to date ([`Group::kept_epochs`]).
    epochs: Option<(i32, i32)>,
    /// The record was written as having members for the event now being taken, the group having none.
    said_live_for_nobody: bool,
    /// The protocol type the record had when the group was brought back, for a record written before any member has
    /// said one again.
    recorded_type: String,
}

/// What a group's record says of the members of the last run, for a group brought back into memory.
pub(super) struct Presumed {
    /// How long they are still presumed to be coming back.
    pub(super) left: Duration,
    /// The protocol type the record holds.
    pub(super) protocol_type: String,
}

impl<R: Records> Keeper<R> {
    /// A member is not seated before the group's record says it has members, or its commits could be stored under a
    /// record that says nobody is there and be expired as an empty group's. `false`: the record could not be written.
    fn may_seat(&mut self, group: &Group, event: &Event, topics: &dyn TopicSource) -> bool {
        // A join that will be refused seats nobody and so needs no record (one would pin the group's offsets for ever).
        let Some(seating) = group.seating(event, topics) else {
            return true;
        };
        let session = u32::try_from(seating.session_ms).unwrap_or(0);
        if group.member_count() == 0 || session > self.session {
            if !self.records.live(
                session.max(self.session),
                &seating.protocol_type,
                &seating.kept,
            ) {
                return false;
            }
            self.said_live_for_nobody = group.member_count() == 0;
            // The kind the record says is the kind that was written: a member seated with no write (its session no
            // longer than the one recorded) leaves it for `after` to bring up to date.
            self.kind = seating.kept.tag();
        }
        self.session = self.session.max(session);
        true
    }

    /// The machine has taken an event: if that took its last member, say so; if it has members, the record that it
    /// had none is out of date.
    fn after(&mut self, machine: &Group, had_members: bool) {
        // A join the record was written for and the group then refused: the record says so again, or the group would be
        // kept, and restored, as one with members it never had.
        let refused = std::mem::take(&mut self.said_live_for_nobody) && !had_members;
        if (had_members || refused) && machine.member_count() == 0 {
            self.write_empty(machine);
            self.session = 0;
        } else if machine.member_count() > 0 {
            self.unwritten_empty = None;
            // A group that has changed kind with its members in it (an upgrade, or the last member of the new protocol
            // gone) is recorded as the kind it is, or a restart would list and judge it as the other; a streams group's
            // record follows its epochs.
            let epochs = machine.kept_epochs();
            let moved = epochs.is_some() && epochs != self.epochs;
            if machine.kind_tag() != self.kind || moved {
                let kept = machine.kept();
                if self
                    .records
                    .live(self.session, machine.protocol_type().unwrap_or(""), &kept)
                {
                    self.kind = kept.tag();
                    self.epochs = epochs;
                }
            }
        }
    }

    /// Writes the record of a group with members as the group is now. While it runs the record is written as members
    /// first come and last go, not at each epoch, so this is what lets a clean stop keep the epochs.
    fn keep(&mut self, machine: &Group) {
        if machine.member_count() == 0 {
            return;
        }
        let kept = machine.kept();
        if self
            .records
            .live(self.session, machine.protocol_type().unwrap_or(""), &kept)
        {
            self.kind = kept.tag();
            self.epochs = machine.kept_epochs();
        }
    }

    fn write_empty(&mut self, machine: &Group) {
        let written = self.records.empty(
            machine.protocol_type().unwrap_or(&self.recorded_type),
            &machine.kept(),
            wall_ms(),
        );
        self.unwritten_empty = (!written).then(|| Instant::now() + RETRY);
    }
}

#[cfg(test)]
mod tests;

/// Runs the group until every sender of commands is gone.
pub(super) async fn run(
    mut machine: Group,
    mut commands: mpsc::Receiver<Command>,
    records: impl Records,
    topics: Arc<dyn TopicSource>,
    mut events: Events,
    presumed: Option<Presumed>,
) {
    let start = Instant::now();
    let now = || Millis(u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX));
    let mut waiting: HashMap<Token, oneshot::Sender<Reply>> = HashMap::new();
    let mut timers = Timers::default();
    let mut tokens = 0_u64;
    let mut keeper = Keeper {
        records,
        session: 0,
        // A group brought back with a record that says it has members has none here: they are presumed to be coming
        // back for as long as their session, and if none has by then, the record is made to say what is so. Without
        // this the record would say "has members" until someone joined, and the group's offsets would never expire.
        unwritten_empty: presumed.as_ref().map(|p| Instant::now() + p.left),
        kind: 0,
        epochs: None,
        said_live_for_nobody: false,
        recorded_type: presumed.map(|p| p.protocol_type).unwrap_or_default(),
    };
    loop {
        let wake = timers.next().map(|at| start + Duration::from_millis(at.0));
        let event = tokio::select! {
            command = commands.recv() => {
                let Some(Command { req, reply }) = command else { break };
                // What the group has said of itself is the task's to answer: no machine is asked, nothing changes.
                if matches!(req, Req::Events) {
                    reply.send(Reply::Answer(Answer::Events(events.look(now())))).ok();
                    continue;
                }
                if matches!(req, Req::Keep) {
                    keeper.keep(&machine);
                    continue;
                }
                tokens += 1;
                let token = Token(tokens);
                // Nobody waits for the answer to "the topics changed".
                if !matches!(req, Req::TopicsChanged) {
                    waiting.insert(token, reply);
                }
                event_of(token, req)
            }
            () = sleep_or_wait_forever(keeper.unwritten_empty) => {
                keeper.write_empty(&machine);
                continue;
            }
            () = sleep_or_wait_forever(wake) => match timers.pop_due(now()) {
                Some(key) => Event::Timer(key),
                None => continue,
            },
        };
        if !keeper.may_seat(&machine, &event, topics.as_ref()) {
            if let Some((token, refused)) = unavailable(&event)
                && let Some(reply) = waiting.remove(&token)
            {
                reply.send(Reply::Answer(refused)).ok();
            }
            continue;
        }
        let had_members = machine.member_count() > 0;
        let effects = machine.step(event, now(), topics.as_ref());
        keeper.after(&machine, had_members);
        let (deleted, held) = apply(effects, &mut waiting, &mut timers, &mut events);
        // A commit allowed is stored before anything else happens to the group (every sender is the permit's: `None`
        // when it is dropped, stored or not).
        if let Some(mut released) = held {
            released.recv().await;
        }
        // A group deleted while empty is gone: the registry takes it out, and nothing is left to run. What was queued
        // behind the deletion is handed back, to be put again.
        if deleted {
            commands.close();
            while let Some(Command { req, reply }) = commands.recv().await {
                reply.send(Reply::Retired(req)).ok();
            }
            break;
        }
    }
}

/// Does what the machine asked. Whether the group has been deleted, and the end of a commit's permit when one was given.
fn apply(
    effects: Vec<Effect>,
    waiting: &mut HashMap<Token, oneshot::Sender<Reply>>,
    timers: &mut Timers,
    events: &mut Events,
) -> (bool, Option<mpsc::Receiver<Infallible>>) {
    let mut deleted = false;
    let mut held = None;
    for effect in effects {
        match effect {
            Effect::Reply(token, answer) => {
                deleted |= matches!(answer, Answer::Delete(None));
                let Some(reply) = waiting.remove(&token) else {
                    continue;
                };
                let reply_with = if matches!(answer, Answer::Commit(None)) {
                    let (permit, released) = mpsc::channel(1);
                    held = Some(released);
                    Reply::Held(answer, Permit { _held: permit })
                } else {
                    Reply::Answer(answer)
                };
                // A client that went away is not told, and the group does not mind (its permit went with the reply).
                reply.send(reply_with).ok();
            }
            Effect::Forget(token) => {
                waiting.remove(&token);
            }
            Effect::Arm { key, at } => timers.arm(key, at),
            Effect::Disarm(kind) => timers.disarm(&kind),
            // Kept for the console. Nothing the group does depends on it.
            Effect::Note(note) => events.push(note),
        }
    }
    (deleted, held)
}

/// Now, in milliseconds since the Unix epoch.
fn wall_ms() -> i64 {
    TimestampMs::now().get()
}

async fn sleep_or_wait_forever(until: Option<Instant>) {
    match until {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn event_of(token: Token, req: Req) -> Event {
    match req {
        Req::Join(r) => Event::Join(token, r),
        Req::Sync(r) => Event::Sync(token, r),
        Req::Heartbeat(r) => Event::Heartbeat(token, r),
        Req::Leave(t) => Event::Leave(token, t),
        Req::Commit(r) => Event::Commit(token, r),
        Req::Describe => Event::Describe(token),
        Req::Delete => Event::Delete(token),
        Req::ConsumerHeartbeat(r) => Event::ConsumerHeartbeat(token, r),
        Req::ShareHeartbeat(r) => Event::ShareHeartbeat(token, r),
        Req::StreamsHeartbeat(r) => Event::StreamsHeartbeat(token, r),
        Req::TopicsChanged => Event::TopicsChanged,
        Req::Force(f) => Event::Force(token, f),
        // Answered before they get here.
        Req::Events | Req::Keep => Event::TopicsChanged,
    }
}

/// What a request that needed the group recorded is answered when it could not be.
fn unavailable(event: &Event) -> Option<(Token, Answer)> {
    match event {
        Event::Join(token, _) => Some((
            *token,
            Answer::Join(JoinAnswer::refused(
                ResponseError::CoordinatorNotAvailable,
                None,
            )),
        )),
        Event::ConsumerHeartbeat(token, _) => Some((
            *token,
            Answer::ConsumerHeartbeat(HeartbeatAnswer::refused(
                ResponseError::CoordinatorNotAvailable,
                "the group's members could not be recorded; try again",
            )),
        )),
        Event::ShareHeartbeat(token, _) => Some((
            *token,
            Answer::ShareHeartbeat(ShareAnswer::refused(
                ResponseError::CoordinatorNotAvailable,
                "the group's members could not be recorded; try again",
            )),
        )),
        Event::StreamsHeartbeat(token, _) => Some((
            *token,
            Answer::StreamsHeartbeat(Box::new(StreamsAnswer::refused(
                ResponseError::CoordinatorNotAvailable,
                "the group's members could not be recorded; try again",
            ))),
        )),
        _ => None,
    }
}
