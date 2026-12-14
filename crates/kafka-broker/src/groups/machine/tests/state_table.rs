//! The state table in `machine.rs`, checked: every event from every state, from one fixed group in each, and the state
//! it leaves. Then the events a client may send again (a retry after a timeout) are sent twice: the second changes
//! nothing the first did not.

use super::*;

/// The events of the table, in its columns' order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ev {
    JoinNew,
    JoinFollower,
    JoinLeader,
    SyncLeader,
    SyncFollower,
    Heartbeat,
    LeaveOne,
    LeaveAll,
    Commit,
    Describe,
    Delete,
    SessionRunsOut,
    RebalanceDeadline,
    ForceRebalance,
}

const EVENTS: [Ev; 14] = [
    Ev::JoinNew,
    Ev::JoinFollower,
    Ev::JoinLeader,
    Ev::SyncLeader,
    Ev::SyncFollower,
    Ev::Heartbeat,
    Ev::LeaveOne,
    Ev::LeaveAll,
    Ev::Commit,
    Ev::Describe,
    Ev::Delete,
    Ev::SessionRunsOut,
    Ev::RebalanceDeadline,
    Ev::ForceRebalance,
];

use State::{CompletingRebalance as C, Empty as E, PreparingRebalance as P, Stable as S};

/// The table: from each state, the state each event leaves the group in (columns as [`EVENTS`]). It is the table in
/// `machine.rs`, with E Empty, P PreparingRebalance, C CompletingRebalance and S Stable.
#[rustfmt::skip]
const TABLE: [(State, [State; 14]); 4] = [
    // from   JoinNew JoinF JoinL SyncL SyncF Hbeat Leave1 LeaveAll Commit Descr Delete Session Deadline Force
    (E,      [P,      E,    E,    E,    E,    E,    E,     E,       E,     E,    E,     E,      E,       E]),
    (P,      [P,      P,    P,    P,    P,    P,    P,     E,       P,     P,    P,     P,      C,       P]),
    (C,      [P,      C,    C,    S,    C,    C,    P,     E,       C,     C,    C,     P,      C,       P]),
    (S,      [P,      S,    P,    S,    S,    S,    P,     E,       S,     S,    S,     P,      S,       P]),
];

/// A group in `state`: members `m1` (the leader) and `m2` at generation 1, but for `Empty` (nobody) and `PreparingRebalance`
/// (a third member, `m3`, has joined a stable group and waits for the other two).
fn in_state(state: State) -> Group {
    let g = match state {
        State::Empty => Group::new(100),
        State::Stable => stable(2),
        State::CompletingRebalance => {
            let mut g = Group::new(100);
            g.join(join_request(None, &["range"]));
            g.join(join_request(None, &["range"]));
            g.advance(500);
            g
        }
        State::PreparingRebalance => {
            let mut g = stable(2);
            g.join(join_request(None, &["range"]));
            g
        }
    };
    assert_eq!(g.machine.state(), state, "the fixture");
    g
}

fn send(g: &mut Group, ev: Ev) {
    let generation = g.machine.generation();
    match ev {
        Ev::JoinNew => {
            g.join(join_request(None, &["range"]));
        }
        Ev::JoinFollower => {
            g.join(join_request(Some("m2"), &["range"]));
        }
        Ev::JoinLeader => {
            g.join(join_request(Some("m1"), &["range"]));
        }
        Ev::SyncLeader => {
            g.sync("m1", generation, &[("m1", "a1"), ("m2", "a2")]);
        }
        Ev::SyncFollower => {
            g.sync("m2", generation, &[]);
        }
        Ev::Heartbeat => {
            g.heartbeat("m2", generation);
        }
        Ev::LeaveOne => {
            g.leave(&["m2"]);
        }
        Ev::LeaveAll => {
            let all: Vec<String> = g
                .machine
                .member_ids()
                .iter()
                .map(ToString::to_string)
                .collect();
            let all: Vec<&str> = all.iter().map(String::as_str).collect();
            g.leave(&all);
        }
        Ev::Commit => {
            g.commit(Some("m2"), generation);
        }
        Ev::Describe => {
            g.send(Event::Describe);
        }
        Ev::Delete => {
            g.send(Event::Delete);
        }
        Ev::SessionRunsOut => fire(g, TimerKind::Session(id("m2"))),
        Ev::RebalanceDeadline => fire(g, TimerKind::Rebalance),
        Ev::ForceRebalance => {
            g.send(|t| Event::Force(t, Force::Rebalance));
        }
    }
}

/// Fires the timer of `kind` that counts; with none set, a stale key, as one already on its way would be.
fn fire(g: &mut Group, kind: TimerKind) {
    let key = g.timer(&kind).map_or(
        TimerKey {
            kind,
            generation: 0,
        },
        |(_, key)| key,
    );
    g.fire(key);
}

#[test]
fn every_event_from_every_state_leaves_the_group_where_the_table_says() {
    for (from, row) in TABLE {
        for (ev, to) in EVENTS.into_iter().zip(row) {
            let mut g = in_state(from);
            send(&mut g, ev);
            assert_eq!(g.machine.state(), to, "{ev:?} from {from:?}");
        }
    }
}

/// What a repeated request must not change.
fn seen(g: &Group) -> (State, i32, Vec<MemberId>, Option<MemberId>, Option<String>) {
    let m = &g.machine;
    (
        m.state(),
        m.generation(),
        m.member_ids(),
        m.leader().cloned(),
        m.protocol().map(str::to_owned),
    )
}

#[test]
fn a_request_sent_again_changes_nothing_the_first_did_not() {
    let again = [
        Ev::JoinFollower,
        Ev::SyncLeader,
        Ev::SyncFollower,
        Ev::Heartbeat,
        Ev::LeaveOne,
        Ev::LeaveAll,
        Ev::Commit,
        Ev::Describe,
        Ev::Delete,
        Ev::ForceRebalance,
    ];
    for (from, _) in TABLE {
        for ev in again {
            let mut g = in_state(from);
            send(&mut g, ev);
            let once = seen(&g);
            send(&mut g, ev);
            assert_eq!(seen(&g), once, "{ev:?} twice from {from:?}");
        }
    }
}
