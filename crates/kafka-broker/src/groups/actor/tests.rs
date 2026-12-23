//! What the group's keeper writes down, and when: a record is written when a group gets its first member or a longer
//! session, not for each member that joins.

use std::sync::Mutex;

use bytes::Bytes;
use kafka_wire::Uuid;
use kafka_wire::ids::MemberId;

use super::super::consumer::{self, Heartbeat, TopicInfo, TopicSource, Topics};
use super::super::group::{Group, Kept, Settings};
use super::super::machine::{Event, IdSource, JoinRequest, Millis, Protocol, Token};
use super::{Keeper, Records};

#[derive(Default)]
struct Counting(Mutex<(u32, u32)>);

impl Records for Counting {
    fn live(&self, _: u32, _: &str, _: &Kept) -> bool {
        self.0.lock().unwrap().0 += 1;
        true
    }
    fn empty(&self, _: &str, _: &Kept, _: i64) -> bool {
        self.0.lock().unwrap().1 += 1;
        true
    }
}

struct One;

impl TopicSource for One {
    fn topics(&self) -> Topics {
        Topics::new([TopicInfo {
            name: "t".into(),
            id: Uuid::from_u128(1),
            partitions: 2,
        }])
    }
}

fn ids() -> IdSource {
    let mut n = 0;
    Box::new(move |_| {
        n += 1;
        MemberId::new(&format!("made-{n}")).unwrap()
    })
}

fn join(member: &str) -> Event {
    Event::Join(
        Token(0),
        JoinRequest {
            reason: None,
            member_id: MemberId::new(member),
            instance: None,
            protocol_type: "consumer".into(),
            protocols: vec![Protocol {
                name: "range".into(),
                metadata: Bytes::from_static(&[0, 0, 0, 0, 0, 1, 0, 1, b't', 255, 255, 255, 255]),
            }],
            session_ms: 10_000,
            rebalance_ms: 30_000,
            client_id: "c".into(),
            client_host: "/127.0.0.1".into(),
            issued: true,
            id_first: false,
            rights: None,
        },
    )
}

/// A member of the new protocol joining, subscribed to `t`.
fn new_member(member: &str) -> Heartbeat {
    Heartbeat {
        group: "g".into(),
        member_id: MemberId::new(member),
        version: 1,
        epoch: 0,
        instance: None,
        rack: None,
        rebalance_ms: 60_000,
        subscribed: Some(vec!["t".to_owned()]),
        regex: None,
        assignor: None,
        owned: Some(Vec::new()),
        client_id: "consumer".into(),
        client_host: "/127.0.0.1".into(),
        rights: None,
    }
}

#[test]
fn a_record_is_written_for_a_groups_first_member_and_not_for_each_classic_member_that_joins_a_consumer_group()
 {
    let mut group = Group::classic(Settings {
        initial_delay_ms: 0,
        consumer: consumer::Config {
            session_ms: 45_000,
            assign_interval_ms: 0,
        },
        ids,
    });
    let mut keeper = Keeper {
        records: Counting::default(),
        session: 0,
        unwritten_empty: None,
        kind: 0,
        epochs: None,
        said_live_for_nobody: false,
        recorded_type: String::new(),
    };
    let step = |keeper: &mut Keeper<Counting>, group: &mut Group, event: Event| {
        let had = group.member_count() > 0;
        assert!(keeper.may_seat(group, &event, &One));
        let _ = group.step(event, Millis(1_000), &One);
        keeper.after(group, had);
    };
    step(&mut keeper, &mut group, join("a"));
    // A member of the new protocol upgrades the group: its record becomes the consumer group's, once.
    step(
        &mut keeper,
        &mut group,
        Event::ConsumerHeartbeat(Token(0), new_member("n")),
    );
    let written = keeper.records.0.lock().unwrap().0;
    // Classic members of the same session join the consumer group: nothing new is written for them.
    for i in 0..20 {
        step(&mut keeper, &mut group, join(&format!("c{i}")));
    }
    assert_eq!(keeper.records.0.lock().unwrap().0, written);
}

/// What was last written as the record of a group with members: its kind.
#[derive(Default)]
struct LastKind(Mutex<Option<u8>>);

impl Records for LastKind {
    fn live(&self, _: u32, _: &str, kept: &Kept) -> bool {
        *self.0.lock().unwrap() = Some(kept.tag());
        true
    }
    fn empty(&self, _: &str, _: &Kept, _: i64) -> bool {
        true
    }
}

#[test]
fn a_classic_group_upgraded_by_a_member_whose_session_is_no_longer_is_recorded_as_a_consumer_group()
{
    // The consumer session is the classic member's own: seating the new member writes nothing for the session, so
    // the change of kind must be written for itself.
    let mut group = Group::classic(Settings {
        initial_delay_ms: 0,
        consumer: consumer::Config {
            session_ms: 10_000,
            assign_interval_ms: 0,
        },
        ids,
    });
    let mut keeper = Keeper {
        records: LastKind::default(),
        session: 0,
        unwritten_empty: None,
        kind: 0,
        epochs: None,
        said_live_for_nobody: false,
        recorded_type: String::new(),
    };
    let mut step = |event: Event| {
        let had = group.member_count() > 0;
        assert!(keeper.may_seat(&group, &event, &One));
        let _ = group.step(event, Millis(1_000), &One);
        keeper.after(&group, had);
    };
    step(join("a"));
    step(Event::ConsumerHeartbeat(Token(0), new_member("n")));
    assert_eq!(*keeper.records.0.lock().unwrap(), Some(1));
}

/// Keeps the protocol type an empty record was written with.
#[derive(Default)]
struct LastType(Mutex<Option<String>>);

impl Records for LastType {
    fn live(&self, _: u32, _: &str, _: &Kept) -> bool {
        true
    }
    fn empty(&self, protocol_type: &str, _: &Kept, _: i64) -> bool {
        *self.0.lock().unwrap() = Some(protocol_type.to_owned());
        true
    }
}

/// A group brought back from its record with nobody seated has no protocol type of its own yet: the record written
/// when the wait for the last run's members is over keeps the one it had.
#[test]
fn a_record_written_as_empty_before_anyone_is_back_keeps_its_protocol_type() {
    let group = Group::classic(Settings {
        initial_delay_ms: 0,
        consumer: consumer::Config {
            session_ms: 10_000,
            assign_interval_ms: 0,
        },
        ids,
    });
    let mut keeper = Keeper {
        records: LastType::default(),
        session: 0,
        unwritten_empty: None,
        kind: 0,
        epochs: None,
        said_live_for_nobody: false,
        recorded_type: "consumer".to_owned(),
    };
    keeper.write_empty(&group);
    assert_eq!(
        keeper.records.0.lock().unwrap().as_deref(),
        Some("consumer")
    );
}
