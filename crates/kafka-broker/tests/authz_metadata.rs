//! Metadata under ACLs: what a caller may DESCRIBE is what it sees (kafka-semantics 2.1, KafkaApis.scala 880-1002), the
//! recorded `sasl-plain` identity probe, implication, prefixes, the default, hosts, and auto-creation.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use kafka_broker::Caller;

use support::acls::{
    ALL, ALLOW, CLUSTER, CREATE, DENY, DESCRIBE, LITERAL, PREFIXED, READ, TOPIC, WRITE,
    closed_world, creation, grant, on, shown, topics_of, user,
};
use support::{Rig, rig_with, topic};

/// The fixture of `sasl-plain`: for-alice and for-bob, each described by its own user.
async fn fixture() -> Rig {
    let rig = rig_with(closed_world);
    rig.create_as_admin(vec![topic("for-alice", 1), topic("for-bob", 1)], false)
        .await;
    grant(
        &rig,
        vec![
            on("for-alice", "User:alice", DESCRIBE),
            on("for-bob", "User:bob", DESCRIBE),
        ],
    )
    .await;
    rig
}

#[tokio::test]
async fn the_recorded_identity_probe() {
    let rig = fixture().await;
    let ask = |who: Caller| {
        let rig = &rig;
        async move {
            rig.metadata_as(&who, 9, Some(&["for-alice", "for-bob"]), false)
                .await
        }
    };
    // alice: for-alice is described, for-bob is 29 with its name kept, no partitions, a zero topic id.
    let r = ask(user("alice")).await;
    assert_eq!(
        shown(&r),
        [("for-alice".into(), 0, 1), ("for-bob".into(), 29, 0)]
    );
    let denied = &r.topics[1];
    assert!(denied.topic_id.is_nil() && !denied.is_internal);
    assert!(!r.topics[0].topic_id.is_nil());
    assert_eq!(r.brokers.len(), 1, "the brokers are there whoever asks");
    // bob: the other way round. Kafka lists what is authorized first, then what is denied.
    let r = ask(user("bob")).await;
    assert_eq!(
        shown(&r),
        [("for-bob".into(), 0, 1), ("for-alice".into(), 29, 0)]
    );
    // A caller with no ACL at all gets 29 for both (the telemetry-acl probe), and a super user sees both.
    assert_eq!(
        shown(&ask(user("carol")).await),
        [("for-alice".into(), 29, 0), ("for-bob".into(), 29, 0)]
    );
    assert_eq!(
        shown(&ask(user("admin")).await),
        [("for-alice".into(), 0, 1), ("for-bob".into(), 0, 1)]
    );
}

#[tokio::test]
async fn a_topic_that_does_not_exist_is_hidden_the_same_way() {
    let rig = fixture().await;
    let r = rig
        .metadata_as(&user("carol"), 12, Some(&["for-bob", "nowhere"]), false)
        .await;
    // Denied alike for the one that exists and the one that does not: its existence is not told.
    assert_eq!(
        shown(&r),
        [("for-bob".into(), 29, 0), ("nowhere".into(), 29, 0)]
    );
    // For a caller that may describe it, a missing one is simply missing.
    grant(&rig, vec![on("nowhere", "User:carol", DESCRIBE)]).await;
    let r = rig
        .metadata_as(&user("carol"), 12, Some(&["nowhere"]), false)
        .await;
    assert_eq!(shown(&r), [("nowhere".into(), 3, 0)]);
}

#[tokio::test]
async fn a_list_of_all_topics_shows_only_those_the_caller_may_describe() {
    let rig = fixture().await;
    for (who, want) in [
        ("alice", vec!["for-alice"]),
        ("bob", vec!["for-bob"]),
        ("carol", vec![]),
        ("admin", vec!["for-alice", "for-bob"]),
    ] {
        for version in [0, 12] {
            let all = rig.metadata_as(&user(who), version, None, false).await;
            let mut names: Vec<_> = shown(&all).into_iter().map(|t| t.0).collect();
            names.sort();
            assert_eq!(names, want, "{who} v{version}");
            assert!(
                all.topics.iter().all(|t| t.error_code == 0),
                "no denied entries in a list of all"
            );
        }
    }
}

#[tokio::test]
async fn by_id_a_denied_topic_is_29_with_the_id_and_no_name() {
    let rig = fixture().await;
    let id = rig
        .metadata_as(&user("admin"), 12, Some(&["for-bob"]), false)
        .await
        .topics[0]
        .topic_id;
    let mut req = kafka_wire::messages::MetadataRequest::default();
    let mut t = kafka_wire::messages::metadata_request::MetadataRequestTopic::default();
    t.name = None;
    t.topic_id = id;
    req.topics = Some(vec![t]);
    let ask = |who: Caller, req: kafka_wire::messages::MetadataRequest| {
        let rig = &rig;
        async move {
            let kafka_wire::api::Response::Metadata(r) = rig
                .ask_as(&who, 12, kafka_wire::api::Request::Metadata(req))
                .await
            else {
                panic!()
            };
            r
        }
    };
    let r = ask(user("alice"), req.clone()).await;
    assert_eq!(
        (
            r.topics[0].error_code,
            r.topics[0].name.is_none(),
            r.topics[0].topic_id
        ),
        (29, true, id)
    );
    let r = ask(user("bob"), req).await;
    assert_eq!(
        (r.topics[0].error_code, r.topics[0].partitions.len()),
        (0, 1)
    );
}

#[tokio::test]
async fn read_write_delete_and_alter_imply_describe_but_a_deny_is_exact() {
    let rig = rig_with(closed_world);
    rig.create_as_admin(vec![topic("t", 1)], false).await;
    let ok = |r: kafka_wire::messages::MetadataResponse| r.topics[0].error_code;
    let probe = |who: &'static str| {
        let rig = &rig;
        async move { ok(rig.metadata_as(&user(who), 12, Some(&["t"]), false).await) }
    };
    grant(
        &rig,
        vec![
            on("t", "User:reader", READ),
            on("t", "User:writer", WRITE),
            on("t", "User:maker", CREATE),
        ],
    )
    .await;
    assert_eq!(probe("reader").await, 0);
    assert_eq!(probe("writer").await, 0);
    assert_eq!(probe("maker").await, 29, "CREATE implies nothing");
    // DENY READ does not deny DESCRIBE; DENY DESCRIBE does; DENY ALL does.
    grant(
        &rig,
        vec![creation((TOPIC, "t", LITERAL), "User:reader", READ, DENY)],
    )
    .await;
    assert_eq!(probe("reader").await, 0);
    grant(
        &rig,
        vec![creation(
            (TOPIC, "t", LITERAL),
            "User:reader",
            DESCRIBE,
            DENY,
        )],
    )
    .await;
    assert_eq!(probe("reader").await, 29);
    grant(
        &rig,
        vec![creation((TOPIC, "t", LITERAL), "User:writer", ALL, DENY)],
    )
    .await;
    assert_eq!(probe("writer").await, 29);
}

#[tokio::test]
async fn prefixes_wildcards_and_the_any_user_are_honoured() {
    let rig = rig_with(closed_world);
    rig.create_as_admin(
        vec![
            topic("orders-eu", 1),
            topic("orders-us", 1),
            topic("billing", 1),
        ],
        false,
    )
    .await;
    grant(
        &rig,
        vec![
            creation((TOPIC, "orders-", PREFIXED), "User:alice", DESCRIBE, ALLOW),
            on("billing", "User:*", DESCRIBE),
            creation((TOPIC, "orders-us", LITERAL), "User:alice", DESCRIBE, DENY),
        ],
    )
    .await;
    let r = rig.metadata_as(&user("alice"), 12, None, false).await;
    let mut names: Vec<_> = shown(&r).into_iter().map(|t| t.0).collect();
    names.sort();
    assert_eq!(
        names,
        ["billing", "orders-eu"],
        "the prefix allows, the literal deny wins over it"
    );
    let r = rig.metadata_as(&user("zed"), 12, None, false).await;
    assert_eq!(
        shown(&r).into_iter().map(|t| t.0).collect::<Vec<_>>(),
        ["billing"]
    );
}

#[tokio::test]
async fn the_default_applies_only_to_a_topic_nothing_covers() {
    let rig = rig_with(|c| {
        c.super_users.insert("User:admin".to_owned());
    });
    rig.create_as_admin(vec![topic("covered", 1), topic("free", 1)], false)
        .await;
    grant(&rig, vec![on("covered", "User:alice", DESCRIBE)]).await;
    // allow.everyone.if.no.acl.found is true here: bob sees `free`, not `covered`.
    let r = rig
        .metadata_as(&user("bob"), 12, Some(&["covered", "free"]), false)
        .await;
    assert_eq!(
        shown(&r),
        [("free".into(), 0, 1), ("covered".into(), 29, 0)]
    );
    // The host is part of it: an ACL for another host covers the topic and so turns the default off.
    let mut elsewhere = on("free", "User:bob", DESCRIBE);
    elsewhere.host = kafka_wire::StrBytes::from_string("9.9.9.9".to_owned());
    grant(&rig, vec![elsewhere]).await;
    let r = rig
        .metadata_as(&user("bob"), 12, Some(&["free"]), false)
        .await;
    assert_eq!(shown(&r), [("free".into(), 29, 0)]);
}

#[tokio::test]
async fn an_acl_for_a_host_applies_to_that_address_only() {
    let rig = rig_with(closed_world);
    rig.create_as_admin(vec![topic("t", 1)], false).await;
    let mut a = on("t", "User:alice", DESCRIBE);
    a.host = kafka_wire::StrBytes::from_string("10.0.0.1".to_owned());
    grant(&rig, vec![a]).await;
    let from = |ip: &str| {
        Caller::new(
            kafka_auth::Principal::user("alice"),
            Some(ip.parse().unwrap()),
        )
    };
    assert_eq!(
        rig.metadata_as(&from("10.0.0.1"), 12, Some(&["t"]), false)
            .await
            .topics[0]
            .error_code,
        0
    );
    assert_eq!(
        rig.metadata_as(&from("10.0.0.2"), 12, Some(&["t"]), false)
            .await
            .topics[0]
            .error_code,
        29
    );
    assert_eq!(
        rig.metadata_as(&Caller::anonymous(None), 12, Some(&["t"]), false)
            .await
            .topics[0]
            .error_code,
        29
    );
}

#[tokio::test]
async fn a_missing_topic_is_made_only_for_a_caller_that_may_create_it() {
    let rig = rig_with(closed_world);
    grant(
        &rig,
        vec![
            on("a", "User:maker", DESCRIBE),
            on("a", "User:maker", CREATE),
            on("b", "User:maker", DESCRIBE),
            on("c", "User:cluster", DESCRIBE),
            on("d", "User:cluster", DESCRIBE),
            creation(
                (CLUSTER, "kafka-cluster", LITERAL),
                "User:cluster",
                CREATE,
                ALLOW,
            ),
            on("e", "User:nodescribe", CREATE),
        ],
    )
    .await;
    // `a`: describe and create on the topic; `b`: describe only. The one that may not create is 29, listed after.
    let r = rig
        .metadata_as(&user("maker"), 12, Some(&["b", "a"]), true)
        .await;
    assert_eq!(
        shown(&r),
        [("a".into(), 3, 0), ("b".into(), 29, 0)],
        "the first answer says it is not there yet"
    );
    assert_eq!(topics_of(&rig).await, ["a"], "only a was made");
    // CREATE on the cluster covers every topic it may describe.
    let r = rig
        .metadata_as(&user("cluster"), 12, Some(&["c", "d"]), true)
        .await;
    assert_eq!(shown(&r), [("c".into(), 3, 0), ("d".into(), 3, 0)]);
    assert_eq!(topics_of(&rig).await, ["a", "c", "d"]);
    // CREATE without DESCRIBE: describe-denied wins, nothing is made.
    let r = rig
        .metadata_as(&user("nodescribe"), 12, Some(&["e"]), true)
        .await;
    assert_eq!(shown(&r), [("e".into(), 29, 0)]);
    assert!(!topics_of(&rig).await.contains(&"e".to_owned()));
    // A caller that did not allow auto-creation makes nothing and is not asked for CREATE.
    let r = rig
        .metadata_as(&user("maker"), 12, Some(&["b"]), false)
        .await;
    assert_eq!(shown(&r), [("b".into(), 3, 0)]);
    // The super user creates any.
    rig.metadata_as(&user("admin"), 12, Some(&["z"]), true)
        .await;
    assert!(topics_of(&rig).await.contains(&"z".to_owned()));
}
