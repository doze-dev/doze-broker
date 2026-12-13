//! The world's clients: the Clients drawer, the first-request page, and Home's strip.
#![allow(clippy::too_many_lines, clippy::too_many_arguments)] // tables of the world's rows

use super::{Spec, at, now, wr};
use crate::model::{ClientRow, ClientsView, FirstView, WireClass};

/// The Clients drawer.
#[must_use]
pub fn clients() -> ClientsView {
    let row = |c: &str,
               tag: &str,
               sw: &str,
               peer: &str,
               more: usize,
               apis: &[(&'static str, i16)],
               age_s: i64| ClientRow {
        client: c.to_owned(),
        tag: Some(tag.to_owned()),
        software: (!sw.is_empty()).then(|| sw.to_owned()),
        peer: Some(peer.to_owned()),
        more,
        apis: apis.to_vec(),
        principal: "User:ANONYMOUS".to_owned(),
        last_ms: now() - age_s * 1000,
        requests: 100,
        errors: 0,
    };
    ClientsView {
        now_ms: now(),
        connections: 12,
        rows: vec![
            row(
                "payments",
                "go",
                "franz-go",
                "127.0.0.1:50388",
                3,
                &[
                    ("Produce", 9),
                    ("OffsetCommit", 9),
                    ("ConsumerGroupHeartbeat", 0),
                ],
                1,
            ),
            row(
                "catalog",
                "go",
                "",
                "127.0.0.1:50391",
                0,
                &[("Produce", 9), ("Metadata", 12)],
                3,
            ),
            row(
                "fulfilment",
                "py",
                "confluent-kafka (librdkafka)",
                "127.0.0.1:50402",
                1,
                &[
                    ("Fetch", 12),
                    ("JoinGroup", 9),
                    ("LeaveGroup", 5),
                    ("Heartbeat", 4),
                ],
                2,
            ),
            row(
                "orders",
                "go",
                "sarama",
                "127.0.0.1:50412",
                1,
                &[("Produce", 9), ("AddPartitionsToTxn", 4), ("EndTxn", 4)],
                3,
            ),
            row(
                "notifications",
                "ts",
                "kafkajs",
                "127.0.0.1:50420",
                0,
                &[("Produce", 9), ("Fetch", 12), ("Heartbeat", 4)],
                40,
            ),
            row(
                "search-indexer",
                "go",
                "",
                "127.0.0.1:50431",
                0,
                &[("Fetch", 12), ("OffsetCommit", 9), ("Heartbeat", 4)],
                7,
            ),
            row(
                "image-worker",
                "go",
                "",
                "127.0.0.1:50444",
                0,
                &[("Metadata", 12)],
                360,
            ),
            row(
                "report-job",
                "py",
                "",
                "127.0.0.1:50452",
                0,
                &[("Fetch", 12)],
                6720,
            ),
            row(
                "admin-cli",
                "kcat",
                "librdkafka",
                "127.0.0.1:50731",
                0,
                &[("Produce", 9), ("Metadata", 12), ("ApiVersions", 3)],
                4,
            ),
        ],
    }
}

/// The first-request page.
#[must_use]
pub fn first() -> FirstView {
    let a = wr(&Spec {
        id: 1,
        time: "21:52:07.118",
        client: "admin-cli",
        tag: "kcat",
        api: "ApiVersions",
        version: 3,
        target: "-",
        sub: None,
        class: WireClass::Done,
        code: 0,
        detail: "Kafka 4 profile",
        took_ms: 1,
    });
    let m = wr(&Spec {
        id: 2,
        time: "21:52:07.121",
        client: "admin-cli",
        tag: "kcat",
        api: "Metadata",
        version: 12,
        target: "all topics",
        sub: None,
        class: WireClass::Done,
        code: 0,
        detail: "9 topics",
        took_ms: 1,
    });
    FirstView {
        client: "admin-cli".into(),
        software: Some("librdkafka".into()),
        peer: Some("127.0.0.1:50731".into()),
        first_ms: at("21:52:07.118"),
        rows: vec![m, a],
        all_answered: true,
        refused: 0,
        topics_listed: Some(9),
        profile: "Kafka 4 profile".into(),
        listen: "127.0.0.1:9092".into(),
        versions: vec![("ApiVersions", 3), ("Metadata", 12)],
        produce: crate::words::live::first_produce("127.0.0.1:9092", "admin-cli"),
    }
}

/// Home's strip in the world: nine apps on a wire that reaches back to 19:12, the last request a second ago.
#[must_use]
pub fn spoke() -> crate::model::SpokeView {
    crate::model::SpokeView {
        apps: 9,
        requests: 2000,
        oldest_ms: Some(at("19:12:00.000")),
        last_ms: Some(now() - 1000),
        ago_ms: Some(1000),
        last_client: Some("fulfilment".to_owned()),
    }
}
