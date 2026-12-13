//! The world's docks: the rows of a topic's wire and of a group's wire, each with its window.
#![allow(clippy::too_many_lines, clippy::too_many_arguments)] // tables of the world's rows

use super::{Spec, at, now, steady_rows, window, wr};
use crate::model::{GroupWireView, WireClass, WireQuery, WireRow, WireWindow};

/// The rows of a topic's dock and its window.
#[must_use]
pub fn topic_wire(topic: &str) -> (Vec<WireRow>, WireWindow) {
    let rows: Vec<WireRow> = steady_rows()
        .into_iter()
        .filter(|r| r.topics.iter().any(|t| t == topic))
        .collect();
    (rows.clone(), window(rows.len().max(1), 2000))
}

/// The rows of a group's wire (rows of its own for `fulfilment`) and its window.
#[must_use]
pub fn group_wire(q: &WireQuery) -> GroupWireView {
    let group = q.group.as_str();
    let g = |id, t, api, v, target: &str, sub: &str, class, code, detail: &str, ms| {
        let mut r = wr(&Spec {
            id,
            time: t,
            client: "fulfilment",
            tag: "py",
            api,
            version: v,
            target: group,
            sub: Some(sub),
            class,
            code,
            detail,
            took_ms: ms,
        });
        let _ = target;
        r.group = Some(group.to_owned());
        r.topics = vec![];
        r
    };
    let rows = vec![
        g(
            7,
            "22:14:21.900",
            "Heartbeat",
            4,
            "",
            "member fulfilment-py-1, generation 30",
            WireClass::Told,
            27,
            "",
            1,
        ),
        g(
            6,
            "22:14:19.400",
            "LeaveGroup",
            5,
            "",
            "by fulfilment-py-2",
            WireClass::Done,
            0,
            "",
            1,
        ),
        g(
            5,
            "22:14:14.000",
            "OffsetCommit",
            9,
            "",
            "payments.settled 0 to 2",
            WireClass::Done,
            0,
            "",
            5,
        ),
        g(
            4,
            "22:14:13.600",
            "Heartbeat",
            4,
            "",
            "members py-1 and py-2, generation 30",
            WireClass::Done,
            0,
            "",
            1,
        ),
        g(
            3,
            "22:09:04.900",
            "SyncGroup",
            5,
            "",
            "member fulfilment-py-1 (leader) sends the assignment",
            WireClass::Done,
            0,
            "",
            21,
        ),
        g(
            2,
            "22:09:02.600",
            "JoinGroup",
            9,
            "",
            "member fulfilment-py-2, the group moves to generation 30",
            WireClass::Done,
            0,
            "",
            1302,
        ),
        g(
            1,
            "19:44:52.800",
            "OffsetCommit",
            9,
            "",
            "member fulfilment-py-1, generation 28",
            WireClass::Refused,
            22,
            "Specified generation id is not valid.",
            1,
        ),
    ];
    let mut rows = rows;
    if let Some(h) = rows.get_mut(3) {
        h.count = 71;
        h.last_ms = Some(h.at_ms);
        h.at_ms = at("22:09:13.600");
    }
    let all = rows.len();
    let refused = rows
        .iter()
        .filter(|r| r.class == WireClass::Refused)
        .count();
    let kind = |api: &str| match q.kind.as_str() {
        "join" => matches!(api, "JoinGroup" | "SyncGroup" | "LeaveGroup"),
        "commits" => api == "OffsetCommit",
        "heartbeats" => api == "Heartbeat",
        _ => true,
    };
    rows.retain(|r| kind(r.api) && (!q.refused_only || r.class == WireClass::Refused));
    GroupWireView {
        group: group.to_owned(),
        query: q.clone(),
        rows,
        window: window(7, 2000),
        now_ms: now(),
        all,
        refused,
    }
}
