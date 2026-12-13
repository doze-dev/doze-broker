//! The console's reading of each refused group write.

use kafka_wire::ResponseError as E;

use super::span_ms;
use crate::model::{GroupHead, GroupSpan as S, RefusalStep};

fn members_now(h: &GroupHead) -> String {
    match h.members.len() {
        1 => "1 member now".to_owned(),
        n => format!("{n} members now"),
    }
}

fn leave_step(h: &GroupHead, then: &str) -> RefusalStep {
    let who = if h.members.len() == 1 {
        h.members.first().map_or_else(String::new, |m| m.id.clone())
    } else {
        format!("the {} members", h.members.len())
    };
    let session = h
        .members
        .iter()
        .map(|m| m.session_ms)
        .max()
        .filter(|s| *s > 0)
        .map(|s| span_ms(i64::try_from(s).unwrap_or(0)));
    RefusalStep {
        blocking: true,
        title: then.to_owned(),
        sub: match session {
            Some(s) => format!("{who} leaves, or its {s} session runs out."),
            None => format!("{who} leaves, or its session runs out."),
        },
        value: members_now(h),
    }
}

/// The rule and the steps for a reset that Kafka refused.
#[must_use]
pub(crate) fn reset_reading(h: &GroupHead, code: i16) -> (Vec<S>, Vec<RefusalStep>) {
    match E::try_from_code(code) {
        Some(E::UnknownMemberId | E::IllegalGeneration | E::RebalanceInProgress) => (
            vec![S::text(format!(
                "A commit with no generation, which is what a reset is, is accepted only while the group has no members. {} {}, so Kafka asks which member is committing.",
                h.id,
                match h.members.len() {
                    0 => "has none now".to_owned(),
                    1 => format!(
                        "has one, {}",
                        h.members.first().map_or("", |m| m.id.as_str())
                    ),
                    n => format!("has {n}"),
                }
            ))],
            vec![
                leave_step(h, "1. Stop the app"),
                RefusalStep {
                    blocking: false,
                    title: "2. The group is Empty, and the same reset is accepted".to_owned(),
                    sub: "The preview shows each partition before anything is sent.".to_owned(),
                    value: String::new(),
                },
                RefusalStep {
                    blocking: false,
                    title: "3. Start the app again".to_owned(),
                    sub: "It resumes from the new offsets.".to_owned(),
                    value: String::new(),
                },
            ],
        ),
        _ => (
            vec![S::text(
                "Kafka answered the commit with this code, and nothing was stored.",
            )],
            Vec::new(),
        ),
    }
}

/// The rule and the steps for a group delete that Kafka refused.
#[must_use]
pub(crate) fn delete_reading(h: &GroupHead, code: i16) -> (Vec<S>, Vec<RefusalStep>) {
    match E::try_from_code(code) {
        Some(E::NonEmptyGroup) => (
            vec![S::text(
                "DeleteGroups checks in this order: a group with members is refused; an empty one is deleted with its offsets; a group with nothing in it is not found (GROUP_ID_NOT_FOUND, 69).",
            )],
            vec![RefusalStep {
                blocking: true,
                title: "Every member has to leave".to_owned(),
                sub: "Stop the app, or wait out its session after it dies.".to_owned(),
                value: members_now(h),
            }],
        ),
        Some(E::GroupIdNotFound) => (
            vec![S::text(
                "The group has no members, no committed offsets and no record: there is nothing to delete.",
            )],
            Vec::new(),
        ),
        _ => (
            vec![S::text(
                "Kafka answered the delete with this code, and nothing was deleted.",
            )],
            Vec::new(),
        ),
    }
}
