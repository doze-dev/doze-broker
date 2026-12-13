//! The words of the Groups pages: the sentence under a group's name, the lag sentences, the list's rebalancing line, and the
//! console's reading of each refused write.
//!
//! The sentences say what the group machine says now and, where the broker's ring of notes has it, why the
//! newest rebalance began; a group the broker has no notes of gives no cause, and nothing is made up.

use crate::format::span_ms;
use crate::model::{GroupAttention, GroupSpan as S};
use crate::words::list_and;

/// `2.1 s`, `45 s`, `3 min`: tenths of a second below a minute.
#[must_use]
pub(crate) fn span_precise(ms: u64) -> String {
    if ms < 60_000 {
        if ms % 1000 < 100 {
            return format!("{} s", ms / 1000);
        }
        format!("{}.{} s", ms / 1000, ms % 1000 / 100)
    } else {
        span_ms(i64::try_from(ms).unwrap_or(i64::MAX))
    }
}

mod refusals;
mod story;
pub(crate) use refusals::{delete_reading, reset_reading};
pub(crate) use story::attention_sentence;

#[cfg(test)]
mod tests;
