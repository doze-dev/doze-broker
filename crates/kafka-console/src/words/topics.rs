//! The words of the topic pages: lists, timeouts, retention and the broker's errors. The sentences that held a live number are
//! gone: their numbers are metric slots.

use crate::format::span_ms;

/// `0 and 2`, `0, 1 and 3`, `5`.
#[must_use]
pub fn list_and<T: ToString>(items: &[T]) -> String {
    let all: Vec<String> = items.iter().map(ToString::to_string).collect();
    match all.split_last() {
        None => String::new(),
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

/// The sentence for a read the broker refused.
#[must_use]
pub fn read_refused(code: i16) -> String {
    let why = match code {
        29 => " The console's principal may describe this topic but not read it.",
        1 => " The offset asked for is outside the log.",
        56 => " The partition is offline after a failed flush.",
        _ => "",
    };
    format!("The broker refused the read: {}.{why}", crate::recorder::errors::named(code))
}

/// `7 d`, or `for ever` for -1.
#[must_use]
pub fn retention(ms: i64) -> String {
    if ms < 0 {
        "for ever".to_owned()
    } else {
        span_ms(ms)
    }
}

#[cfg(test)]
mod tests;
