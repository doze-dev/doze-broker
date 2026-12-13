//! How a partition's lag is drawn: the bar beside it. The lag itself is `kafka_wire::lag`'s.

use kafka_wire::lag::Lag;

/// How full a partition's bar is, in whole per cent: the share of the log end that is behind, at least 2 for any lag (so it is
/// seen) and 100 at most. Zero for a group that is not behind.
#[must_use]
pub(crate) fn bar_percent(lag: Lag, end: Option<i64>) -> u8 {
    let (Lag::Behind(n), Some(end)) = (lag, end) else {
        return 0;
    };
    if end <= 0 {
        return 100;
    }
    let share = i128::from(n) * 100 / i128::from(end);
    u8::try_from(share.clamp(2, 100)).unwrap_or(100)
}
