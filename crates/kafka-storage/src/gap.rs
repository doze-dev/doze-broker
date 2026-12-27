//! Filling offsets that no record has any more with batches that hold none.
//!
//! An offset that was given to a record is never given again, so where records left the log (a damaged batch, and what was
//! cut with it) the log goes on after them. The offsets between are not left out of it: a consumer that reads up to them
//! would wait there for ever for a batch that begins further on. The batches here say that nothing is there, and where to
//! go on.

use std::io;

use kafka_wire::batch::{Batch, MOST_OFFSETS, gap};
use kafka_wire::ids::{Offset, TimestampMs};

/// The most batches written for one gap. No damage takes a log this far; a file name that says so is not believed.
const MOST: i64 = 64;

/// The batches that cover the offsets from `from` up to `to`, each with the offset it goes at, dated `at`. `None`: there
/// are too many offsets for that.
pub(crate) fn fill(
    from: Offset,
    to: Offset,
    at: TimestampMs,
) -> io::Result<Option<Vec<(Offset, Batch)>>> {
    let (mut next, to) = (from.get(), to.get());
    if to.saturating_sub(next) > MOST * MOST_OFFSETS {
        return Ok(None);
    }
    let mut out = Vec::new();
    while next < to {
        let offsets = (to - next).min(MOST_OFFSETS);
        let batch = Batch::parse_stored(gap(offsets, at)).map_err(io::Error::other)?;
        out.push((Offset::new(next).unwrap_or(from), batch));
        next += offsets;
    }
    Ok(Some(out))
}
