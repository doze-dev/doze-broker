//! A batch that holds no records and covers a run of offsets: what a log has where records it once held are gone and
//! cannot come back.
//!
//! Compaction leaves the same thing of a batch whose records it removes. Every Kafka client reads past one: it holds
//! nothing, and the next offset to ask for is the one after its last.

use bytes::{BufMut, Bytes, BytesMut};

use super::layout::{CRC, HEADER_LEN, crc_of};
use crate::ids::TimestampMs;

/// The most offsets one batch covers: its last offset is told from its first in 31 bits.
pub const MOST_OFFSETS: i64 = i32::MAX as i64;

/// A batch of no records that covers `offsets` of them (at least one, at most [`MOST_OFFSETS`]), dated `at`. The base
/// offset is 0: the log gives the offset.
#[must_use]
pub fn gap(offsets: i64, at: TimestampMs) -> Bytes {
    let offsets = i32::try_from(offsets).unwrap_or(i32::MAX).max(1);
    let mut b = BytesMut::with_capacity(HEADER_LEN);
    b.put_i64(0); // baseOffset
    b.put_i32(49); // batchLength: the header less the two fields it does not count
    b.put_i32(-1); // partitionLeaderEpoch, set by the log
    b.put_i8(2); // magic
    b.put_u32(0); // crc, below
    b.put_u16(0); // attributes: no compression, CreateTime, not transactional
    b.put_i32(offsets - 1); // lastOffsetDelta
    b.put_i64(at.get());
    b.put_i64(at.get());
    b.put_i64(-1); // producerId
    b.put_i16(-1); // producerEpoch
    b.put_i32(-1); // baseSequence
    b.put_i32(0); // no records
    let crc = crc_of(&b);
    if let Some(dst) = b.get_mut(CRC..CRC + 4) {
        dst.copy_from_slice(&crc.to_be_bytes());
    }
    b.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{Batch, Peek};

    #[test]
    fn it_is_a_whole_stored_batch_of_no_records_that_ends_where_it_should() {
        for offsets in [1, 10, MOST_OFFSETS] {
            let bytes = gap(offsets, TimestampMs::from_wire(7));
            assert_eq!(bytes.len(), HEADER_LEN);
            let peek = Peek::read_verified(&bytes).unwrap();
            assert_eq!(peek.record_count, 0);
            assert_eq!(peek.next_offset(), Some(offsets));
            assert!(peek.producer.is_none());
            let batch = Batch::parse_stored(bytes).unwrap();
            assert_eq!(batch.each_record(1024, |_| {}).ok(), Some(()));
        }
    }
}
