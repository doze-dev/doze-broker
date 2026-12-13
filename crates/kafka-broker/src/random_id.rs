//! Sixteen random bytes for an id the broker issues (a member id, a client instance id). Without randomness two ids must
//! still differ: a count and the time will do for a local broker.

use std::sync::atomic::{AtomicU64, Ordering};

use kafka_wire::ids::TimestampMs;

/// Random bytes, or a count and the time when the system has no randomness to give.
pub(crate) fn random_id() -> [u8; 16] {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut bytes = [0_u8; 16];
    if getrandom::fill(&mut bytes).is_err() {
        let count = COUNTER.fetch_add(1, Ordering::Relaxed);
        bytes[..8].copy_from_slice(&count.to_be_bytes());
        bytes[8..].copy_from_slice(&TimestampMs::now().get().to_be_bytes());
    }
    bytes
}
