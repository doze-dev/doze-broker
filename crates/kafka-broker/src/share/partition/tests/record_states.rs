//! The record-state table in `partition.rs`, checked move by move; and an acknowledgement sent again (a client's resend
//! after a timeout) changing nothing, above all not the delivery count.

use super::*;

use RecordState::{Acknowledged as Ack, Acquired as Acq, Archived as Arc_, Available as Av};

const STATES: [RecordState; 4] = [Av, Acq, Ack, Arc_];

/// Where a move lands below the delivery limit and at it; `None` where it is refused.
type Landing = (Option<RecordState>, Option<RecordState>);

/// From each state, where a move to each state (columns as [`STATES`]) lands below the delivery limit and at it; `None`
/// where the move is refused. It is the table in `partition.rs`.
#[rustfmt::skip]
const TABLE: [(RecordState, [Landing; 4]); 4] = [
    // from    to Available           to Acquired            to Acknowledged        to Archived
    //         (below, at the limit)
    (Av,   [(None, None),           (Some(Acq), Some(Acq)), (None, None),           (None, None)]),
    (Acq,  [(Some(Av), Some(Arc_)), (None, None),           (Some(Ack), Some(Ack)), (Some(Arc_), Some(Arc_))]),
    (Ack,  [(None, None),           (None, None),           (None, None),           (None, None)]),
    (Arc_, [(None, None),           (None, None),           (None, None),           (None, None)]),
];

#[test]
fn every_move_from_every_record_state_is_the_tables() {
    let max = LIMITS.max_delivery;
    let at_limit = i16::try_from(max).unwrap();
    for (from, row) in TABLE {
        for (to, (below, at)) in STATES.into_iter().zip(row) {
            for (count, want) in [(1, below), (at_limit, at)] {
                let rec = Rec::new(from, count);
                for step in [Count::Same, Count::Increase] {
                    let got = rec.moved(to, step, max, None);
                    assert_eq!(
                        got.as_ref().map(|r| r.state),
                        want,
                        "{from:?} to {to:?}, delivered {count} times"
                    );
                    if let Some(r) = got {
                        let counted = step == Count::Increase && r.state != Arc_;
                        assert_eq!(r.count, count + i16::from(counted), "the delivery count");
                        assert_eq!(r.until, None, "a move ends any lock");
                    }
                }
            }
        }
    }
}

/// Acknowledges as the broker does: on a refusal the share-partition is put back as it was, on success the start moves on.
fn as_the_broker(
    p: &mut SharePartition,
    batches: &[AckBatch],
    now: i64,
) -> Result<Acked, AckError> {
    let before = p.clone();
    let r = p.acknowledge("m", batches, now, &LIMITS);
    match &r {
        Ok(_) => {
            p.advance();
        }
        Err(_) => *p = before,
    }
    r
}

#[test]
fn an_acknowledgement_sent_again_changes_nothing_and_counts_no_delivery() {
    let log = [(0, 4), (5, 9)];
    for kind in [ACCEPT, RELEASE, REJECT, RENEW, GAP] {
        let mut p = SharePartition::new(0, 0);
        fetch(&mut p, "m", &log, 500, 0);
        let batches = [ack(0, 4, &[kind])];
        as_the_broker(&mut p, &batches, 1_000).unwrap();
        let once = p.clone();
        let again = as_the_broker(&mut p, &batches, 1_000);
        assert_eq!(
            p, once,
            "type {kind} twice: the second changed the partition"
        );
        // Records that moved the start on are below it now, and an acknowledgement of them is passed over (Kafka's
        // `batch.lastOffset < startOffset`); records still in flight refuse a second move.
        match again {
            Ok(acked) => assert!(!acked.changed, "type {kind} twice: counted as a change"),
            Err(e) => assert_eq!(e.code, E::InvalidRecordState, "type {kind}"),
        }
    }
    // The resend most likely to double-count: a release, then a fetch. The record comes back on its second delivery.
    let mut p = SharePartition::new(0, 0);
    fetch(&mut p, "m", &log, 500, 0);
    let release = [ack(0, 4, &[RELEASE])];
    as_the_broker(&mut p, &release, 0).unwrap();
    as_the_broker(&mut p, &release, 0).unwrap_err();
    assert_eq!(ranges(&fetch(&mut p, "n", &log, 500, 0)), [(0, 4, 2)]);
}

#[test]
fn a_lock_that_runs_out_or_a_member_that_goes_counts_once() {
    let mut p = SharePartition::new(0, 0);
    fetch(&mut p, "m", &[(0, 4)], 500, 0);
    assert!(p.expire(LIMITS.lock_ms, &LIMITS).changed);
    let once = p.clone();
    assert!(
        !p.expire(LIMITS.lock_ms, &LIMITS).changed,
        "nothing left to lapse"
    );
    assert_eq!(p, once);
    let mut p = SharePartition::new(0, 0);
    fetch(&mut p, "m", &[(0, 4)], 500, 0);
    assert!(p.release_member("m", &LIMITS).changed);
    let once = p.clone();
    assert!(
        !p.release_member("m", &LIMITS).changed,
        "it holds nothing now"
    );
    assert_eq!(p, once);
}
