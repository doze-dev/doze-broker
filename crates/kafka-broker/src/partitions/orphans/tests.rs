use super::*;

const AT: (&str, i32) = ("t", 0);

fn rec(state: TxnState, epoch: i16) -> TxnRecord {
    let mut rec = TxnRecord::new("tx");
    rec.producer_id = 1_000;
    rec.epoch = epoch;
    rec.state = state;
    rec.partitions = vec![("t".into(), 0)];
    rec
}

/// What is done with a transaction of producer 1000 at epoch 4, given what the coordinator has.
fn judged(rec: TxnRecord) -> Option<Marker> {
    let txn = Open {
        producer: 1_000,
        epoch: 4,
        first: 10,
    };
    outcome(&[rec], &txn, AT)
}

#[test]
fn a_transaction_the_coordinator_will_end_is_left_to_it() {
    assert_eq!(judged(rec(TxnState::Ongoing, 4)), None);
    for state in [TxnState::PrepareCommit, TxnState::PrepareAbort] {
        assert_eq!(judged(rec(state, 4)), None);
        assert_eq!(judged(rec(state, 5)), None, "the decision raised the epoch");
    }
}

#[test]
fn one_it_will_not_end_gets_the_outcome_it_has_or_is_aborted() {
    let abort = Some(Marker::Abort);
    assert_eq!(judged(rec(TxnState::Ongoing, 5)), abort, "a later one");
    let mut elsewhere = rec(TxnState::Ongoing, 4);
    elsewhere.partitions = vec![("t".into(), 1)];
    assert_eq!(judged(elsewhere), abort, "not in this partition");
    let mut other = rec(TxnState::Ongoing, 4);
    other.producer_id = 7;
    assert_eq!(judged(other), abort);
    assert_eq!(judged(rec(TxnState::Empty, 4)), abort);
    assert_eq!(judged(rec(TxnState::CompleteAbort, 4)), abort);
    assert_eq!(
        judged(rec(TxnState::CompleteCommit, 4)),
        Some(Marker::Commit)
    );
    assert_eq!(judged(rec(TxnState::CompleteCommit, 5)), abort);
}

#[test]
fn an_end_that_raised_the_epoch_or_changed_the_producer_id_is_known_again() {
    let mut raised = rec(TxnState::CompleteCommit, 5);
    raised.client_version = TxnVersion::EpochBump;
    raised.last_epoch = 4;
    assert_eq!(judged(raised.clone()), Some(Marker::Commit));
    raised.last_epoch = 5;
    raised.epoch = 6;
    assert_eq!(judged(raised.clone()), Some(Marker::Abort), "a later one");
    raised.producer_id = 1_001;
    raised.prev_producer_id = 1_000;
    raised.epoch = 0;
    raised.last_epoch = 4;
    assert_eq!(judged(raised), Some(Marker::Commit));
}
