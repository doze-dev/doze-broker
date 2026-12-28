use std::path::Path;

use kafka_storage::sim::{Cut, DataCut, NameCut, SimFs};

use super::*;

fn rec(state: TxnState, epoch: i16) -> TxnRecord {
    let mut rec = TxnRecord::new("tx");
    rec.producer_id = 1_000;
    rec.epoch = epoch;
    rec.state = state;
    rec.partitions = vec![("t".into(), 0)];
    rec
}

const TXN: Open = Open {
    producer: 1_000,
    epoch: 4,
    first: 10,
    overtaken: false,
};

/// It and a later one of the producer, with no marker between.
const OVERTAKEN: Open = Open {
    overtaken: true,
    ..TXN
};

const AT: (&str, i32) = ("t", 0);

/// What is done with a transaction of producer 1000 at epoch 4, given what the coordinator has.
fn judged(rec: TxnRecord) -> Option<End> {
    outcome(&[rec], &TXN, AT)
}

/// A reader acts on the marker as soon as the partition is open, so it is on disk by then.
#[test]
fn the_marker_that_ends_one_is_flushed() {
    let fs = SimFs::new();
    let data = Path::new("/data");
    kafka_storage::fs::create_dirs_durably(&fs, data).unwrap();
    let meta = MetaStore::open(&fs, data).unwrap();
    let config = kafka_storage::LogConfig::default();
    let trust = kafka_storage::Trust::Vouched;
    let mut log = PartitionLog::open(fs.clone(), data.join("t-0"), config, trust).unwrap();
    let mut index = TxnIndex::default();
    index.write(TXN.producer, TXN.epoch, 0);
    let notes = DamageNotes {
        notes: tokio::sync::watch::Sender::default(),
        topic: "t".into(),
        partition: 0,
    };
    end(&mut log, &mut index, &meta, &notes);
    assert_eq!(index.open(), []);
    assert_eq!(log.end_offset().get(), 1);
    let cut = fs.power_cut(Cut {
        data: DataCut::Drop,
        names: NameCut::Durable,
        seed: 1,
    });
    let first = data.join("t-0/00000000000000000000.log");
    assert_eq!(cut.contents(&first), fs.contents(&first));
}

#[test]
fn a_transaction_the_coordinator_will_end_is_left_to_it() {
    assert_eq!(judged(rec(TxnState::Ongoing, 4)), None);
    for state in [TxnState::PrepareCommit, TxnState::PrepareAbort] {
        assert_eq!(judged(rec(state, 4)), None);
        assert_eq!(judged(rec(state, 5)), None, "the decision raised the epoch");
    }
}

/// The marker would end the later transaction too, whose records are in the log.
#[test]
fn an_older_one_of_a_producer_that_has_another_to_end_is_left_to_the_end_of_that() {
    for state in [
        TxnState::Ongoing,
        TxnState::PrepareCommit,
        TxnState::PrepareAbort,
    ] {
        let later = rec(state, 9);
        assert_eq!(
            outcome(std::slice::from_ref(&later), &OVERTAKEN, AT),
            None,
            "{state:?}"
        );
        // Nothing of the later one is in the log yet: a marker now comes before all of it.
        assert_eq!(judged(later), Some(End::Unknown), "{state:?}");
    }
}

/// The end of a transaction in other partitions brings no marker to this one.
#[test]
fn one_whose_producer_has_another_to_end_elsewhere_is_ended() {
    for state in [
        TxnState::Ongoing,
        TxnState::PrepareCommit,
        TxnState::PrepareAbort,
    ] {
        let mut elsewhere = rec(state, 4);
        elsewhere.partitions = vec![("t".into(), 1), ("u".into(), 0)];
        assert_eq!(judged(elsewhere.clone()), Some(End::Unknown), "{state:?}");
        let end = outcome(&[elsewhere], &OVERTAKEN, AT);
        assert_eq!(end, Some(End::Unknown), "{state:?}");
    }
}

/// Of two that the log holds without a marker between them, the outcome of the last says nothing about the first.
#[test]
fn overtaken_ones_with_nothing_to_come_are_aborted() {
    let abort = Some(End::Unknown);
    assert_eq!(outcome(&[], &OVERTAKEN, AT), abort, "nobody knows them");
    for state in [
        TxnState::Empty,
        TxnState::CompleteAbort,
        TxnState::CompleteCommit,
    ] {
        for epoch in [4, 5] {
            assert_eq!(outcome(&[rec(state, epoch)], &OVERTAKEN, AT), abort);
        }
    }
}

#[test]
fn one_it_will_not_end_gets_the_outcome_it_has_or_is_aborted() {
    let abort = Some(End::Unknown);
    let mut other = rec(TxnState::Ongoing, 4);
    other.producer_id = 7;
    assert_eq!(judged(other), abort);
    assert_eq!(judged(rec(TxnState::Empty, 4)), abort);
    for (state, outcome) in [
        (TxnState::CompleteAbort, Marker::Abort),
        (TxnState::CompleteCommit, Marker::Commit),
    ] {
        let decided = Some(End::Decided(outcome));
        assert_eq!(judged(rec(state, 4)), decided);
    }
    assert_eq!(judged(rec(TxnState::CompleteCommit, 5)), abort);
}

#[test]
fn an_end_that_raised_the_epoch_or_changed_the_producer_id_is_known_again() {
    let mut raised = rec(TxnState::CompleteCommit, 5);
    raised.client_version = TxnVersion::EpochBump;
    raised.last_epoch = 4;
    let committed = Some(End::Decided(Marker::Commit));
    assert_eq!(judged(raised.clone()), committed);
    raised.last_epoch = 5;
    raised.epoch = 6;
    assert_eq!(judged(raised.clone()), Some(End::Unknown), "a later one");
    raised.producer_id = 1_001;
    raised.prev_producer_id = 1_000;
    raised.epoch = 0;
    raised.last_epoch = 4;
    assert_eq!(judged(raised), committed);
}
