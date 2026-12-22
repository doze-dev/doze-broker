//! What the coordinator does with a transactional id, under its lock: take it over, end its transaction (markers on
//! disk, then the offsets), finish what a stop left half done, and abort what outlives its timeout.

use kafka_meta::{TxnRecord, TxnState, TxnVersion};
use kafka_storage::fs::Fs;
use kafka_wire::ResponseError as E;
use kafka_wire::ids::GroupId;
use kafka_wire::ids::TimestampMs;

use super::entries::{Entry, Held};
use super::rules::{self, End};
use crate::{Broker, blocking};

impl<F: Fs> Broker<F> {
    /// Changes an entry: `change` is applied to a copy of its record, the copy is stored, and only then does the entry
    /// take it. What is in memory never says more than the store does: a write that fails changes nothing, and the
    /// request is answered NOT_COORDINATOR (what Kafka answers when its transaction log cannot be appended to).
    pub(crate) async fn update_txn(
        &self,
        entry: &mut Entry,
        change: impl FnOnce(&mut TxnRecord),
    ) -> Result<(), E> {
        let mut next = entry.rec.clone();
        change(&mut next);
        next.updated_ms = TimestampMs::now().get();
        match blocking::run(|| self.meta.put_txn(&next)) {
            Ok(()) => {
                entry.rec = next;
                if let Some(at) = rules::next_step_ms(&entry.rec, self.txn_id_expiry_ms()) {
                    self.txn_alarm.set(at);
                }
                Ok(())
            }
            Err(e) => {
                tracing::error!(transactional_id = %entry.rec.id, error = %e, "transactions: could not store the state of a transaction");
                Err(E::NotCoordinator)
            }
        }
    }

    /// Drops the offsets every transaction has staged for `group`, which is being deleted (each transaction is locked in
    /// turn; one being carried out finishes first). Kafka's deletion does the same: its tombstones remove the group's
    /// pending transactional offsets, so a commit after it applies none of them.
    ///
    /// How many offsets were dropped.
    ///
    /// # Errors
    /// A transaction's record could not be stored; those before it have dropped theirs.
    pub(crate) async fn drop_staged_offsets(&self, group: &GroupId) -> Result<usize, E> {
        let mut dropped = 0;
        for entry in self.txns.all() {
            let mut e = entry.write_owned().await;
            let staged = e
                .rec
                .offsets
                .iter()
                .filter(|o| o.group == group.as_str())
                .count();
            if e.retired || staged == 0 {
                continue;
            }
            self.update_txn(&mut e, |rec| {
                rec.offsets.retain(|o| o.group != group.as_str());
            })
            .await?;
            dropped += staged;
        }
        Ok(dropped)
    }

    /// InitProducerId for a transactional id: makes the caller the owner, fences whoever held the id, and decides what
    /// was left open. The producer id and epoch it is to use.
    ///
    /// `expected` is the producer id and epoch the caller says it holds (KIP-360), if it says: they must be the id's, or
    /// the epoch before the last bump (then the answer is the one it was given and lost), else it is fenced. A caller
    /// that says none is a new owner and takes the id over.
    pub(crate) async fn init_txn_producer(
        &self,
        id: &str,
        timeout: rules::Timeout,
        expected: Option<(i64, i16)>,
    ) -> Result<(i64, i16), E> {
        let timeout_ms = timeout.to_store()?;
        let mut e = self.txns.lock_or_create(id).await;
        let made = self.init_locked(&mut e, timeout_ms, expected).await;
        // An id that could not be given its first producer was made in memory for this request and never stored: it
        // goes again, so that what is in memory does not say more than the store does.
        if made.is_err() && e.rec.producer_id < 0 {
            e.retired = true;
            self.txns
                .remove(id, tokio::sync::OwnedRwLockWriteGuard::rwlock(&e));
        }
        made
    }

    /// [`Self::init_txn_producer`] with the id's entry locked.
    async fn init_locked(
        &self,
        e: &mut Entry,
        timeout_ms: i32,
        expected: Option<(i64, i16)>,
    ) -> Result<(i64, i16), E> {
        rules::expected_is_current(&e.rec, expected)?;
        match e.rec.state {
            TxnState::Empty if e.rec.producer_id < 0 => {
                let producer = self.next_txn_producer_id()?;
                self.update_txn(e, |rec| rec.producer_id = producer).await?;
            }
            // An abort that raised the epoch already fences whoever had it: carried out as it was decided (Kafka answers
            // CONCURRENT_TRANSACTIONS until its markers are written, and then bumps).
            TxnState::PrepareAbort if e.rec.client_version == TxnVersion::EpochBump => {
                self.finish_txn(e, false).await?;
            }
            TxnState::Ongoing | TxnState::PrepareAbort => {
                // The previous owner's transaction is aborted; its markers carry the new epoch.
                self.abort_fencing(e).await?;
            }
            TxnState::PrepareCommit => self.finish_txn(e, true).await?,
            _ => {}
        }
        let step = rules::init(&e.rec, expected)?;
        let fresh = match step {
            rules::Init::Rotate { .. } => Some(self.next_txn_producer_id()?),
            // Asked again: the same identity, and the id is made ready as for any InitProducerId.
            rules::Init::Again | rules::Init::Bump { .. } => None,
        };
        self.update_txn(e, |rec| {
            match (step, fresh) {
                (rules::Init::Rotate { last }, Some(producer)) => {
                    rec.prev_producer_id = rec.producer_id;
                    rec.producer_id = producer;
                    rec.epoch = 0;
                    rec.last_epoch = last;
                }
                (rules::Init::Bump { last }, _) => {
                    rec.epoch = rec.epoch.saturating_add(1);
                    rec.last_epoch = last;
                }
                _ => {}
            }
            rec.state = TxnState::Empty;
            rec.timeout_ms = timeout_ms;
            rec.next_producer_id = -1;
            rec.partitions.clear();
            rec.groups.clear();
            rec.offsets.clear();
        })
        .await?;
        Ok((e.rec.producer_id, e.rec.epoch))
    }

    fn next_txn_producer_id(&self) -> Result<i64, E> {
        blocking::run(|| self.meta.next_producer_id()).map_err(|e| {
            tracing::error!(error = %e, "transactions: could not allocate a producer id");
            E::NotCoordinator
        })
    }

    /// Aborts an open transaction and fences its producer by raising the epoch first, so the markers (and whatever the
    /// old producer tries next) carry the new one: at the `transaction.version` the broker finalizes ([`rules::fence`]).
    pub(crate) async fn abort_fencing(&self, e: &mut Entry) -> Result<(), E> {
        let level = self.config.transaction_version;
        let next = self.next_if_exhausted(&e.rec, level)?;
        let now = TimestampMs::now().get();
        self.update_txn(e, |rec| rules::fence(rec, level, next, now))
            .await?;
        // The abort is now at a higher epoch: a marker an earlier attempt left at the old one does not stand for it.
        // Every partition is given the marker of this epoch, which is what fences the old owner there.
        e.marked.clear();
        self.finish_txn(e, false).await
    }

    /// The producer id a decision that raises the epoch hands over to, if the epoch it raises is the last of its producer
    /// id. Chosen before the decision is stored, and stored with it.
    fn next_if_exhausted(&self, rec: &TxnRecord, level: TxnVersion) -> Result<Option<i64>, E> {
        if level == TxnVersion::EpochBump && rules::exhausted(rec.epoch) {
            self.next_txn_producer_id().map(Some)
        } else {
            Ok(None)
        }
    }

    /// EndTxn: the producer's decision to commit or abort, at the transaction version of the request (EndTxn v5 raises the
    /// epoch, [`rules::end_bumping`]; v0 to v4 keep it, [`rules::end`]). A decision, once stored, is never changed and never
    /// answered as its opposite. On success, the producer id and epoch the producer is to go on with.
    pub(crate) async fn end_txn(
        &self,
        id: &str,
        (producer, epoch): (i64, i16),
        commit: bool,
        version: TxnVersion,
    ) -> Result<(i64, i16), E> {
        let Some(mut e) = self.txns.lock(id).await else {
            return Err(E::InvalidProducerIdMapping);
        };
        let step = match version {
            TxnVersion::EpochBump => rules::end_bumping(&e.rec, producer, epoch, commit),
            TxnVersion::Classic => match rules::owns(&e.rec, producer, epoch) {
                Some(refused) => End::Answer(Some(refused)),
                None => rules::end(&e.rec, commit),
            },
        };
        match step {
            End::Answer(Some(refused)) => return Err(refused),
            End::Answer(None) => {}
            End::Decide { commit } => {
                let next = self.next_if_exhausted(&e.rec, version)?;
                let now = TimestampMs::now().get();
                self.update_txn(&mut e, |rec| match version {
                    TxnVersion::EpochBump => rules::decide_bumping(rec, commit, next, now),
                    TxnVersion::Classic => rules::decide_classic(rec, commit),
                })
                .await?;
                self.finish_txn(&mut e, commit).await?;
            }
            End::Finish { decided, asked } => {
                self.finish_txn(&mut e, decided).await?;
                // The other decision was made, and has been carried out.
                if asked != decided {
                    return Err(E::InvalidTxnState);
                }
            }
        }
        Ok((e.rec.producer_id, e.rec.epoch))
    }

    /// Finishes what a stop left half done: a transaction whose decision was stored is carried out. One still open is
    /// left open, as in Kafka: its producer may be alive and retrying across the restart, and aborting it would fence
    /// that producer for good. Its timeout runs from when it began, as it did before the stop (Kafka does the same), so
    /// one whose
    /// producer is gone is aborted by the sweeper.
    pub async fn recover_transactions(&self) {
        for entry in self.txns.all() {
            let mut e = entry.write().await;
            let outcome = match e.rec.state {
                TxnState::PrepareCommit => self.finish_txn(&mut e, true).await,
                TxnState::PrepareAbort => self.finish_txn(&mut e, false).await,
                _ => Ok(()),
            };
            if let Err(code) = outcome {
                tracing::error!(transactional_id = %e.rec.id, ?code, "transactions: could not finish a transaction left from before the restart");
            }
        }
    }

    /// One look at the transactions: a decision that could not be carried out is carried out when it can be, and an open
    /// transaction past its timeout is aborted, which raises the epoch so that a producer that was only slow finds
    /// itself fenced instead of writing into a transaction that is already decided.
    pub async fn sweep_transactions(&self) {
        self.expire_txn_ids().await;
        for entry in self.txns.all() {
            let (decided, expired) = {
                let e = entry.read().await;
                (
                    matches!(
                        e.rec.state,
                        TxnState::PrepareCommit | TxnState::PrepareAbort
                    ),
                    rules::expired(&e.rec, TimestampMs::now().get()),
                )
            };
            if !decided && !expired {
                continue;
            }
            let mut e = entry.write().await;
            match e.rec.state {
                TxnState::PrepareCommit => {
                    self.finish_txn(&mut e, true).await.ok();
                }
                TxnState::PrepareAbort => {
                    self.finish_txn(&mut e, false).await.ok();
                }
                TxnState::Ongoing if rules::expired(&e.rec, TimestampMs::now().get()) => {
                    tracing::info!(transactional_id = %e.rec.id, timeout_ms = e.rec.timeout_ms, "transactions: aborting a transaction that timed out");
                    if let Err(code) = self.abort_fencing(&mut e).await {
                        tracing::error!(transactional_id = %e.rec.id, ?code, "transactions: could not abort a timed-out transaction");
                    }
                }
                _ => {}
            }
        }
    }
}

impl<F: Fs> Broker<F> {
    /// Takes the transaction of `id` for reading, to be held across the appends of one Produce request: it keeps the
    /// transaction from being ended between a batch's check and its append. Taken once for the whole request, and not for
    /// each partition: a lock that is waited for again while an earlier hold of it is kept would wait behind a writer
    /// that is itself waiting for the first, and neither would ever go on (the lock queues in order).
    pub(crate) async fn hold_txn(&self, id: Option<&str>) -> Option<Held> {
        let id = id.filter(|id| !id.is_empty())?;
        loop {
            // An entry forgotten while this waited for it is not the id's any more: look the id up again.
            let held = self.txns.get(id)?.read_owned().await;
            if !held.retired {
                return Some(std::sync::Arc::new(held));
            }
        }
    }

    /// [`Self::hold_txn`] for a Produce of KIP-890's second part (v12 on), which adds its partitions to the transaction by
    /// writing to them: the partitions of `adding` (each with a transactional batch from `who`) that the open transaction
    /// does not have are added and stored first, as Kafka's broker asks its coordinator to (`AddPartitionsToTxnManager`,
    /// `ADD_PARTITION`; a transaction that is not open is begun), and the transaction is then held for reading as for any
    /// Produce, in the same hold. The second value is the coordinator's refusal, which each of those partitions is to be
    /// answered with. An id nobody owns is left to [`Self::check_txn_batch`].
    pub(crate) async fn hold_txn_adding(
        &self,
        id: Option<&str>,
        who: (i64, i16),
        adding: Vec<(String, i32)>,
    ) -> (Option<Held>, Option<E>) {
        let Some(id) = id.filter(|id| !id.is_empty()) else {
            return (None, None);
        };
        let Some(mut e) = self.txns.lock(id).await else {
            return (None, None);
        };
        let there = adding.iter().all(|(t, p)| rules::holds(&e.rec, (t, *p)));
        let refused = match rules::may_add(&e.rec, who.0, who.1, there) {
            rules::Adding::Refused(code) => Some(code),
            rules::Adding::There => None,
            rules::Adding::Store => {
                let now = TimestampMs::now().get();
                self.update_txn(&mut e, |rec| {
                    rules::add(rec, adding, TxnVersion::EpochBump, now);
                })
                .await
                .err()
            }
        };
        (Some(std::sync::Arc::new(e.downgrade())), refused)
    }

    /// The check a transactional batch has to pass: the request must name the transactional id, the producer must own it,
    /// a transaction must be open, and the partition must have been added to it. `held` is [`Self::hold_txn`] of the id;
    /// `version` the Produce's, which decides the codes ([`rules::may_write`]).
    pub(crate) fn check_txn_batch(
        id: Option<&str>,
        held: Option<&Held>,
        who: (i64, i16),
        at: (&str, i32),
        version: i16,
    ) -> Result<(), (E, &'static str)> {
        if id.is_none_or(str::is_empty) {
            return Err((
                E::InvalidTxnState,
                "a transactional batch must come in a produce request that names the transactional id",
            ));
        }
        let Some(held) = held else {
            return Err((
                E::InvalidProducerIdMapping,
                "no producer owns that transactional id",
            ));
        };
        rules::may_write(&held.rec, who.0, who.1, at, version).map_err(|code| (code, why(code)))
    }
}

/// The message a refused transactional batch is answered with.
pub(crate) fn why(code: E) -> &'static str {
    match code {
        E::InvalidTxnState | E::TransactionAbortable => {
            "the partition was not added to an open transaction"
        }
        E::ConcurrentTransactions | E::NotEnoughReplicas => {
            "the transaction is being ended; try again"
        }
        _ => "the producer id and epoch are not the ones that own the transactional id",
    }
}

/// How soon a decision whose markers could not be written is tried again.
pub(crate) const CHECK_EVERY: std::time::Duration = std::time::Duration::from_millis(500);

impl<F: Fs> Broker<F> {
    /// `transactional.id.expiration.ms`, in milliseconds.
    pub(super) fn txn_id_expiry_ms(&self) -> i64 {
        i64::try_from(self.config.transactional_id_expiration.as_millis()).unwrap_or(i64::MAX)
    }

    /// Asks for a look again after [`CHECK_EVERY`]: a decision could not be carried out.
    pub(super) fn retry_txns_soon(&self) {
        let retry = i64::try_from(CHECK_EVERY.as_millis()).unwrap_or(i64::MAX);
        self.txn_alarm
            .set(TimestampMs::now().get().saturating_add(retry));
    }

    /// Sets the alarm to the soonest next step of every transaction there is. A decision still not carried out (its markers
    /// could not be written) is tried again after [`CHECK_EVERY`].
    async fn schedule_transactions(&self) {
        let limit = self.txn_id_expiry_ms();
        for entry in self.txns.all() {
            let e = entry.read().await;
            match rules::next_step_ms(&e.rec, limit) {
                Some(at) => self.txn_alarm.set(at),
                None => self.retry_txns_soon(),
            }
        }
    }
}

impl<F: Fs + Send + Sync + 'static> Broker<F> {
    /// Looks at the transactions when one of them next has a step due (see `crate::alarm`), as long as the broker lives.
    /// Parked, with no timer, while there is no transactional id.
    pub fn start_transactions(self: &std::sync::Arc<Self>) -> tokio::task::JoinHandle<()> {
        let broker = std::sync::Arc::downgrade(self);
        let bell = self.txn_alarm.bell();
        self.background.spawn(|stop| async move {
            loop {
                let next = match broker.upgrade() {
                    Some(b) => b.txn_alarm.next_ms(),
                    None => break,
                };
                if next == i64::MAX {
                    if stop.unless_stopping(bell.notified()).await.is_none() {
                        break;
                    }
                    continue;
                }
                let now = TimestampMs::now().get();
                if now < next {
                    let wait = u64::try_from(next.saturating_sub(now)).unwrap_or(u64::MAX);
                    let rung = stop.unless_stopping(async {
                        tokio::select! {
                            () = tokio::time::sleep(std::time::Duration::from_millis(wait)) => {}
                            () = bell.notified() => {}
                        }
                    });
                    if rung.await.is_none() {
                        break;
                    }
                    continue;
                }
                let Some(broker) = broker.upgrade() else {
                    break;
                };
                broker.woke();
                broker.txn_alarm.clear();
                broker.sweep_transactions().await;
                broker.schedule_transactions().await;
            }
        })
    }
}
