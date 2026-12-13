//! The broker's background tasks (the sweepers, the cleaner, the transaction coordinator's alarm, the share locks, the
//! closer of quiet partitions): spawned here, so that a stop can end them before it closes the partitions they use.
//!
//! A task is told to stop only where it waits for its next pass ([`Stop::unless_stopping`]), never in the middle of
//! one: a pass that is running finishes (the cleaner's gives up early by `Broker::stop_cleaning`), and the stop waits
//! for it. A pass that began before the stop and asks for a partition after the registry has stopped is refused, and
//! ends.

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Every background task the broker started, and the signal that ends them.
#[derive(Debug, Default)]
pub(crate) struct Background {
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl Background {
    /// Starts `task`, handing it the stop it is to wait on.
    pub(crate) fn spawn<T>(&self, task: impl FnOnce(Stop) -> T) -> JoinHandle<()>
    where
        T: Future<Output = ()> + Send + 'static,
    {
        self.tasks.spawn(task(Stop(self.stop.clone())))
    }

    /// Tells every task to stop and waits until each has: the pass one is in finishes first. A second call returns at
    /// once.
    pub(crate) async fn stop(&self) {
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

/// What a background task waits on besides its own reason to wake.
#[derive(Debug, Clone)]
pub(crate) struct Stop(CancellationToken);

impl Stop {
    /// Waits for `wait` unless the broker begins to stop first: `None` then, and the task ends.
    pub(crate) async fn unless_stopping<T>(&self, wait: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.0.cancelled() => None,
            done = wait => Some(done),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use super::*;

    /// A task stops at its wait, a pass under way is finished before the stop returns, and a second stop is harmless.
    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_each_task_at_its_wait_and_waits_for_a_pass_under_way() {
        let background = Background::default();
        let passes = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&passes);
        background.spawn(|stop| async move {
            while stop
                .unless_stopping(tokio::time::sleep(Duration::from_secs(1)))
                .await
                .is_some()
            {
                // A pass that takes time: the stop waits for it.
                tokio::time::sleep(Duration::from_millis(500)).await;
                counted.fetch_add(1, Ordering::SeqCst);
            }
        });
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        background.stop().await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            1,
            "the pass under way finished"
        );
        background.stop().await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(passes.load(Ordering::SeqCst), 1, "and no pass began after");
    }

    /// The broker's stop ends every background task before it closes the partitions: none is left running, holding the
    /// broker and free to open a partition the stop has closed. (They used to run on until the process ended.)
    #[tokio::test]
    async fn the_brokers_stop_ends_its_background_tasks() {
        let fs = kafka_storage::sim::SimFs::new();
        let broker = Arc::new(crate::Broker::open(fs, crate::Config::new("/data".into())).unwrap());
        let handles = [
            broker.start_offsets_sweeper(),
            broker.start_transactions(),
            broker.start_share_locks(),
            broker.start_log_sweeper(),
            broker.start_log_cleaner(),
            broker.start_partition_closer(),
        ];
        broker.shutdown().await.unwrap();
        for (n, handle) in handles.iter().enumerate() {
            assert!(
                handle.is_finished(),
                "task {n} still running after the stop"
            );
        }
        broker.shutdown().await.unwrap();
    }
}
