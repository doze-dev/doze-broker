//! How much work strangers can make the registry do with passwords.
//!
//! A sign-in against a SCRAM verifier takes milliseconds of CPU, and anyone who can connect can ask for one. So one is
//! worked out at a time, for the whole registry, in the order they came; and after one that failed the next waits
//! [`REST`] times as long as it took. A flood of wrong passwords gets a fifth of one core, and the rest of the broker keeps
//! its threads: those who wait are only waiting, not holding one. A right password is remembered by whoever checks it, so
//! a client that is signed in never comes here.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Semaphore, oneshot};

use crate::api::Slow;

/// The pause after a failed proof, as a multiple of what it took.
const REST: u32 = 4;
/// The longest pause, so that a proof on a machine that was asleep does not hold up the next for long.
const MAX_REST: Duration = Duration::from_millis(200);

/// The one place where passwords are worked out.
#[derive(Debug, Clone)]
pub(crate) struct Proofs(Arc<Semaphore>);

impl Proofs {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Semaphore::new(1)))
    }

    /// Whether the credentials are right. The work and the pause after it run to their end when the caller goes away, so
    /// connecting and hanging up gains nothing.
    pub(crate) async fn check(&self, slow: Slow) -> bool {
        let Ok(turn) = Arc::clone(&self.0).acquire_owned().await else {
            return false;
        };
        // Whoever was ahead may have proved the same credentials: a client opens several connections at once.
        if let Some(known) = slow.known() {
            return known;
        }
        let (say, said) = oneshot::channel();
        tokio::spawn(async move {
            let work = tokio::task::spawn_blocking(move || {
                let start = Instant::now();
                (slow.prove(), start.elapsed())
            });
            let (right, took) = work.await.unwrap_or((false, MAX_REST));
            say.send(right).ok();
            if !right {
                tokio::time::sleep((took * REST).min(MAX_REST)).await;
            }
            drop(turn);
        });
        said.await.unwrap_or(false)
    }
}

#[cfg(test)]
mod tests;
