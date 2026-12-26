//! Whether a password that was sent whole (HTTP Basic, for the schema registry) is a user's: anyone who can log in to the
//! broker is let in, and nobody else.
//!
//! A user whose password is held (PLAIN is offered) is compared with it. For anyone else there is only a SCRAM verifier,
//! and checking a password against that is thousands of hashes, on purpose. An HTTP client sends its password with every
//! request, so a proof that succeeded is remembered for [`REMEMBERED`]: not the password, but an HMAC of it under a key
//! made at start that never leaves this process. It stands only while the verifier it was made against is in force, so a
//! changed or deleted user is out at once.
//!
//! The check comes in two steps, so that a caller can bound the slow one: [`PasswordCheck::known`] answers what needs no
//! proof, and [`PasswordCheck::prove`] does the work. A failed try is not remembered: whoever guesses never sends the same
//! one twice.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use zeroize::Zeroizing;

use crate::authenticator::Authenticator;
use crate::credentials::CredentialsError;
use crate::crypto;
use crate::scram::keys::ITERATIONS;
use crate::scram::{Kind, Verifier};

/// How long a proof is remembered, from when it was made and not from when it was last used.
pub const REMEMBERED: Duration = Duration::from_secs(5 * 60);

/// A password that was proved to be a user's.
struct Proven {
    /// The HMAC of the password under the key of this process.
    tag: Zeroizing<[u8; 32]>,
    /// What it was proved against. Weak: the keys of a deleted user are not kept alive from here.
    verifier: Weak<Verifier>,
    at: Instant,
}

/// The check of a password sent whole. Shared by every request.
pub struct PasswordCheck {
    authenticator: Arc<Authenticator>,
    key: Zeroizing<[u8; 32]>,
    /// At most one for each user there is: only a success is kept.
    proven: Mutex<HashMap<String, Proven>>,
}

impl PasswordCheck {
    /// The check for the users of `authenticator`, by the mechanisms it offers.
    ///
    /// # Errors
    /// [`CredentialsError::NoEntropy`] if the system has no random bytes to give the key.
    pub fn new(authenticator: Arc<Authenticator>) -> Result<Self, CredentialsError> {
        let mut key = Zeroizing::new([0u8; 32]);
        getrandom::fill(&mut *key).map_err(|_| CredentialsError::NoEntropy)?;
        Ok(Self {
            authenticator,
            key,
            proven: Mutex::default(),
        })
    }

    /// Whether `password` is `user`'s, if that can be said without a proof; `None` if it takes [`PasswordCheck::prove`].
    #[must_use]
    pub fn known(&self, user: &str, password: &str, now: Instant) -> Option<bool> {
        if user.is_empty() || password.is_empty() {
            return Some(false);
        }
        let users = self.authenticator.users();
        let held = users.bootstrap().password(user.as_bytes());
        if let Some(held) = held {
            return Some(crypto::ct_eq(password.as_bytes(), held.expose()));
        }
        let verifiers = self.verifiers(user);
        if verifiers.is_empty() && self.answers_strangers_at_once() {
            return Some(false);
        }
        let mut proven = self.proven.lock().unwrap_or_else(PoisonError::into_inner);
        proven.retain(|_, p| now.saturating_duration_since(p.at) < REMEMBERED);
        let p = proven.get(user)?;
        let in_force = p
            .verifier
            .upgrade()
            .is_some_and(|was| verifiers.iter().any(|v| Arc::ptr_eq(v, &was)));
        (in_force && crypto::ct_eq(&*self.tag(password), &*p.tag)).then_some(true)
    }

    /// Whether `password` is `user`'s, worked out from the SCRAM verifiers: milliseconds of work, for a thread that may be
    /// kept that long. A user there is not costs the same as a wrong password. A success is remembered.
    #[must_use]
    pub fn prove(&self, user: &str, password: &str, now: Instant) -> bool {
        let verifiers = self.verifiers(user);
        if verifiers.is_empty() {
            let kind = self.kinds().next().unwrap_or(Kind::Sha256);
            // Kept from the optimiser: the work is the point.
            std::hint::black_box(Zeroizing::new(kind.salted_password(
                password.as_bytes(),
                user.as_bytes(),
                ITERATIONS,
            )));
            return false;
        }
        let Some(right) = verifiers
            .iter()
            .find(|v| v.password_is_right(password.as_bytes()))
        else {
            return false;
        };
        let p = Proven {
            tag: self.tag(password),
            verifier: Arc::downgrade(right),
            at: now,
        };
        self.proven
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(user.to_owned(), p);
        true
    }

    /// The SCRAM mechanisms that are offered, the cheaper hash first.
    fn kinds(&self) -> impl Iterator<Item = Kind> + '_ {
        Kind::ALL
            .into_iter()
            .filter(|k| self.authenticator.offers(k.mechanism()))
    }

    /// The verifiers that may let `user` in. A configured user's were all made from one password, so one is enough; a
    /// stored user may have a password for each mechanism.
    fn verifiers(&self, user: &str) -> Vec<Arc<Verifier>> {
        let users = self.authenticator.users();
        let most = if users.is_bootstrap(user) { 1 } else { 2 };
        self.kinds()
            .filter_map(|k| users.verifier(k, user))
            .take(most)
            .collect()
    }

    /// Whether a name nobody has is refused without a proof. It is where a configured user's wrong password is too (their
    /// passwords are held), or where no SCRAM is offered: a slow answer there would itself say something.
    fn answers_strangers_at_once(&self) -> bool {
        use crate::principal::Mechanism;
        self.authenticator.offers(Mechanism::Plain) || self.kinds().next().is_none()
    }

    fn tag(&self, password: &str) -> Zeroizing<[u8; 32]> {
        Zeroizing::new(crypto::hmac_sha256(&*self.key, &[password.as_bytes()]))
    }

    /// How many proofs are remembered.
    #[cfg(test)]
    fn remembered(&self) -> usize {
        self.proven
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl fmt::Debug for PasswordCheck {
    /// Nothing of what is remembered.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PasswordCheck").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
