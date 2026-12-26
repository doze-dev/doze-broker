//! Who a request signs in as: the basic credentials it carries, checked as the broker checks its users.
//!
//! A check may be slow on purpose (a password worked out against a SCRAM verifier), so it comes in two steps: what is
//! known at once, and a proof. The server asks [`Api::slow_sign_in`] first and bounds the proofs; [`Api::serve`] on its own
//! does both steps where it stands.

use std::sync::{Arc, PoisonError};
use std::time::Duration;

use super::{Api, Auth, Request, Response, text};
use crate::error::RegistryError;

/// Failed sign-ins from one address are answered at once up to this many in a row; after that each waits
/// [`FAILURE_STEP`] longer than the last, up to [`MAX_FAILURE_WAIT`]. A success clears the count.
const FREE_FAILURES: u32 = 5;
const FAILURE_STEP: Duration = Duration::from_millis(100);
const MAX_FAILURE_WAIT: Duration = Duration::from_secs(2);
/// Addresses remembered; past this the counts start again.
const MAX_FAIL_ADDRS: usize = 4096;

/// Checks a user and password.
pub trait SignIn: Send + Sync {
    /// Whether they are right, if that can be said at once.
    fn known(&self, user: &str, password: &str) -> Option<bool>;
    /// Whether they are right, however long it takes.
    fn prove(&self, user: &str, password: &str) -> bool;
}

/// A check that is always quick.
impl<F: Fn(&str, &str) -> bool + Send + Sync> SignIn for F {
    fn known(&self, user: &str, password: &str) -> Option<bool> {
        Some(self(user, password))
    }

    fn prove(&self, user: &str, password: &str) -> bool {
        self(user, password)
    }
}

/// Credentials that take a proof.
pub struct Slow {
    auth: Auth,
    user: String,
    password: String,
}

impl Slow {
    /// Whether they are known by now: another request may have proved the same ones meanwhile.
    #[must_use]
    pub fn known(&self) -> Option<bool> {
        self.auth.known(&self.user, &self.password)
    }

    /// The slow step.
    #[must_use]
    pub fn prove(&self) -> bool {
        self.auth.prove(&self.user, &self.password)
    }
}

impl std::fmt::Debug for Slow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Slow").finish_non_exhaustive()
    }
}

impl Api {
    /// Looks at the credentials of `req`: notes the verdict in it if there is one at once, and gives them back if they take
    /// a proof, whose verdict the caller puts in [`Request::signed_in`].
    #[must_use]
    pub fn slow_sign_in(&self, req: &mut Request) -> Option<Slow> {
        let auth = self.options.auth.as_ref()?;
        let (user, password) = text::basic(req.authorization.as_deref()?)?;
        req.signed_in = auth.known(&user, &password);
        req.signed_in.is_none().then(|| Slow {
            auth: Arc::clone(auth),
            user,
            password,
        })
    }

    /// The user a request signed in as (`""` with no authentication), or the 401 that refuses it.
    pub(super) fn sign_in(&self, req: &Request) -> Result<String, Response> {
        let creds = req.authorization.as_deref().and_then(text::basic);
        let Some(auth) = &self.options.auth else {
            return Ok(creds.map(|(u, _)| u).unwrap_or_default());
        };
        let user = creds.and_then(|(user, pass)| {
            let right = req
                .signed_in
                .or_else(|| auth.known(&user, &pass))
                .unwrap_or_else(|| auth.prove(&user, &pass));
            right.then_some(user)
        });
        let mut fails = self.fails.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(user) = user {
            fails.remove(&req.peer);
            return Ok(user);
        }
        if fails.len() >= MAX_FAIL_ADDRS {
            fails.clear();
        }
        let n = fails.entry(req.peer.clone()).or_default();
        *n = n.saturating_add(1);
        let mut resp = Response::error(&RegistryError::http(401, "Unauthorized"));
        resp.challenge = true;
        resp.delay = n.checked_sub(FREE_FAILURES).map_or(Duration::ZERO, |over| {
            (FAILURE_STEP * over).min(MAX_FAILURE_WAIT)
        });
        Err(resp)
    }
}
