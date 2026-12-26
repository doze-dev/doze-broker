use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;
use crate::Registry;
use crate::api::{Api, Options, Request, SignIn};
use crate::store::MemoryStorage;

/// How long the test's proof takes.
const WORK: Duration = Duration::from_millis(20);

/// A check that is slow, remembers a success, and counts what it was asked.
#[derive(Default)]
struct Counting {
    begun: AtomicUsize,
    proofs: AtomicUsize,
    running: AtomicUsize,
    together: AtomicBool,
    remembered: Mutex<Vec<String>>,
}

impl SignIn for Counting {
    fn known(&self, user: &str, _: &str) -> Option<bool> {
        let known = self.remembered.lock().unwrap();
        known.iter().any(|u| u == user).then_some(true)
    }

    fn prove(&self, user: &str, password: &str) -> bool {
        if self.running.fetch_add(1, Ordering::SeqCst) > 0 {
            self.together.store(true, Ordering::SeqCst);
        }
        self.begun.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(WORK);
        self.running.fetch_sub(1, Ordering::SeqCst);
        self.proofs.fetch_add(1, Ordering::SeqCst);
        let right = password == "pw";
        if right {
            self.remembered.lock().unwrap().push(user.to_owned());
        }
        right
    }
}

/// The credentials in `header`, over `check`.
fn slow(check: &Arc<Counting>, header: &str) -> Slow {
    let auth: crate::api::Auth = Arc::<Counting>::clone(check);
    let registry = Registry::open(Box::new(MemoryStorage::default())).unwrap();
    let api = Api::new(
        Arc::new(registry),
        Options {
            auth: Some(auth),
            allowed_hosts: Vec::new(),
        },
    );
    let mut req = Request::new("GET", "/subjects");
    req.authorization = Some(header.to_owned());
    api.slow_sign_in(&mut req).unwrap()
}

/// `alice:pw` and `alice:wrong`.
const RIGHT: &str = "Basic YWxpY2U6cHc=";
const WRONG: &str = "Basic YWxpY2U6d3Jvbmc=";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn many_requests_with_the_same_right_password_make_one_proof() {
    let (check, proofs) = (Arc::new(Counting::default()), Proofs::new());
    let tries: Vec<_> = (0..20)
        .map(|_| {
            let (proofs, s) = (proofs.clone(), slow(&check, RIGHT));
            tokio::spawn(async move { proofs.check(s).await })
        })
        .collect();
    for t in tries {
        assert!(t.await.unwrap());
    }
    assert_eq!(check.proofs.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_passwords_are_worked_out_one_at_a_time_with_a_rest_between() {
    let (check, proofs) = (Arc::new(Counting::default()), Proofs::new());
    let start = Instant::now();
    let tries: Vec<_> = (0..5)
        .map(|_| {
            let (proofs, s) = (proofs.clone(), slow(&check, WRONG));
            tokio::spawn(async move { proofs.check(s).await })
        })
        .collect();
    for t in tries {
        assert!(!t.await.unwrap());
    }
    // Five proofs, and a rest after each but the last (whose answer does not wait for it).
    assert!(start.elapsed() >= WORK * 5 + WORK * REST * 4);
    assert_eq!(check.proofs.load(Ordering::SeqCst), 5);
    assert!(!check.together.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hanging_up_does_not_let_the_next_try_in_sooner() {
    let (check, proofs) = (Arc::new(Counting::default()), Proofs::new());
    let start = Instant::now();
    for turn in 1..=4 {
        let (proofs, s) = (proofs.clone(), slow(&check, WRONG));
        let hung = tokio::spawn(async move { proofs.check(s).await });
        // Gone as soon as its proof has begun.
        while check.begun.load(Ordering::SeqCst) < turn {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        hung.abort();
    }
    assert!(!check.together.load(Ordering::SeqCst));
    assert!(start.elapsed() >= (WORK + WORK * REST) * 3);
}
