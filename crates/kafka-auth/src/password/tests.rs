use std::num::NonZeroU32;
use std::time::Duration;

use super::*;
use crate::credentials::Credentials;
use crate::principal::Mechanism::{self, Plain, ScramSha256, ScramSha512};
use crate::users::Users;

/// A check over a broker that offers `mechanisms` to alice, configured at start.
fn check(mechanisms: &[Mechanism]) -> PasswordCheck {
    let pairs = [("alice".to_owned(), "alice-secret".to_owned())];
    let users = Users::derive(Credentials::new(pairs).unwrap(), mechanisms).unwrap();
    let authenticator = Authenticator::over(mechanisms, Arc::new(users)).unwrap();
    PasswordCheck::new(Arc::new(authenticator)).unwrap()
}

/// Stores `password` as `user`'s for `kind`, as `AlterUserScramCredentials` does.
fn store(c: &PasswordCheck, kind: Kind, user: &str, password: &str) {
    let rounds = NonZeroU32::new(4096).unwrap();
    let verifier = Verifier::derive(kind, password.as_bytes(), user.as_bytes(), rounds);
    let users = c.authenticator.users();
    users.replace_stored(users.stored().with(user, verifier));
}

/// The whole check, as a caller that does not mind waiting makes it.
fn signs_in(c: &PasswordCheck, user: &str, password: &str) -> bool {
    let now = Instant::now();
    c.known(user, password, now)
        .unwrap_or_else(|| c.prove(user, password, now))
}

const ALL: [&[Mechanism]; 5] = [
    &[Plain],
    &[ScramSha256],
    &[ScramSha512],
    &[ScramSha256, ScramSha512],
    &[Plain, ScramSha256],
];

#[test]
fn a_configured_user_signs_in_whatever_mechanisms_are_offered() {
    for mechanisms in ALL {
        let c = check(mechanisms);
        assert!(signs_in(&c, "alice", "alice-secret"), "{mechanisms:?}");
        for (user, password) in [
            ("alice", "wrong"),
            ("alice", "alice-secret "),
            ("alice", ""),
            ("", ""),
            ("", "alice-secret"),
            ("nobody", "alice-secret"),
            ("Alice", "alice-secret"),
        ] {
            assert!(!signs_in(&c, user, password), "{mechanisms:?} {user:?}");
        }
        // A wrong try changes nothing for the right one.
        assert!(signs_in(&c, "alice", "alice-secret"), "{mechanisms:?}");
    }
}

#[test]
fn a_password_that_is_held_needs_no_proof_and_one_that_is_not_is_proved_once() {
    let now = Instant::now();
    let plain = check(&[Plain, ScramSha256]);
    assert_eq!(plain.known("alice", "alice-secret", now), Some(true));
    assert_eq!(plain.known("alice", "wrong", now), Some(false));
    assert_eq!(plain.known("nobody", "wrong", now), Some(false));

    let c = check(&[ScramSha256]);
    assert_eq!(c.known("alice", "alice-secret", now), None);
    assert!(c.prove("alice", "alice-secret", now));
    assert_eq!(c.known("alice", "alice-secret", now), Some(true));
    // What was remembered says nothing for another password, and a failed try is not remembered.
    assert_eq!(c.known("alice", "wrong", now), None);
    assert!(!c.prove("alice", "wrong", now));
    assert_eq!(c.known("alice", "wrong", now), None);
    assert_eq!(c.known("alice", "alice-secret", now), Some(true));
    // An unknown user costs a proof as a wrong password does, and leaves nothing behind.
    assert_eq!(c.known("nobody", "x", now), None);
    assert!(!c.prove("nobody", "x", now));
    assert_eq!(c.remembered(), 1);
}

#[test]
fn a_proof_is_forgotten_after_its_time_however_often_it_was_used() {
    let c = check(&[ScramSha256]);
    let start = Instant::now();
    assert!(c.prove("alice", "alice-secret", start));
    let last = start + REMEMBERED - Duration::from_millis(1);
    assert_eq!(c.known("alice", "alice-secret", last), Some(true));
    assert_eq!(c.known("alice", "alice-secret", start + REMEMBERED), None);
    assert_eq!(c.remembered(), 0, "it is dropped, not only passed over");
}

#[test]
fn a_stored_user_signs_in_with_a_mechanism_that_is_offered_and_no_other() {
    let c = check(&[ScramSha256]);
    store(&c, Kind::Sha256, "bob", "bob-secret");
    store(&c, Kind::Sha512, "carol", "carol-secret");
    assert!(signs_in(&c, "bob", "bob-secret"));
    assert!(!signs_in(&c, "bob", "wrong"));
    assert!(!signs_in(&c, "carol", "carol-secret"), "SHA-512 is off");

    // Beside PLAIN too, where the configured users need no proof.
    let c = check(&[Plain, ScramSha256]);
    store(&c, Kind::Sha256, "bob", "bob-secret");
    assert!(signs_in(&c, "bob", "bob-secret") && !signs_in(&c, "bob", "wrong"));
    // A PLAIN-only broker has no way in for a stored user, and neither has the registry.
    let c = check(&[Plain]);
    store(&c, Kind::Sha256, "bob", "bob-secret");
    assert!(!signs_in(&c, "bob", "bob-secret"));

    // Each mechanism may have a password of its own: either is right.
    let c = check(&[ScramSha256, ScramSha512]);
    store(&c, Kind::Sha256, "bob", "one");
    store(&c, Kind::Sha512, "bob", "two");
    assert!(signs_in(&c, "bob", "one") && signs_in(&c, "bob", "two"));
    assert!(!signs_in(&c, "bob", "three"));
}

#[test]
fn a_stored_entry_under_a_configured_users_name_is_not_looked_at() {
    for mechanisms in [&[ScramSha256][..], &[Plain, ScramSha256]] {
        let c = check(mechanisms);
        store(&c, Kind::Sha256, "alice", "planted");
        assert!(!signs_in(&c, "alice", "planted"));
        assert!(signs_in(&c, "alice", "alice-secret"));
    }
}

#[test]
fn a_changed_or_deleted_user_is_not_let_in_by_what_was_remembered() {
    let c = check(&[ScramSha256]);
    store(&c, Kind::Sha256, "bob", "old");
    store(&c, Kind::Sha256, "carol", "carol-secret");
    let now = Instant::now();
    assert!(c.prove("bob", "old", now) && c.prove("carol", "carol-secret", now));
    // Another user's change leaves the proof standing.
    store(&c, Kind::Sha256, "dave", "dave-secret");
    assert_eq!(c.known("bob", "old", now), Some(true));

    store(&c, Kind::Sha256, "bob", "new");
    assert!(!signs_in(&c, "bob", "old"));
    assert!(signs_in(&c, "bob", "new"));

    let users = c.authenticator.users();
    users.replace_stored(users.stored().without("carol", Kind::Sha256));
    assert!(!signs_in(&c, "carol", "carol-secret"));
}

#[test]
fn neither_a_password_nor_what_stands_for_it_is_printed() {
    let c = check(&[ScramSha256]);
    assert!(signs_in(&c, "alice", "alice-secret"));
    let shown = format!("{c:?}");
    assert!(
        !shown.contains("alice-secret") && !shown.contains("key"),
        "{shown}"
    );
}
