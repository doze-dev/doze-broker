//! The two SCRAM credential APIs. AlterUserScramCredentials: every rule of `ScramControlManager.alterCredentials` (Kafka
//! 4.3.1), each pinned to the line of the source it comes from, a request that touches a user twice, mixes operations or
//! carries odd salts, the order of the answer, and the logins the stored credentials allow. DescribeUserScramCredentials,
//! who may call either, the users configured at start, and what a restart or a failed write does.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::sync::Arc;

use kafka_storage::sim::Failure;

use support::acls::{
    ALLOW, ALTER, CLUSTER, DESCRIBE, LITERAL, admin, closed_world, creation, user,
};
use support::users::{Line, SHA256, SHA512, bootstrap_users, delete, logs_in, salted, upsert};
use support::{open_on_with, rig_with};

fn ok(user: &str) -> Line {
    (user.to_owned(), 0, None)
}

fn err(user: &str, code: i16, message: Option<&str>) -> Line {
    (user.to_owned(), code, message.map(str::to_owned))
}

const TWICE: &str = "A user credential cannot be altered twice in the same request";

#[tokio::test]
async fn a_user_is_made_for_each_mechanism_and_logs_in_with_the_password_the_client_salted() {
    let users = bootstrap_users(&[]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    let r = rig
        .scram_alter(
            vec![],
            vec![
                upsert("bob", SHA256, 4096, "bob-secret"),
                upsert("bob", SHA512, 5000, "bob-secret"),
            ],
        )
        .await;
    // Two upsertions of one user in one request: ScramControlManager.java:211-216.
    assert_eq!(r, vec![err("bob", 92, Some(TWICE))]);
    let r = rig
        .scram_alter(vec![], vec![upsert("bob", SHA256, 4096, "bob-secret")])
        .await;
    assert_eq!(r, vec![ok("bob")]);
    let r = rig
        .scram_alter(vec![], vec![upsert("bob", SHA512, 5000, "bob-secret")])
        .await;
    assert_eq!(r, vec![ok("bob")]);
    assert!(logs_in(&users, SHA256, "bob", "bob-secret"));
    assert!(logs_in(&users, SHA512, "bob", "bob-secret"));
    assert!(!logs_in(&users, SHA512, "bob", "bob-secre"));
    assert_eq!(
        rig.scram_listed().await,
        vec![("bob".to_owned(), vec![(SHA256, 4096), (SHA512, 5000)])]
    );
}

#[tokio::test]
async fn an_upsertion_replaces_the_credential_and_the_old_password_stops_working() {
    let users = bootstrap_users(&[]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    rig.scram_alter(vec![], vec![upsert("bob", SHA256, 4096, "one")])
        .await;
    assert!(logs_in(&users, SHA256, "bob", "one"));
    let r = rig
        .scram_alter(vec![], vec![upsert("bob", SHA256, 6000, "two")])
        .await;
    assert_eq!(r, vec![ok("bob")]);
    assert!(!logs_in(&users, SHA256, "bob", "one"));
    assert!(logs_in(&users, SHA256, "bob", "two"));
    assert_eq!(
        rig.scram_listed().await,
        vec![("bob".to_owned(), vec![(SHA256, 6000)])]
    );
}

#[tokio::test]
async fn the_iteration_count_must_be_from_4096_to_16384() {
    // ScramControlManager.java:289-294; MAX_ITERATIONS is 16384 (:58) and the minimum of both mechanisms is 4096.
    let rig = rig_with(|_| {});
    for mechanism in [SHA256, SHA512] {
        for (iterations, want) in [
            (4095, Some("Too few iterations")),
            (4096, None),
            (16384, None),
            (16385, Some("Too many iterations")),
            (0, Some("Too few iterations")),
            (-1, Some("Too few iterations")),
            (i32::MIN, Some("Too few iterations")),
            (i32::MAX, Some("Too many iterations")),
        ] {
            let got = rig
                .scram_alter(vec![], vec![upsert("u", mechanism, iterations, "p")])
                .await;
            let expected = match want {
                Some(m) => err("u", 93, Some(m)),
                None => ok("u"),
            };
            assert_eq!(
                got,
                vec![expected],
                "{iterations} for mechanism {mechanism}"
            );
        }
    }
}

#[tokio::test]
async fn an_empty_name_and_an_unknown_mechanism_are_refused_with_kafkas_words() {
    let rig = rig_with(|_| {});
    // :311-322: the name is judged before the mechanism, for a deletion and for an upsertion.
    let name = Some("Username must not be empty");
    let mech = Some("Unknown SCRAM mechanism");
    assert_eq!(
        rig.scram_alter(vec![delete("", SHA256)], vec![]).await,
        vec![err("", 93, name)]
    );
    assert_eq!(
        rig.scram_alter(vec![delete("", 7)], vec![]).await,
        vec![err("", 93, name)]
    );
    assert_eq!(
        rig.scram_alter(vec![], vec![upsert("", SHA512, 4096, "p")])
            .await,
        vec![err("", 93, name)]
    );
    for bad in [0, 3, -1, 127] {
        assert_eq!(
            rig.scram_alter(vec![delete("x", bad)], vec![]).await,
            vec![err("x", 33, mech)],
            "delete {bad}"
        );
        assert_eq!(
            rig.scram_alter(vec![], vec![upsert("x", bad, 4096, "p")])
                .await,
            vec![err("x", 33, mech)],
            "upsert {bad}"
        );
    }
    // The mechanism is judged before the iteration count (:284-293).
    assert_eq!(
        rig.scram_alter(vec![], vec![upsert("x", 0, 1, "p")]).await,
        vec![err("x", 33, mech)]
    );
    assert!(rig.scram_listed().await.is_empty());
}

#[tokio::test]
async fn deleting_what_is_not_there_is_resource_not_found() {
    let rig = rig_with(|_| {});
    let missing = Some("Attempt to delete a user credential that does not exist");
    assert_eq!(
        rig.scram_alter(vec![delete("ghost", SHA256)], vec![]).await,
        vec![err("ghost", 91, missing)]
    );
    // :298-309: the key is the user and the mechanism, so another mechanism's credential is not this one.
    rig.scram_alter(vec![], vec![upsert("bob", SHA256, 4096, "p")])
        .await;
    assert_eq!(
        rig.scram_alter(vec![delete("bob", SHA512)], vec![]).await,
        vec![err("bob", 91, missing)]
    );
    assert_eq!(
        rig.scram_alter(vec![delete("bob", SHA256)], vec![]).await,
        vec![ok("bob")]
    );
    assert_eq!(
        rig.scram_alter(vec![delete("bob", SHA256)], vec![]).await,
        vec![err("bob", 91, missing)]
    );
}

#[tokio::test]
async fn a_deleted_credential_no_longer_logs_in_and_the_other_mechanism_still_does() {
    let users = bootstrap_users(&[]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    rig.scram_alter(vec![], vec![upsert("bob", SHA256, 4096, "p")])
        .await;
    rig.scram_alter(vec![], vec![upsert("bob", SHA512, 4096, "p")])
        .await;
    rig.scram_alter(vec![delete("bob", SHA256)], vec![]).await;
    assert!(!logs_in(&users, SHA256, "bob", "p"));
    assert!(logs_in(&users, SHA512, "bob", "p"));
    assert_eq!(
        rig.scram_listed().await,
        vec![("bob".to_owned(), vec![(SHA512, 4096)])]
    );
    rig.scram_alter(vec![delete("bob", SHA512)], vec![]).await;
    assert!(!logs_in(&users, SHA512, "bob", "p"));
    assert!(rig.scram_listed().await.is_empty());
}

#[tokio::test]
async fn two_requests_at_once_lose_neither() {
    let users = bootstrap_users(&[]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    let (a, b) = tokio::join!(
        rig.scram_alter(vec![], vec![upsert("a", SHA256, 4096, "p")]),
        rig.scram_alter(vec![], vec![upsert("b", SHA256, 4096, "p")]),
    );
    assert_eq!((a, b), (vec![ok("a")], vec![ok("b")]));
    assert!(logs_in(&users, SHA256, "a", "p") && logs_in(&users, SHA256, "b", "p"));
    let again = open_on_with(rig.fs.process_restart(), |_| {});
    let names: Vec<_> = again
        .scram_listed()
        .await
        .into_iter()
        .map(|l| l.0)
        .collect();
    assert_eq!(names, ["a", "b"]);
}

#[tokio::test]
async fn a_user_touched_twice_in_one_request_is_refused_whatever_the_operations() {
    // :188-226: the key is the user name, not the user and mechanism; the earlier operation is cancelled and a third
    // occurrence is ignored.
    let rig = rig_with(|_| {});
    rig.scram_alter(vec![], vec![upsert("bob", SHA256, 4096, "keep")])
        .await;
    let cases: [(Vec<_>, Vec<_>); 5] = [
        (vec![delete("bob", SHA256), delete("bob", SHA256)], vec![]),
        (
            vec![delete("bob", SHA256)],
            vec![upsert("bob", SHA256, 4096, "x")],
        ),
        (
            vec![delete("bob", SHA256)],
            vec![upsert("bob", SHA512, 4096, "x")],
        ),
        (
            vec![],
            vec![
                upsert("bob", SHA256, 4096, "x"),
                upsert("bob", SHA256, 4096, "y"),
            ],
        ),
        (
            vec![delete("bob", SHA256), delete("bob", SHA512)],
            vec![upsert("bob", SHA256, 4096, "z")],
        ),
    ];
    for (i, (deletions, upsertions)) in cases.into_iter().enumerate() {
        let r = rig.scram_alter(deletions, upsertions).await;
        assert_eq!(r, vec![err("bob", 92, Some(TWICE))], "case {i}");
        // The earlier operation was cancelled too: the stored credential is as it was.
        assert_eq!(
            rig.scram_listed().await,
            vec![("bob".to_owned(), vec![(SHA256, 4096)])]
        );
    }
}

#[tokio::test]
async fn a_user_whose_first_operation_failed_keeps_that_error_and_a_repeat_is_ignored() {
    // :189, :209: `userToError.containsKey` skips every later operation on the user.
    let rig = rig_with(|_| {});
    let r = rig
        .scram_alter(
            vec![],
            vec![
                upsert("bob", SHA256, 1, "p"),
                upsert("bob", SHA256, 4096, "p"),
            ],
        )
        .await;
    assert_eq!(r, vec![err("bob", 93, Some("Too few iterations"))]);
    assert!(rig.scram_listed().await.is_empty());
    // A third occurrence after a duplicate is ignored too.
    let r = rig
        .scram_alter(
            vec![],
            vec![
                upsert("u", SHA256, 4096, "p"),
                upsert("u", SHA256, 4096, "p"),
                upsert("u", SHA256, 4096, "p"),
            ],
        )
        .await;
    assert_eq!(r, vec![err("u", 92, Some(TWICE))]);
}

#[tokio::test]
async fn a_mixed_request_answers_deletions_then_upsertions_then_errors() {
    // :229-257.
    let rig = rig_with(|_| {});
    rig.scram_alter(vec![], vec![upsert("old1", SHA256, 4096, "p")])
        .await;
    rig.scram_alter(vec![], vec![upsert("old2", SHA512, 4096, "p")])
        .await;
    let r = rig
        .scram_alter(
            vec![
                delete("ghost", SHA256),
                delete("old2", SHA512),
                delete("old1", SHA256),
            ],
            vec![
                upsert("bad", SHA256, 5, "p"),
                upsert("new1", SHA256, 4096, "p"),
                upsert("new2", SHA512, 4096, "p"),
            ],
        )
        .await;
    assert_eq!(
        r,
        vec![
            ok("old2"),
            ok("old1"),
            ok("new1"),
            ok("new2"),
            err(
                "ghost",
                91,
                Some("Attempt to delete a user credential that does not exist")
            ),
            err("bad", 93, Some("Too few iterations")),
        ]
    );
    assert_eq!(
        rig.scram_listed().await,
        vec![
            ("new1".to_owned(), vec![(SHA256, 4096)]),
            ("new2".to_owned(), vec![(SHA512, 4096)]),
        ]
    );
}

#[tokio::test]
async fn the_salt_and_the_salted_password_are_not_judged_except_that_a_key_cannot_be_empty() {
    let users = bootstrap_users(&[]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    // Salt lengths are not validated (kafka-semantics 3.6; no check in :284-296): an empty salt is stored.
    let mut empty_salt = upsert("a", SHA256, 4096, "p");
    empty_salt.salt = bytes::Bytes::new();
    empty_salt.salted_password = salted(SHA256, "p", b"", 4096).into();
    assert_eq!(
        rig.scram_alter(vec![], vec![empty_salt]).await,
        vec![ok("a")]
    );
    assert!(logs_in(&users, SHA256, "a", "p"));
    assert!(
        users
            .verifier(kafka_auth::scram::Kind::Sha256, "a")
            .unwrap()
            .salt()
            .is_empty()
    );
    // A salted password of any length is a key. An empty one is not: Java's SecretKeySpec throws
    // IllegalArgumentException("Empty key") inside `finishUpsertion` (:260-282), which `ApiError.fromThrowable` turns
    // into UNKNOWN_SERVER_ERROR with no message (ApiError.java:35-41), and no record is written.
    let mut short = upsert("b", SHA512, 4096, "p");
    short.salted_password = bytes::Bytes::from_static(b"x");
    let mut none = upsert("c", SHA512, 4096, "p");
    none.salted_password = bytes::Bytes::new();
    let r = rig.scram_alter(vec![], vec![short, none]).await;
    assert_eq!(r, vec![ok("b"), err("c", -1, None)]);
    let names: Vec<_> = rig.scram_listed().await.into_iter().map(|l| l.0).collect();
    assert_eq!(names, ["a", "b"]);
}

#[tokio::test]
async fn an_empty_request_changes_nothing_and_answers_nothing() {
    let rig = rig_with(|_| {});
    assert!(rig.scram_alter(vec![], vec![]).await.is_empty());
}

#[tokio::test]
async fn a_deletion_that_failed_ends_the_users_part_of_the_request() {
    // :189, :209: the first error stands and every later operation on the name, of either kind, is ignored.
    let rig = rig_with(|_| {});
    let missing = "Attempt to delete a user credential that does not exist";
    let r = rig
        .scram_alter(
            vec![delete("ghost", SHA256), delete("ghost", SHA512)],
            vec![upsert("ghost", SHA256, 4096, "p")],
        )
        .await;
    assert_eq!(r, vec![err("ghost", 91, Some(missing))]);
    assert!(rig.scram_listed().await.is_empty());
}

#[tokio::test]
async fn describe_lists_every_user_with_its_mechanisms_and_iterations_and_nothing_secret() {
    let rig = rig_with(|_| {});
    rig.scram_alter(vec![], vec![upsert("zed", SHA512, 7000, "p")])
        .await;
    rig.scram_alter(vec![], vec![upsert("amy", SHA256, 4096, "p")])
        .await;
    rig.scram_alter(vec![], vec![upsert("amy", SHA512, 9000, "p")])
        .await;
    // No list and an empty list both mean everybody (ScramImage.java:84-89).
    let expected = vec![
        ("amy".to_owned(), vec![(SHA256, 4096), (SHA512, 9000)]),
        ("zed".to_owned(), vec![(SHA512, 7000)]),
    ];
    assert_eq!(rig.scram_listed().await, expected);
    let all = rig.scram_describe_as(&admin(), Some(&[])).await;
    assert_eq!(all.results.len(), 2);
    assert!(
        all.results
            .iter()
            .all(|r| r.error_code == 0 && r.error_message.as_deref() == Some(""))
    );
}

#[tokio::test]
async fn describe_by_name_answers_each_name_once_with_kafkas_words_for_the_failures() {
    let rig = rig_with(|_| {});
    rig.scram_alter(vec![], vec![upsert("amy", SHA256, 4096, "p")])
        .await;
    rig.scram_alter(vec![], vec![upsert("bob", SHA512, 5000, "p")])
        .await;
    let r = rig
        .scram_describe_as(&admin(), Some(&["bob", "ghost", "amy", "bob", "bob", ""]))
        .await;
    assert_eq!((r.error_code, r.error_message.as_deref()), (0, Some("")));
    let lines: Vec<_> = r
        .results
        .iter()
        .map(|x| {
            (
                x.user.to_string(),
                x.error_code,
                x.error_message.as_ref().map(ToString::to_string),
                x.credential_infos
                    .iter()
                    .map(|i| (i.mechanism, i.iterations))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    // ScramImage.java:96-127: a name repeated is one entry, DUPLICATE_RESOURCE, whatever the other occurrences
    // are; a name with no credential is RESOURCE_NOT_FOUND naming it. The order is a hash map's there; here the
    // order of first appearance.
    let dup = "Cannot describe SCRAM credentials for the same user twice in a single request: bob";
    let missing =
        |u: &str| format!("Attempt to describe a user credential that does not exist: {u}");
    assert_eq!(
        lines,
        vec![
            ("bob".to_owned(), 92, Some(dup.to_owned()), vec![]),
            ("ghost".to_owned(), 91, Some(missing("ghost")), vec![]),
            (
                "amy".to_owned(),
                0,
                Some(String::new()),
                vec![(SHA256, 4096)]
            ),
            (String::new(), 91, Some(missing("")), vec![]),
        ]
    );
}

#[tokio::test]
async fn without_an_authorizer_anybody_may_manage_users_the_open_broker_posture() {
    // By design: no SASL, ANONYMOUS, `--acl-default allow` and no ACLs: nothing refuses.
    let rig = rig_with(|_| {});
    let anonymous = support::caller();
    let r = rig
        .scram_alter_as(&anonymous, vec![], vec![upsert("x", SHA256, 4096, "p")])
        .await;
    assert_eq!(r, vec![ok("x")]);
    assert_eq!(
        rig.scram_describe_as(&anonymous, None).await.results.len(),
        1
    );
}

#[tokio::test]
async fn a_caller_without_the_right_is_refused_in_the_shape_kafka_answers() {
    let rig = rig_with(closed_world);
    rig.scram_alter(vec![], vec![upsert("amy", SHA256, 4096, "p")])
        .await;
    let nobody = user("mallory");
    // Alter: ClusterAuthorizationException through `handleError`, so `getErrorResponse` gives each distinct user
    // name, sorted, the code and no message here (AlterUserScramCredentialsRequest.java:67-83).
    let r = rig
        .scram_alter_as(
            &nobody,
            vec![delete("zed", SHA256), delete("amy", SHA256)],
            vec![
                upsert("amy", SHA512, 4096, "p"),
                upsert("bob", SHA256, 4096, "p"),
            ],
        )
        .await;
    // Each with Kafka's text, `Request <the request> needs ALTER permission.` (recorded authz-matrix).
    let why = Some(nobody.cluster_denied("ALTER"));
    let denied = |u: &str| (u.to_owned(), 31, why.clone());
    assert_eq!(r, vec![denied("amy"), denied("bob"), denied("zed")]);
    assert!(rig.scram_alter_as(&nobody, vec![], vec![]).await.is_empty());
    // Describe: the whole request, and one entry per name asked for (DescribeUserScramCredentialsRequest.java:63-76).
    let d = rig
        .scram_describe_as(&nobody, Some(&["amy", "ghost"]))
        .await;
    assert_eq!((d.error_code, d.error_message.clone()), (31, None));
    assert_eq!(d.results.len(), 2);
    assert!(
        d.results
            .iter()
            .all(|x| x.error_code == 31 && x.credential_infos.is_empty())
    );
    assert_eq!(rig.scram_describe_as(&nobody, None).await.error_code, 31);
    // Nothing was changed, and the super user sees it.
    assert_eq!(
        rig.scram_listed().await,
        vec![("amy".to_owned(), vec![(SHA256, 4096)])]
    );
}

#[tokio::test]
async fn alter_needs_alter_on_the_cluster_and_describe_needs_describe_which_alter_implies() {
    let rig = rig_with(closed_world);
    let grant = |who: &str, op| creation((CLUSTER, "kafka-cluster", LITERAL), who, op, ALLOW);
    let made = rig
        .create_acls_as(
            &admin(),
            3,
            vec![grant("User:ops", ALTER), grant("User:reader", DESCRIBE)],
        )
        .await;
    assert!(made.iter().all(|r| r.error_code == 0));
    let (ops, reader) = (user("ops"), user("reader"));
    assert_eq!(
        rig.scram_alter_as(&ops, vec![], vec![upsert("x", SHA256, 4096, "p")])
            .await,
        vec![ok("x")]
    );
    assert_eq!(rig.scram_describe_as(&ops, None).await.results.len(), 1);
    assert_eq!(rig.scram_describe_as(&reader, None).await.results.len(), 1);
    let r = rig
        .scram_alter_as(&reader, vec![delete("x", SHA256)], vec![])
        .await;
    assert_eq!(
        r,
        vec![("x".to_owned(), 31, Some(reader.cluster_denied("ALTER")))]
    );
    assert_eq!(rig.scram_listed().await.len(), 1);
}

#[tokio::test]
async fn a_user_configured_at_start_is_listed_and_cannot_be_changed_over_the_api() {
    // The bootstrap entry wins, is never written to the table, and an alteration aimed at it is refused with
    // UNACCEPTABLE_CREDENTIAL (93), the code Kafka uses for a credential it will not take.
    let users = bootstrap_users(&[("admin", "admin-secret")]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    let said = "The user is configured at start (--sasl-user, --sasl-users-file or DOZE_BROKER_SASL_USERS) and cannot be changed over the API";
    let r = rig
        .scram_alter(
            vec![delete("admin", SHA256)],
            vec![upsert("admin", SHA512, 4096, "taken-over")],
        )
        .await;
    // The deletion is judged first and fails, and then every later operation on the name is ignored (:189, :209).
    assert_eq!(r, vec![err("admin", 93, Some(said))]);
    for (deletions, upsertions) in [
        (vec![delete("admin", SHA256)], vec![]),
        (vec![], vec![upsert("admin", SHA512, 4096, "taken-over")]),
        (vec![], vec![upsert("admin", SHA256, 9999, "taken-over")]),
    ] {
        let r = rig.scram_alter(deletions, upsertions).await;
        assert_eq!(r, vec![err("admin", 93, Some(said))]);
    }
    assert!(logs_in(&users, SHA256, "admin", "admin-secret"));
    assert!(!logs_in(&users, SHA256, "admin", "taken-over"));
    assert!(!logs_in(&users, SHA512, "admin", "taken-over"));
    // Describe lists it, with what was derived at start (4096 rounds, for each mechanism that is on).
    assert_eq!(
        rig.scram_listed().await,
        vec![("admin".to_owned(), vec![(SHA256, 4096), (SHA512, 4096)])]
    );
    // Nothing reached the table.
    let again = open_on_with(rig.fs.process_restart(), |_| {});
    assert!(again.scram_listed().await.is_empty());
}

#[tokio::test]
async fn stored_users_come_back_after_a_restart_and_log_in() {
    let rig = rig_with(|_| {});
    rig.scram_alter(vec![], vec![upsert("bob", SHA256, 4096, "bob-secret")])
        .await;
    rig.scram_alter(vec![], vec![upsert("bob", SHA512, 8000, "bob-secret")])
        .await;
    rig.scram_alter(vec![], vec![upsert("gone", SHA256, 4096, "x")])
        .await;
    rig.scram_alter(vec![delete("gone", SHA256)], vec![]).await;
    let users = bootstrap_users(&[]);
    let again = open_on_with(rig.fs.process_restart(), |c| c.users = Arc::clone(&users));
    assert!(logs_in(&users, SHA256, "bob", "bob-secret"));
    assert!(logs_in(&users, SHA512, "bob", "bob-secret"));
    assert!(!logs_in(&users, SHA512, "bob", "wrong"));
    assert!(!logs_in(&users, SHA256, "gone", "x"));
    assert_eq!(
        again.scram_listed().await,
        vec![("bob".to_owned(), vec![(SHA256, 4096), (SHA512, 8000)])]
    );
}

#[tokio::test]
async fn a_name_stored_and_then_configured_at_start_is_the_configured_one_and_the_stored_row_stays()
{
    let rig = rig_with(|_| {});
    rig.scram_alter(vec![], vec![upsert("alice", SHA256, 9000, "stored-secret")])
        .await;
    let users = bootstrap_users(&[("alice", "alice-secret")]);
    let again = open_on_with(rig.fs.process_restart(), |c| c.users = Arc::clone(&users));
    assert!(logs_in(&users, SHA256, "alice", "alice-secret"));
    assert!(!logs_in(&users, SHA256, "alice", "stored-secret"));
    // Described as the configured user (4096, both mechanisms), not the stored one.
    assert_eq!(
        again.scram_listed().await,
        vec![("alice".to_owned(), vec![(SHA256, 4096), (SHA512, 4096)])]
    );
    // Start without the flag again and the stored credential is back, as it was.
    let users = bootstrap_users(&[]);
    open_on_with(again.fs.process_restart(), |c| c.users = Arc::clone(&users));
    assert!(logs_in(&users, SHA256, "alice", "stored-secret"));
}

#[tokio::test]
async fn a_write_that_fails_changes_nothing_and_says_so() {
    let users = bootstrap_users(&[]);
    let rig = rig_with(|c| c.users = Arc::clone(&users));
    rig.scram_alter(vec![], vec![upsert("keep", SHA256, 4096, "p")])
        .await;
    rig.fs.fail_any(1, Failure::Io);
    let r = rig
        .scram_alter(
            vec![delete("keep", SHA256)],
            vec![
                upsert("new", SHA256, 4096, "p"),
                upsert("bad", SHA256, 3, "p"),
            ],
        )
        .await;
    // KAFKA_STORAGE_ERROR (56) for what would have succeeded; the invalid one keeps its own answer.
    assert_eq!(
        r,
        vec![
            ("keep".to_owned(), 56, None),
            ("new".to_owned(), 56, None),
            err("bad", 93, Some("Too few iterations")),
        ]
    );
    // Neither the table nor the logins changed.
    assert!(logs_in(&users, SHA256, "keep", "p"));
    assert!(!logs_in(&users, SHA256, "new", "p"));
    assert_eq!(
        rig.scram_listed().await,
        vec![("keep".to_owned(), vec![(SHA256, 4096)])]
    );
    // And the table, read after a restart, has the same.
    let again = open_on_with(rig.fs.process_restart(), |_| {});
    assert_eq!(
        again.scram_listed().await,
        vec![("keep".to_owned(), vec![(SHA256, 4096)])]
    );
}
