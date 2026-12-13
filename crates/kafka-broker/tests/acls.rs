//! The three ACL APIs (CreateAcls, DescribeAcls, DeleteAcls): the recorded answers (`acl-unknown-codes`) and the
//! refusals of a creation; what each stores, lists and removes; who may use them, ANONYMOUS without SASL, restarts and
//! concurrency.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;

use std::sync::Arc;

use kafka_broker::{Caller, Outcome};
use kafka_wire::StrBytes;
use kafka_wire::api::Request;
use kafka_wire::messages::{CreateAclsRequest, DeleteAclsRequest};

use support::acls::{
    ALL, ALLOW, ALTER, CLUSTER, DENY, DESCRIBE, GROUP, LITERAL, PREFIXED, READ, TOPIC, WRITE,
    admin, closed_world, creation, describe_request, filter, user,
};
use support::{open_on_with, rig_with};

fn text(s: &str) -> Option<StrBytes> {
    Some(StrBytes::from_string(s.to_owned()))
}

/// A recorded step: its name and (resource, pattern, operation, permission).
type Step = (&'static str, (i8, i8, i8, i8));

/// The recorded `acl-unknown-codes` filter steps, as the wire carries them (res, pattern, operation, permission).
/// 0 is UNKNOWN and closes the connection; 99 and -1 are no code at all.
#[tokio::test]
async fn the_recorded_filter_steps_describe_and_delete() {
    let rig = rig_with(closed_world);
    let steps: [Step; 12] = [
        ("any", (1, 1, 1, 1)),
        ("topic-literal", (2, 3, 1, 1)),
        ("resource-0", (0, 3, 1, 1)),
        ("pattern-0", (2, 0, 1, 1)),
        ("operation-0", (2, 3, 0, 1)),
        ("permission-0", (2, 3, 1, 0)),
        ("all-0", (0, 0, 0, 0)),
        ("resource-99", (99, 3, 1, 1)),
        ("pattern-99", (2, 99, 1, 1)),
        ("operation-99", (2, 3, 99, 1)),
        ("permission-99", (2, 3, 1, 99)),
        ("resource-negative", (-1, 3, 1, 1)),
    ];
    for (tag, (res, pat, op, perm)) in steps {
        let f = filter(res, pat, op, perm);
        let describe = rig
            .outcome_as(&admin(), 3, Request::DescribeAcls(describe_request(&f)))
            .await;
        let mut req = DeleteAclsRequest::default();
        req.filters = vec![f];
        let delete = rig.outcome_as(&admin(), 3, Request::DeleteAcls(req)).await;
        if [res, pat, op, perm].contains(&0) {
            assert!(matches!(describe, Outcome::Close), "{tag}: describe closes");
            assert!(matches!(delete, Outcome::Close), "{tag}: delete closes");
            continue;
        }
        let kafka_wire::api::Response::DescribeAcls(d) = response(describe) else {
            panic!("{tag}")
        };
        assert_eq!(
            (d.error_code, d.error_message, d.resources.len()),
            (0, text(""), 0),
            "{tag}"
        );
        let kafka_wire::api::Response::DeleteAcls(r) = response(delete) else {
            panic!("{tag}")
        };
        let r = &r.filter_results[0];
        let unknown = match tag {
            "resource-99" | "pattern-99" | "resource-negative" => Some("Unknown patternFilter."),
            "operation-99" | "permission-99" => Some("Unknown entryFilter."),
            _ => None,
        };
        assert_eq!(
            (r.error_code, r.error_message.clone(), r.matching_acls.len()),
            (
                if unknown.is_some() { 42 } else { 0 },
                unknown.and_then(text),
                0
            ),
            "{tag}"
        );
    }
}

fn response(o: Outcome) -> kafka_wire::api::Response {
    match o {
        Outcome::Respond(r) => r,
        other => panic!("{other:?}"),
    }
}

/// The recorded `acl-unknown-codes` create step: (res, pattern, operation, permission) on `acl`, alice, `*`.
fn recorded(
    res: i8,
    pat: i8,
    op: i8,
    perm: i8,
) -> kafka_wire::messages::create_acls_request::AclCreation {
    let mut c = creation((2, "acl", 3), "User:alice", 3, 3);
    (
        c.resource_type,
        c.resource_pattern_type,
        c.operation,
        c.permission_type,
    ) = (res, pat, op, perm);
    c
}

/// `good` is stored with the empty message; a 0 in any field closes the connection and creates nothing.
#[tokio::test]
async fn the_recorded_create_steps_good_and_the_zeros() {
    let rig = rig_with(closed_world);
    let r = rig
        .create_acls_as(&admin(), 3, vec![recorded(2, 3, 3, 3)])
        .await;
    assert_eq!((r[0].error_code, r[0].error_message.clone()), (0, text("")));
    assert_eq!(rig.acls_as(&admin()).await.len(), 1);
    for (tag, c) in [
        ("resource-0", recorded(0, 3, 3, 3)),
        ("pattern-0", recorded(2, 0, 3, 3)),
        ("operation-0", recorded(2, 3, 0, 3)),
        ("permission-0", recorded(2, 3, 3, 0)),
    ] {
        let mut req = CreateAclsRequest::default();
        req.creations = vec![c];
        let o = rig.outcome_as(&admin(), 3, Request::CreateAcls(req)).await;
        assert!(matches!(o, Outcome::Close), "{tag}");
    }
    assert_eq!(
        rig.acls_as(&admin()).await.len(),
        1,
        "only `good` was stored"
    );
}

/// ANY and MATCH cannot be built into an ACL: -1 and no message. A number that is no code is 42 in Kafka's words.
#[tokio::test]
async fn the_recorded_create_steps_any_and_the_codes_that_are_none() {
    let rig = rig_with(closed_world);
    for (tag, c) in [
        ("resource-any", recorded(1, 3, 3, 3)),
        ("pattern-any", recorded(2, 1, 3, 3)),
        ("pattern-match", recorded(2, 2, 3, 3)),
        ("operation-any", recorded(2, 3, 1, 3)),
        ("permission-any", recorded(2, 3, 3, 1)),
    ] {
        let r = rig.create_acls_as(&admin(), 3, vec![c]).await;
        let got = (r[0].error_code, r[0].error_message.clone());
        assert_eq!(got, (-1, None), "{tag}");
    }
    for (tag, c, why) in [
        (
            "resource-99",
            recorded(99, 3, 3, 3),
            "Invalid resourceType UNKNOWN",
        ),
        (
            "pattern-99",
            recorded(2, 99, 3, 3),
            "Invalid patternType UNKNOWN",
        ),
        (
            "operation-99",
            recorded(2, 3, 99, 3),
            "Invalid operation UNKNOWN",
        ),
        (
            "permission-99",
            recorded(2, 3, 3, 99),
            "Invalid permissionType UNKNOWN",
        ),
    ] {
        let r = rig.create_acls_as(&admin(), 3, vec![c]).await;
        let got = (r[0].error_code, r[0].error_message.clone());
        assert_eq!(got, (42, text(why)), "{tag}");
    }
    assert!(
        rig.acls_as(&admin()).await.is_empty(),
        "none of them was stored"
    );
}

#[tokio::test]
async fn one_bad_item_in_a_request_decides_as_kafka_decides() {
    let rig = rig_with(closed_world);
    let good = |n: &str| creation((TOPIC, n, LITERAL), "User:alice", READ, ALLOW);
    let mut zero = good("z");
    zero.operation = 0;
    let mut any = good("a");
    any.permission_type = 1;
    let mut bad_code = good("b");
    bad_code.operation = 99;
    let mut req = CreateAclsRequest::default();
    req.creations = vec![good("1"), zero];
    let o = rig.outcome_as(&admin(), 3, Request::CreateAcls(req)).await;
    assert!(
        matches!(o, Outcome::Close),
        "a 0 anywhere closes the connection"
    );
    assert!(
        rig.acls_as(&admin()).await.is_empty(),
        "and nothing is stored"
    );
    // An ANY turns every result into -1, the good ones included, and nothing is stored.
    let r = rig.create_acls_as(&admin(), 3, vec![good("1"), any]).await;
    assert_eq!(r.iter().map(|x| x.error_code).collect::<Vec<_>>(), [-1, -1]);
    assert!(rig.acls_as(&admin()).await.is_empty());
    // A code that is no code fails its own item only; the others are stored, answered in the order asked.
    let r = rig
        .create_acls_as(&admin(), 3, vec![good("1"), bad_code, good("2")])
        .await;
    assert_eq!(
        r.iter().map(|x| x.error_code).collect::<Vec<_>>(),
        [0, 42, 0]
    );
    assert_eq!(rig.acls_as(&admin()).await.len(), 2);
}

#[tokio::test]
async fn the_other_refusals_of_a_creation_are_kafkas_words() {
    let rig = rig_with(closed_world);
    let mut empty_name = creation((TOPIC, "x", LITERAL), "User:a", READ, ALLOW);
    empty_name.resource_name = StrBytes::from_string(String::new());
    let r = rig
        .create_acls_as(
            &admin(),
            3,
            vec![
                empty_name,
                creation((CLUSTER, "my-cluster", LITERAL), "User:a", ALTER, ALLOW),
                creation((TOPIC, "x", LITERAL), "alice", READ, ALLOW),
                // Allowed, though odd: kept as sent.
                creation((CLUSTER, "kafka-cluster", LITERAL), "User:*", ALTER, DENY),
                creation((TOPIC, "*", PREFIXED), "User:", READ, ALLOW),
            ],
        )
        .await;
    let got: Vec<_> = r
        .iter()
        .map(|x| {
            (
                x.error_code,
                x.error_message.as_ref().map(ToString::to_string),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            (42, Some("Invalid empty resource name".to_owned())),
            (42, Some("The only valid name for the CLUSTER resource is kafka-cluster".to_owned())),
            (42, Some("Could not parse principal from `alice` (no colon is present separating the principal type from the principal name)".to_owned())),
            (0, Some(String::new())),
            (0, Some(String::new())),
        ]
    );
}

/// More than 10,000 new ACLs in one request is refused whole, as Kafka 4.4.0 refuses it (`tools/kafka-oracle/AclProbe.java`,
/// `acl-probe-4.4.0.txt`): every result 44 in Kafka's words, an invalid one too, and nothing stored. Only ACLs not stored
/// already count, each once.
#[tokio::test]
async fn more_than_ten_thousand_new_acls_at_once_are_refused_whole() {
    let rig = rig_with(closed_world);
    let many = |prefix: &str, n: usize| -> Vec<_> {
        (0..n)
            .map(|i| {
                creation(
                    (TOPIC, &format!("{prefix}-{i}"), LITERAL),
                    "User:probe",
                    READ,
                    ALLOW,
                )
            })
            .collect()
    };
    let codes = |r: &[kafka_wire::messages::create_acls_response::AclCreationResult]| {
        let mut seen: Vec<(i16, Option<StrBytes>)> = r
            .iter()
            .map(|x| (x.error_code, x.error_message.clone()))
            .collect();
        seen.dedup();
        (r.len(), seen)
    };
    let too_many = text("Unable to perform excessively large batch operation.");
    let r = rig.create_acls_as(&admin(), 3, many("over", 10_001)).await;
    assert_eq!(codes(&r), (10_001, vec![(44, too_many.clone())]));
    assert!(rig.acls_as(&admin()).await.is_empty());
    let r = rig.create_acls_as(&admin(), 3, many("at", 10_000)).await;
    assert_eq!(codes(&r), (10_000, vec![(0, text(""))]));
    let mut again = many("at", 10_000);
    again.extend(many("one", 1));
    let r = rig.create_acls_as(&admin(), 3, again).await;
    assert_eq!(codes(&r), (10_001, vec![(0, text(""))]), "one new");
    assert_eq!(rig.acls_as(&admin()).await.len(), 10_001);
    let mut twice = many("dup", 10_000);
    twice.extend(many("dup", 1));
    let r = rig.create_acls_as(&admin(), 3, twice).await;
    assert_eq!(codes(&r), (10_001, vec![(0, text(""))]), "10,000 distinct");
    assert_eq!(rig.acls_as(&admin()).await.len(), 20_001);
    let mut bad = many("bad", 1);
    bad[0].principal = StrBytes::from_static_str("probe");
    bad.extend(many("more", 10_001));
    let r = rig.create_acls_as(&admin(), 3, bad).await;
    assert_eq!(codes(&r), (10_002, vec![(44, too_many)]));
    assert_eq!(rig.acls_as(&admin()).await.len(), 20_001);
}

/// An ACL as DescribeAcls lists it: (resource type, name, pattern), (principal, host), operation, permission.
fn entry(
    (res, name, pat): (i8, &str, i8),
    (who, host): (&str, &str),
    op: i8,
    perm: i8,
) -> support::acls::Entry {
    (
        res,
        name.to_owned(),
        pat,
        who.to_owned(),
        host.to_owned(),
        op,
        perm,
    )
}

#[tokio::test]
async fn acls_are_listed_by_resource_and_come_back_as_sent() {
    let rig = rig_with(closed_world);
    // The fixture of `sasl-plain`, and then some.
    let mut with_host = creation((TOPIC, "for-bob", LITERAL), "User:bob", DESCRIBE, ALLOW);
    with_host.host = StrBytes::from_string("10.0.0.7".to_owned());
    let alice = || creation((TOPIC, "for-alice", LITERAL), "User:alice", DESCRIBE, ALLOW);
    let bob = || creation((TOPIC, "for-bob", LITERAL), "User:bob", DESCRIBE, ALLOW);
    let group = creation((GROUP, "g", PREFIXED), "User:*", READ, DENY);
    // The same ACL twice, and once more in another request: stored once, success each time.
    let r = rig
        .create_acls_as(&admin(), 3, vec![bob(), alice(), group, with_host, alice()])
        .await;
    assert!(r.iter().all(|x| x.error_code == 0));
    assert_eq!(
        rig.create_acls_as(&admin(), 3, vec![alice()]).await[0].error_code,
        0
    );
    assert_eq!(
        rig.acls_as(&admin()).await,
        [
            entry(
                (TOPIC, "for-alice", LITERAL),
                ("User:alice", "*"),
                DESCRIBE,
                ALLOW
            ),
            entry(
                (TOPIC, "for-bob", LITERAL),
                ("User:bob", "*"),
                DESCRIBE,
                ALLOW
            ),
            entry(
                (TOPIC, "for-bob", LITERAL),
                ("User:bob", "10.0.0.7"),
                DESCRIBE,
                ALLOW
            ),
            entry((GROUP, "g", PREFIXED), ("User:*", "*"), READ, DENY),
        ]
    );
    // Grouped by resource: bob's two ACLs on `for-bob` are one resource.
    let all = rig.describe_acls_as(&admin(), 3, &filter(1, 1, 1, 1)).await;
    let sizes: Vec<_> = all.resources.iter().map(|r| r.acls.len()).collect();
    assert_eq!(sizes, [1, 2, 1]);
    // Every version that is served answers.
    for v in 1..=3 {
        let all = rig.describe_acls_as(&admin(), v, &filter(1, 1, 1, 1)).await;
        assert_eq!(all.resources.len(), 3, "v{v}");
    }
}

#[tokio::test]
async fn a_filter_selects_by_each_field_and_match_means_which_apply() {
    let rig = rig_with(closed_world);
    rig.create_acls_as(
        &admin(),
        3,
        vec![
            creation((TOPIC, "orders", LITERAL), "User:alice", READ, ALLOW),
            creation((TOPIC, "ord", PREFIXED), "User:bob", WRITE, DENY),
            creation((TOPIC, "*", LITERAL), "User:alice", DESCRIBE, ALLOW),
            creation((GROUP, "orders", LITERAL), "User:alice", READ, ALLOW),
        ],
    )
    .await;
    let count = |f: kafka_wire::messages::delete_acls_request::DeleteAclsFilter| {
        let rig = &rig;
        async move {
            rig.describe_acls_as(&admin(), 3, &f)
                .await
                .resources
                .iter()
                .map(|r| r.acls.len())
                .sum::<usize>()
        }
    };
    let mut f = filter(TOPIC, 1, 1, 1);
    assert_eq!(count(f.clone()).await, 3);
    f.principal_filter = text("User:alice");
    assert_eq!(count(f.clone()).await, 2);
    f.operation = READ;
    assert_eq!(count(f.clone()).await, 1);
    // MATCH on a name: the literal, the wildcard and the covering prefix.
    let mut m = filter(TOPIC, 2, 1, 1);
    m.resource_name_filter = text("orders");
    assert_eq!(count(m.clone()).await, 3);
    m.resource_name_filter = text("ordering");
    assert_eq!(count(m).await, 2);
    // A PREFIXED filter names the prefix exactly.
    let mut p = filter(1, PREFIXED, 1, 1);
    p.resource_name_filter = text("ordersXYZ");
    assert_eq!(count(p).await, 0);
}

#[tokio::test]
async fn delete_lists_what_each_filter_matched_and_removes_it_once() {
    let rig = rig_with(closed_world);
    rig.create_acls_as(
        &admin(),
        3,
        vec![
            creation((TOPIC, "a", LITERAL), "User:alice", READ, ALLOW),
            creation((TOPIC, "b", LITERAL), "User:alice", READ, ALLOW),
            creation((TOPIC, "c", LITERAL), "User:bob", READ, ALLOW),
        ],
    )
    .await;
    let mut alice = filter(TOPIC, 1, 1, 1);
    alice.principal_filter = text("User:alice");
    let mut a = filter(TOPIC, 1, 1, 1);
    a.resource_name_filter = text("a");
    let mut none_there = filter(GROUP, 1, 1, 1);
    none_there.resource_name_filter = text("nope");
    let r = rig
        .delete_acls_as(&admin(), 3, vec![alice, a, none_there, filter(99, 3, 1, 1)])
        .await;
    // Each filter is judged against the ACLs as they were before the request.
    assert_eq!(
        r.iter().map(|x| x.matching_acls.len()).collect::<Vec<_>>(),
        [2, 1, 0, 0]
    );
    assert_eq!(
        r.iter()
            .map(|x| (x.error_code, x.error_message.is_some()))
            .collect::<Vec<_>>(),
        [(0, false), (0, false), (0, false), (42, true)]
    );
    let m = &r[1].matching_acls[0];
    assert_eq!(
        (
            m.error_code,
            m.resource_type,
            m.resource_name.to_string(),
            m.pattern_type
        ),
        (0, TOPIC, "a".to_owned(), LITERAL)
    );
    assert_eq!(
        (
            m.principal.to_string(),
            m.host.to_string(),
            m.operation,
            m.permission_type
        ),
        ("User:alice".to_owned(), "*".to_owned(), READ, ALLOW)
    );
    assert_eq!(rig.acls_as(&admin()).await.len(), 1);
    // The empty request of `version-matrix`: answered with an empty list.
    assert!(rig.delete_acls_as(&admin(), 3, vec![]).await.is_empty());
    assert!(rig.create_acls_as(&admin(), 3, vec![]).await.is_empty());
}

/// The admin grants `principal` `op` on the cluster (`perm`: allow or deny).
async fn on_the_cluster(rig: &support::Rig, principal: &str, op: i8, perm: i8) {
    let acl = creation((CLUSTER, "kafka-cluster", LITERAL), principal, op, perm);
    assert_eq!(
        rig.create_acls_as(&admin(), 3, vec![acl]).await[0].error_code,
        0
    );
}

fn one() -> kafka_wire::messages::create_acls_request::AclCreation {
    creation((TOPIC, "t", LITERAL), "User:alice", READ, ALLOW)
}

fn codes<T>(results: &[T], code: impl Fn(&T) -> i16) -> Vec<i16> {
    results.iter().map(code).collect()
}

#[tokio::test]
async fn a_caller_with_nothing_on_the_cluster_is_refused_with_31_everywhere() {
    let rig = rig_with(closed_world);
    let alice = user("alice");
    // Each with Kafka's text, `Request <the request> needs <OP> permission.` (recorded authz-matrix).
    let needs = |m: &Option<StrBytes>, op: &str| {
        let m = m.as_deref().unwrap_or_default();
        m.starts_with("Request Request(") && m.ends_with(&format!(") needs {op} permission."))
    };
    let r = rig.create_acls_as(&alice, 3, vec![one(), one()]).await;
    assert_eq!(codes(&r, |x| x.error_code), [31, 31]);
    assert!(r.iter().all(|x| needs(&x.error_message, "ALTER")), "{r:?}");
    let r = rig
        .delete_acls_as(&alice, 3, vec![filter(1, 1, 1, 1), filter(1, 1, 1, 1)])
        .await;
    assert_eq!(codes(&r, |x| x.error_code), [31, 31]);
    assert!(r.iter().all(|x| needs(&x.error_message, "ALTER")), "{r:?}");
    let d = rig.describe_acls_as(&alice, 3, &filter(1, 1, 1, 1)).await;
    assert_eq!((d.error_code, d.resources.len()), (31, 0));
    assert!(needs(&d.error_message, "DESCRIBE"), "{:?}", d.error_message);
    // The unknown-code close comes before the authorization: a caller with nothing is closed too.
    let o = rig
        .outcome_as(
            &alice,
            3,
            Request::DescribeAcls(describe_request(&filter(0, 1, 1, 1))),
        )
        .await;
    assert!(matches!(o, Outcome::Close));
    // ... and a request Kafka cannot build (ANY) is answered 31 to a caller who may not, not -1.
    let mut any = one();
    any.operation = 1;
    assert_eq!(
        rig.create_acls_as(&alice, 3, vec![any]).await[0].error_code,
        31
    );
}

#[tokio::test]
async fn describe_and_alter_on_the_cluster_open_the_apis_one_by_one_and_a_deny_closes_them() {
    let rig = rig_with(closed_world);
    let (alice, bob) = (user("alice"), user("bob"));
    // DESCRIBE alone lets alice describe, not alter.
    on_the_cluster(&rig, "User:alice", DESCRIBE, ALLOW).await;
    assert_eq!(
        rig.describe_acls_as(&alice, 3, &filter(1, 1, 1, 1))
            .await
            .error_code,
        0
    );
    assert_eq!(
        rig.create_acls_as(&alice, 3, vec![one()]).await[0].error_code,
        31
    );
    // ALTER allows create and delete, and (by implication) describe.
    on_the_cluster(&rig, "User:bob", ALTER, ALLOW).await;
    assert_eq!(
        rig.create_acls_as(&bob, 3, vec![one()]).await[0].error_code,
        0
    );
    assert_eq!(
        rig.describe_acls_as(&bob, 3, &filter(1, 1, 1, 1))
            .await
            .error_code,
        0
    );
    let r = rig
        .delete_acls_as(&bob, 3, vec![filter(TOPIC, 1, 1, 1)])
        .await;
    assert_eq!((r[0].error_code, r[0].matching_acls.len()), (0, 1));
    // A DENY of everything on the cluster takes it away again, even from the one who has the ALLOW ...
    on_the_cluster(&rig, "User:bob", ALL, DENY).await;
    assert_eq!(
        rig.create_acls_as(&bob, 3, vec![one()]).await[0].error_code,
        31
    );
    // ... but a super user cannot be locked out.
    assert_eq!(
        rig.create_acls_as(&admin(), 3, vec![one()]).await[0].error_code,
        0
    );
}

#[tokio::test]
async fn with_no_sasl_the_anonymous_principal_is_checked_like_any_other() {
    // The default allows, nothing is stored: the anonymous caller may use the APIs, and what it stores binds it.
    let rig = rig_with(|_| {});
    let nobody = Caller::anonymous(None);
    let r = rig
        .create_acls_as(
            &nobody,
            3,
            vec![creation(
                (TOPIC, "t", LITERAL),
                "User:ANONYMOUS",
                READ,
                ALLOW,
            )],
        )
        .await;
    assert_eq!(r[0].error_code, 0);
    // A topic ACL does not cover the cluster: still allowed by the default.
    assert_eq!(
        rig.describe_acls_as(&nobody, 3, &filter(1, 1, 1, 1))
            .await
            .resources
            .len(),
        1
    );
    // A cluster ACL for somebody else turns the default off for it.
    rig.create_acls_as(
        &nobody,
        3,
        vec![creation(
            (CLUSTER, "kafka-cluster", LITERAL),
            "User:other",
            ALTER,
            ALLOW,
        )],
    )
    .await;
    assert_eq!(
        rig.describe_acls_as(&nobody, 3, &filter(1, 1, 1, 1))
            .await
            .error_code,
        31
    );
}

#[tokio::test]
async fn acls_outlive_a_restart_and_still_decide() {
    let rig = rig_with(closed_world);
    rig.create_acls_as(
        &admin(),
        3,
        vec![
            creation(
                (CLUSTER, "kafka-cluster", LITERAL),
                "User:alice",
                DESCRIBE,
                ALLOW,
            ),
            creation((TOPIC, "gone", LITERAL), "User:alice", READ, ALLOW),
        ],
    )
    .await;
    let mut f = filter(TOPIC, 1, 1, 1);
    f.resource_name_filter = text("gone");
    rig.delete_acls_as(&admin(), 3, vec![f]).await;
    let again = open_on_with(rig.fs.process_restart(), closed_world);
    assert_eq!(again.acls_as(&admin()).await.len(), 1);
    // The ACL that came back is enforced: alice may describe the ACLs, and bob may not.
    assert_eq!(
        again
            .describe_acls_as(&user("alice"), 3, &filter(1, 1, 1, 1))
            .await
            .error_code,
        0
    );
    assert_eq!(
        again
            .describe_acls_as(&user("bob"), 3, &filter(1, 1, 1, 1))
            .await
            .error_code,
        31
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_at_once_lose_nothing() {
    let rig = Arc::new(rig_with(closed_world));
    let tasks: Vec<_> = (0..8)
        .map(|t| {
            let rig = Arc::clone(&rig);
            tokio::spawn(async move {
                for i in 0..6 {
                    let name = format!("t{t}-{i}");
                    let r = rig
                        .create_acls_as(
                            &admin(),
                            3,
                            vec![creation((TOPIC, &name, LITERAL), "User:x", READ, ALLOW)],
                        )
                        .await;
                    assert_eq!(r[0].error_code, 0);
                    if i % 3 == 2 {
                        // Delete the one before: deletes and creates run together too.
                        let mut f = filter(TOPIC, 1, 1, 1);
                        f.resource_name_filter = text(&format!("t{t}-{}", i - 1));
                        let r = rig.delete_acls_as(&admin(), 3, vec![f]).await;
                        assert_eq!(r[0].matching_acls.len(), 1);
                    }
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    // 8 tasks x (6 created - 2 deleted).
    let all = rig.acls_as(&admin()).await;
    assert_eq!(all.len(), 8 * 4);
    // What is in force is what is stored: the same after a restart.
    let again = open_on_with(rig.fs.process_restart(), closed_world);
    assert_eq!(again.acls_as(&admin()).await, all);
}
