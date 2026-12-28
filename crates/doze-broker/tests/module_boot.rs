//! The module face of doze-broker, driven as doze drives it: the binary started as
//! `kafka-plugin` by the host, over module protocol 2, and the core's boot sequence from `doze-module-test`.
//!
//! - against the recorded answers of the module written in Go that came before (`tools/module-oracle/kafka`): every case differs only as listed;
//! - the published example and the Market example's block boot on the broker and converge;
//! - on the running broker: converge raises partitions and sets changed configs, and never
//!   removes; the console's numbers, produce and tail; a sleep and a wake keep the data.
//!
//! The default build (module and console) is the one doze ships as its kafka module, and the one these run on.
#![cfg(all(feature = "module", feature = "console"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod module_support;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use doze_module_proto::msg::calls::RunAction;
use doze_module_proto::msg::console::{Row, TailArgs};
use doze_module_proto::msg::instance::Address;
use doze_module_test::hcl;
use module_support::{
    ask_for, backend, boot_example, broker_configs, case_hcl, commit, find, graceful, harness,
    node_id, resources, set_broker_configs, set_topic_configs, topic_configs, warnings, with,
};

#[tokio::test(flavor = "current_thread")]
async fn the_published_example_boots_on_the_broker_with_its_topics_and_stops_cleanly() {
    let b = boot_example().await;
    assert!(b.fresh);
    let rs = resources(&b).await;
    assert_eq!(find(&rs, "topic", "orders").info["partitions"], "3");
    assert_eq!(find(&rs, "topic", "payments").info["partitions"], "1");
    let addr = backend(&b);
    assert_eq!(
        topic_configs(&addr, "payments")
            .get("cleanup.policy")
            .map(String::as_str),
        Some("compact")
    );
    // The broker serves the Kafka major the block names, and its console answers on the instance's name.
    b.module.health(&b.instance).await.unwrap();
    let console = match &b.instance.listeners["console"].backend {
        Address::Tcp(a) => a.clone(),
        other => panic!("{other:?}"),
    };
    let host = b.instance.listeners["console"].hosts[0].clone();
    let mut s = TcpStream::connect(&console).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(
        s,
        "GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    s.read_to_string(&mut answer).ok();
    assert!(
        answer.starts_with("HTTP/1.1 200"),
        "{}",
        answer.lines().next().unwrap_or_default()
    );
    let instance = b.instance.clone();
    let module = b.module.clone();
    graceful(&b.stop(Duration::from_secs(10)).await);
    assert!(
        module.health(&instance).await.is_err(),
        "a stopped broker is not healthy"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn the_market_examples_block_boots_with_its_four_topics_and_no_auto_create() {
    let b = harness().boot(&case_hcl("kafka/119-market")).await.unwrap();
    let rs = resources(&b).await;
    for t in [
        "users.signed-up",
        "orders.placed",
        "payments.settled",
        "payments.failed",
    ] {
        assert_eq!(find(&rs, "topic", t).info["partitions"], "3", "{t}");
    }
    // auto_create_topics = false reached the broker: a topic no one declared is not made by asking for it.
    let addr = backend(&b);
    assert_eq!(
        ask_for(&addr, "not.declared"),
        3,
        "UNKNOWN_TOPIC_OR_PARTITION"
    );
    let c = b.module.connection(&b.instance).await.unwrap();
    assert_eq!(c.env_var, "KAFKA_BROKERS");
    assert_eq!(c.url, b.instance.listeners["main"].addr);
    graceful(&b.stop(Duration::from_secs(10)).await);
}

const RETAINING: &str = r#"kafka "keep" {
  version = VERSION
  retention = "2h"
}
"#;

/// A retention set on the broker while it runs outranks the one it was started with. Where doze.hcl declares retention,
/// converge removes such an override (for every broker, and for this one) and its value holds again; where it declares
/// none, the override is the broker's own and is kept. On Kafka 1, which has no IncrementalAlterConfigs, and on 3.
#[tokio::test(flavor = "current_thread")]
async fn converge_takes_back_a_retention_override_only_when_doze_hcl_declares_retention() {
    for version in ["1", "3"] {
        let hcl_text = RETAINING.replace("VERSION", version);
        let b = harness().boot(&hcl_text).await.unwrap();
        let addr = backend(&b);
        let node = node_id(&addr).to_string();
        let one_minute = BTreeMap::from([
            ("log.retention.ms".to_owned(), "60000".to_owned()),
            ("log.segment.bytes".to_owned(), "1048576".to_owned()),
        ]);
        set_broker_configs(&addr, "", &one_minute);
        set_broker_configs(&addr, &node, &one_minute);
        b.module.converge(&with(&b)).await.unwrap();
        let kept = BTreeMap::from([("log.segment.bytes".to_owned(), "1048576".to_owned())]);
        assert_eq!(
            broker_configs(&addr, ""),
            kept,
            "Kafka {version}: every broker's"
        );
        assert_eq!(
            broker_configs(&addr, &node),
            kept,
            "Kafka {version}: this broker's"
        );
        // Declaring none: the override stays.
        let mut w = with(&b);
        w.instance.spec = hcl::parse_block(
            &hcl_text.replace("  retention = \"2h\"\n", ""),
            &b.module.manifest.schema,
        )
        .unwrap()
        .spec;
        set_broker_configs(&addr, "", &one_minute);
        b.module.converge(&w).await.unwrap();
        assert_eq!(
            broker_configs(&addr, ""),
            one_minute,
            "Kafka {version}: not declared"
        );
        graceful(&b.stop(Duration::from_secs(10)).await);
    }
}

const GROWING: &str = r#"kafka "grow" {
  version = 3
  topic "orders" {
    partitions = 2
    config = { "retention.ms" = 3600000 }
  }
}
"#;

#[tokio::test(flavor = "current_thread")]
async fn converge_raises_partitions_and_sets_changed_configs_and_never_removes() {
    let b = harness().boot(GROWING).await.unwrap();
    let addr = backend(&b);
    assert_eq!(
        find(&resources(&b).await, "topic", "orders").info["partitions"],
        "2"
    );
    assert_eq!(topic_configs(&addr, "orders")["retention.ms"], "3600000");
    // Someone sets a config the block does not mention: converge leaves it.
    let mut configs = topic_configs(&addr, "orders");
    configs.insert("segment.ms".into(), "600000".into());
    set_topic_configs(&addr, "orders", &configs);
    // The block changes: more partitions, a changed config and a new one. Go would have created nothing and changed
    // nothing, the topic existing.
    let changed = GROWING.replace("partitions = 2", "partitions = 5").replace(
        "{ \"retention.ms\" = 3600000 }",
        "{ \"retention.ms\" = 7200000, \"cleanup.policy\" = \"compact\" }",
    );
    let mut w = with(&b);
    w.instance.spec = hcl::parse_block(&changed, &b.module.manifest.schema)
        .unwrap()
        .spec;
    b.module.converge(&w).await.unwrap();
    assert_eq!(
        find(&resources(&b).await, "topic", "orders").info["partitions"],
        "5"
    );
    let now = topic_configs(&addr, "orders");
    assert_eq!(now["retention.ms"], "7200000");
    assert_eq!(now["cleanup.policy"], "compact");
    assert_eq!(
        now["segment.ms"], "600000",
        "a config the block does not name is kept"
    );
    // Fewer partitions than the topic has: Kafka cannot remove them, so converge keeps them and succeeds.
    w.instance.spec = hcl::parse_block(
        &GROWING.replace("partitions = 2", "partitions = 1"),
        &b.module.manifest.schema,
    )
    .unwrap()
    .spec;
    b.module.converge(&w).await.unwrap();
    assert_eq!(
        find(&resources(&b).await, "topic", "orders").info["partitions"],
        "5"
    );
    // A block without the topic: nothing is deleted (the module has no prune).
    w.instance.spec = hcl::parse_block(
        "kafka \"grow\" {\n  version = 3\n}\n",
        &b.module.manifest.schema,
    )
    .unwrap()
    .spec;
    b.module.converge(&w).await.unwrap();
    assert!(b.module.objects(&w.instance).await.unwrap().is_empty());
    assert_eq!(
        find(&resources(&b).await, "topic", "orders").info["partitions"],
        "5"
    );
    graceful(&b.stop(Duration::from_secs(10)).await);
}

#[tokio::test(flavor = "current_thread")]
async fn the_app_sees_topics_and_lag_produces_tails_and_a_wake_keeps_the_data() {
    let b = boot_example().await;
    let addr = backend(&b);
    let produce = |value: &str| RunAction {
        instance: b.instance.clone(),
        action: "produce".into(),
        resource: "orders".into(),
        input: Some(value.into()),
        values: Default::default(),
        form: false,
    };
    assert_eq!(
        b.module.run_action(&produce("first")).await.unwrap(),
        "produced to orders, partition 0 offset 0"
    );
    let mut bad = produce("x");
    bad.action = "purge".into();
    assert!(b.module.run_action(&bad).await.is_err());
    // A consumer group that committed nothing of what was produced since lags by it.
    commit(&addr, "billing", "orders", 0);
    assert_eq!(
        b.module.run_action(&produce("second")).await.unwrap(),
        "produced to orders, partition 0 offset 1"
    );
    let rs = resources(&b).await;
    let orders = find(&rs, "topic", "orders");
    assert_eq!(orders.info["high"], "2");
    assert_eq!(orders.info["parts"], "2,0,0");
    assert_eq!(orders.status, "3 partitions · high-water 2");
    let billing = find(&rs, "group", "billing");
    assert_eq!(billing.info["lag"], "2");
    assert_eq!(billing.info["members"], "0");

    // The tail starts with what the topic holds, then shows what arrives.
    let args = TailArgs {
        panel: "tail".into(),
        selector: "orders".into(),
        instance: b.instance.clone(),
    };
    let mut stream = b.module.tail(&args).unwrap();
    let mut next = async || -> Row {
        tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    };
    let first = next().await;
    assert_eq!(
        (
            first.cells["value"].as_str(),
            first.cells["offset"].as_str()
        ),
        ("first", "0")
    );
    assert_eq!(next().await.cells["value"], "second");
    let long = "x".repeat(1000);
    b.module.run_action(&produce(&long)).await.unwrap();
    let row = next().await;
    assert_eq!(row.cells["offset"], "2");
    assert!(row.cells["value"].ends_with('…') && row.cells["value"].len() < 300);
    drop(stream);

    // Doze puts an idle broker to sleep and wakes it for the next client: the messages are still there.
    let (stops, awake) = b.sleep_and_wake(Duration::from_secs(10)).await.unwrap();
    graceful(&stops);
    assert!(!awake.fresh);
    assert_eq!(
        find(&resources(&awake).await, "topic", "orders").info["high"],
        "3"
    );
    graceful(&awake.stop(Duration::from_secs(10)).await);
}

#[tokio::test(flavor = "current_thread")]
async fn a_mistake_is_refused_before_boot_at_its_line() {
    let e = harness()
        .boot("kafka \"bad\" {\n  version = 4\n  topic \"orders\" {\n    config = { \"retention.msec\" = 1 }\n  }\n}\n")
        .await
        .unwrap_err();
    assert!(
        e.contains("Unknown topic config name: retention.msec"),
        "{e}"
    );
    assert!(e.contains("did you mean \"retention.ms\"?"), "{e}");
    let e = harness()
        .boot("kafka \"bad\" {\n  version = \"3.7\"\n}\n")
        .await
        .unwrap_err();
    assert!(e.contains("version = 3"), "{e}");
}

/// Run by hand, the module face says what it is and where the broker's help is, instead of the bare error of a
/// standard input that is not doze's channel ("doze module: Invalid argument (os error 22)").
#[test]
fn the_module_face_run_by_hand_says_what_it_is_and_how_it_is_run() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_doze-broker"))
        .arg("module")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    assert!(!out.status.success());
    let said = String::from_utf8_lossy(&out.stderr);
    for words in ["doze module", "doze starts it", "doze-broker --help"] {
        assert!(said.contains(words), "{words:?} not in {said:?}");
    }
    assert!(!said.contains("os error"), "{said:?}");
}

const KEEPING: &str = r#"kafka "keep" {
  version = VERSION
  topic "orders" {
    config = { "retention.ms" = 3600000, "segment.ms" = 600000 }
  }
  topic "audit" {
    config = { "retention.bytes" = 1000000 }
  }
}
"#;

/// A setting taken out of doze.hcl is taken off the topic, so a retention nobody can see any more does not go on
/// deleting; one that someone else set, or changed since, is theirs. On Kafka 1 (no IncrementalAlterConfigs) and 3.
#[tokio::test(flavor = "current_thread")]
async fn a_setting_taken_out_of_doze_hcl_is_taken_off_the_topic() {
    for version in ["1", "3"] {
        let text = KEEPING.replace("VERSION", version);
        let b = harness().boot(&text).await.unwrap();
        let addr = backend(&b);
        let spec = |text: &str| {
            let mut w = with(&b);
            w.instance.spec = hcl::parse_block(text, &b.module.manifest.schema)
                .unwrap()
                .spec;
            w
        };
        // The console sets one of its own, and changes one that doze.hcl declares.
        let mut configs = topic_configs(&addr, "orders");
        configs.insert("retention.bytes".into(), "5000000".into());
        configs.insert("segment.ms".into(), "700000".into());
        set_topic_configs(&addr, "orders", &configs);
        // The settings of `orders` go, and the whole of `audit`.
        let less =
            format!("kafka \"keep\" {{\n  version = {version}\n  topic \"orders\" {{}}\n}}\n");
        b.module.converge(&spec(&less)).await.unwrap();
        let now = topic_configs(&addr, "orders");
        assert_eq!(now.get("retention.ms"), None, "Kafka {version}");
        assert_eq!(now["segment.ms"], "700000", "changed since: it is theirs");
        assert_eq!(now["retention.bytes"], "5000000", "never declared");
        assert_eq!(topic_configs(&addr, "audit").get("retention.bytes"), None);
        assert_eq!(
            find(&resources(&b).await, "topic", "audit").info["partitions"],
            "1",
            "the topic itself stays"
        );
        graceful(&b.stop(Duration::from_secs(10)).await);
    }
}

/// A store from before doze kept which settings it declared: nobody knows whose they are, so none is taken off, and those
/// that delete records are said once, for every topic.
#[tokio::test(flavor = "current_thread")]
async fn settings_of_a_store_from_before_the_record_are_left_alone() {
    let text = KEEPING.replace("VERSION", "3");
    let b = harness().boot(&text).await.unwrap();
    let addr = backend(&b);
    std::fs::remove_file(std::path::Path::new(&b.instance.data_dir).join("declared.json")).unwrap();
    let mut w = with(&b);
    let less = "kafka \"keep\" {\n  version = 3\n  topic \"orders\" {}\n}\n";
    w.instance.spec = hcl::parse_block(less, &b.module.manifest.schema)
        .unwrap()
        .spec;
    let (module, said) = warnings().await;
    module.converge(&w).await.unwrap();
    assert_eq!(topic_configs(&addr, "orders")["retention.ms"], "3600000");
    assert_eq!(topic_configs(&addr, "audit")["retention.bytes"], "1000000");
    let warned = |said: &str| {
        said.starts_with(
            "topic audit: retention.bytes=1000000 deletes records and is not in doze.hcl",
        )
    };
    let count = || said.lock().unwrap().iter().filter(|s| warned(s)).count();
    // The answer may overtake the line.
    for _ in 0..100 {
        if count() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count(), 1, "{said:?}");
    // Killed before it has flushed, the broker would have to check every partition at the next start.
    let plan = b.module.plan(&w).await.unwrap();
    assert_eq!(plan.processes[0].stop_grace_ms, Some(60_000));
    graceful(&b.stop(Duration::from_secs(10)).await);
}
