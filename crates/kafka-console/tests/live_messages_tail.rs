//! The Messages tail over a real broker: while nothing is written it does not read the Messages page again, and a
//! record written is still sent.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod support;
mod support_write;

use std::time::Duration;

use http_body_util::BodyExt;
use kafka_wire::messages::ApiKey;
use support::api_get;
use support_write::{World, page, post_form, router_of, world};

async fn produce(w: &World, value: &str) {
    let mut req = post_form(
        "/api/v1/topics/orders/produce",
        &[
            ("partition", "0"),
            ("key", "k"),
            ("value", value),
            ("acks", "1"),
        ],
    );
    req.headers_mut().insert("x-console", "1".parse().unwrap());
    let (status, doc) = page(&w.router(), req).await;
    assert!(status.is_success(), "{doc:.300}");
}

/// Reads the stream until `needle` has been sent, or fails after `within`.
async fn read_until(body: &mut axum::body::Body, needle: &str, within: Duration) -> String {
    let until = tokio::time::Instant::now() + within;
    let mut seen = String::new();
    while !seen.contains(needle) {
        let frame = tokio::time::timeout_at(until, body.frame())
            .await
            .unwrap_or_else(|_| panic!("no {needle:?} within {within:?}; got {seen:.300}"));
        let frame = frame.expect("the stream ended").unwrap();
        if let Some(data) = frame.data_ref() {
            seen.push_str(&String::from_utf8_lossy(data));
        }
    }
    seen
}

#[tokio::test]
async fn a_tail_of_a_quiet_topic_does_not_read_the_page_again_and_still_sends_what_is_written() {
    let w = world("messages-tail", |_, _| {}).await;
    w.create_topic("orders", 3, &[]).await;
    produce(&w, "first").await;
    let (spy, log) = w.backend.recording();
    let app = router_of(&w, spy);
    let res = support::head(&app, api_get("/api/v1/tail/messages?topic=orders&pace=1")).await;
    let mut body = res.into_body();
    let first = read_until(&mut body, "event: rows", Duration::from_secs(5)).await;
    assert!(first.contains("first"), "{first:.400}");
    let pages = |log: &std::sync::Mutex<Vec<ApiKey>>| {
        let calls = log.lock().unwrap();
        calls
            .iter()
            .filter(|k| **k == ApiKey::DescribeConfigs)
            .count()
    };
    let read_once = pages(&log);
    assert!(read_once > 0, "the page asks for the topic's configs");
    // Three looks with nothing written: none of them reads the page.
    let until = tokio::time::Instant::now() + Duration::from_millis(3300);
    while let Ok(frame) = tokio::time::timeout_at(until, body.frame()).await {
        let sent = frame.expect("the stream ended").unwrap();
        let text = String::from_utf8_lossy(sent.data_ref().unwrap()).into_owned();
        assert!(!text.contains("event: rows"), "{text:.300}");
    }
    assert_eq!(pages(&log), read_once, "a quiet look read the whole page");
    produce(&w, "second").await;
    let next = read_until(&mut body, "second", Duration::from_secs(5)).await;
    assert!(!next.contains("first"), "a row was sent twice: {next:.400}");
}
