//! The web console: a view of the broker, in the same process, reading and acting on it through the same handlers and the
//! same authorization as a Kafka client (as the principal `User:__console`).
//!
//! The page layer is the React app in `web/`, built into `web-dist/`, embedded and served
//! by `http::bundle`; it talks to the JSON API in [`api`]. What the API answers is view-models ([`model`]), made from broker answers
//! ([`gather`]) or, for tests, from the market world (`market/`). The pure parts (formatting, the same-origin rule, the words Rust decides) are plain
//! functions with tables of cases.

pub mod api;
pub mod backend;
pub(crate) mod calls;
pub mod config;
pub(crate) mod empty_records;
pub mod facts;
pub(crate) mod format;
pub mod gather;
pub(crate) mod growth;
pub mod http;
pub mod lab;
#[cfg(any(test, feature = "market"))]
#[path = "../market/mod.rs"]
pub mod market;
pub mod model;
pub mod probe;
pub mod recorder;
pub(crate) mod refusal;
pub mod schemas;
pub(crate) mod snippets;
pub mod source;
pub(crate) mod story;
pub(crate) mod tail;
pub(crate) mod teach;
pub(crate) mod validate;
pub mod words;

pub use backend::Backend;
pub use facts::Facts;
pub use http::limits::{Limits, MAX_CONNECTIONS, MAX_STREAMS};
pub use http::serve::{Running, Settings, start, start_on, start_with};
pub use recorder::Recorder;
pub use source::{Live, Source};
