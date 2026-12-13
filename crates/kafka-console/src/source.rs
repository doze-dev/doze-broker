//! Where the pages get their view-models: a [`Source`]. The binary's is a live broker ([`Live`]); the tests' is the
//! "market" world (`crates/kafka-console/market`, never in a release build).
//!
//! Handlers ask the source for a model and render it; they never know which kind it is. One trait per page group says what
//! those pages ask; [`Source`] is all of them, and the one question no page asks a fixture: the live broker behind it.

use crate::backend::Backend;
use crate::facts::Facts;
use crate::probe::Prober;

mod access;
mod config;
mod data;
mod groups;
mod home;
mod log;
mod settings;
mod tape;
mod topics;
mod write;

pub use access::AccessPages;
pub use config::ConfigPages;
pub use data::{DataPages, ErasedAll};
pub use groups::GroupPages;
pub use home::HomePages;
pub use log::LogPages;
pub use settings::SettingsPages;
pub use tape::TapePages;
pub use topics::TopicPages;
pub use write::WritePages;

/// Everything the pages ask, and the live broker behind it (`None` for the fixtures): the door, the Lab and the cleaner
/// act on a broker, never on a world of view-models.
pub trait Source:
    HomePages
    + TopicPages
    + TapePages
    + DataPages
    + GroupPages
    + SettingsPages
    + AccessPages
    + ConfigPages
    + LogPages
    + WritePages
    + std::fmt::Debug
    + Send
    + Sync
    + 'static
{
    /// The live broker, if this source is one (`None` for the fixtures).
    fn broker(&self) -> Option<&Live>;
}

/// A live broker: the in-process handle, how it was started, and the advertised-listener check.
#[derive(Debug)]
pub struct Live {
    pub backend: Backend,
    pub facts: Facts,
    pub prober: Prober,
    /// What the broker was asked, if the console was started with a recorder.
    pub recorder: Option<std::sync::Arc<crate::recorder::Recorder>>,
    /// The flags and the rest of how the binary started the broker (empty where not known).
    pub start: crate::facts::start::StartFacts,
    /// The Lab, when it is on (`--lab`, the default): the broker's fault table and the rehearsals kept. None: switched off.
    pub lab: Option<std::sync::Arc<crate::lab::Lab>>,
    /// The door that closes to other machines while the broker has ACLs; None: nothing to close (a loopback console,
    /// or `--console-unprotected`).
    pub door: Option<crate::http::door::Door>,
    /// The schema registry beside the broker, or why there is none.
    pub schemas: crate::schemas::Schemas,
    /// The looks at the data directory a page asked for: each topic's growth, and the last heads-up (nothing samples on a
    /// timer).
    pub growth: crate::growth::Growth,
}

impl Live {
    #[must_use]
    pub fn new(backend: Backend, facts: Facts) -> Self {
        let prober = Prober::new(facts.clone(), backend.clone());
        Self {
            backend,
            facts,
            prober,
            recorder: None,
            start: crate::facts::start::StartFacts::default(),
            lab: None,
            door: None,
            schemas: crate::schemas::Schemas::default(),
            growth: crate::growth::Growth::default(),
        }
    }

    /// The same, closing to other machines while the broker has ACLs (a console beyond loopback that only an open broker let
    /// start without `--console-unprotected`).
    #[must_use]
    pub fn with_door(mut self, door: crate::http::door::Door) -> Self {
        self.door = Some(door);
        self
    }

    /// The same, with the Lab on over the fault table the server was given.
    #[must_use]
    pub fn with_lab(mut self, table: std::sync::Arc<kafka_server::fault::FaultTable>) -> Self {
        self.lab = Some(std::sync::Arc::new(crate::lab::Lab::new(table)));
        self
    }

    /// The same, with the schema registry (or why there is none).
    #[must_use]
    pub fn with_schemas(mut self, schemas: crate::schemas::Schemas) -> Self {
        self.schemas = schemas;
        self
    }

    /// The same, told how the binary started the broker: the Settings and Access pages say it.
    #[must_use]
    pub fn with_start(mut self, start: crate::facts::start::StartFacts) -> Self {
        self.start = start;
        self
    }

    /// The same source reading `recorder`.
    #[must_use]
    pub fn with_recorder(mut self, recorder: std::sync::Arc<crate::recorder::Recorder>) -> Self {
        self.recorder = Some(recorder);
        self
    }
}

impl Source for Live {
    fn broker(&self) -> Option<&Live> {
        Some(self)
    }
}
