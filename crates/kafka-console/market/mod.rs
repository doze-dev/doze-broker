//! The "market" world as view-models, so a page can be rendered and looked at with no broker: [`Market`], a
//! [`Source`] the tests serve. Built for the tests and with the feature `market` (the integration tests'); never in a
//! release build.

pub mod access;
pub mod config;
pub mod data;
pub mod groups;
pub mod log;
pub mod settings;
pub mod story;
pub mod tape;
pub mod topics;
pub mod write;

use crate::model::{
    Access, Attention, ConnectView, HeldBack, HomeState, HomeView, InstanceView, ProbeView, Rule,
    Span, StopView, Verdict,
};
use crate::snippets;
use crate::source::{HomePages, Live, Source};

/// The market world as a source: every page answers from fixtures, nothing changes, and there is no broker behind it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Market;

impl Source for Market {
    fn broker(&self) -> Option<&Live> {
        None
    }
}

/// `127.0.0.1:9092`.
pub const ADDRESS: &str = "127.0.0.1:9092";

/// The access of the default world: open.
#[must_use]
pub fn access_open() -> Access {
    Access {
        label: "Open".to_owned(),
        sasl: false,
        detail: "No sign-in, no ACLs, plain TCP".to_owned(),
    }
}

fn ok_rule(title: &str, detail: Vec<Span>, value: &str) -> Rule {
    Rule {
        ok: true,
        title: title.to_owned(),
        detail,
        value: value.to_owned(),
    }
}

/// The advertised listener of the default world: three rules that pass.
#[must_use]
pub fn probe_ok() -> ProbeView {
    ProbeView {
        verdict: Verdict::Reachable,
        rules: vec![
            ok_rule(
                "The listener answers",
                vec![Span::text(format!(
                    "Dialled {ADDRESS} and asked ApiVersions"
                ))],
                "2 ms",
            ),
            ok_rule(
                "It says where clients should reconnect",
                vec![
                    Span::text("Metadata names this broker at "),
                    Span::mono(ADDRESS),
                    Span::text(": the advertised host and port equal the listener"),
                ],
                "Metadata",
            ),
            ok_rule(
                "That address is reachable",
                vec![Span::text(
                    "Dialled the advertised address back and got an answer",
                )],
                "2 ms",
            ),
        ],
        listen: ADDRESS.to_owned(),
        advertised: ADDRESS.to_owned(),
        same: true,
        metadata_version: 12,
    }
}

/// The instance card of the default world (Nov 9, 22:14, up 3 d 4 h).
#[must_use]
pub fn instance() -> InstanceView {
    InstanceView {
        started: "Nov 6 18:02 UTC".to_owned(),
        up_secs: 3 * 86_400 + 4 * 3600 + 12 * 60,
        last_stop: StopView::Clean,
        open_partitions: 21,
        max_open_partitions: 64,
        open_files: Some(118),
        resident_bytes: Some(4_718_592),
        threads: Some(3),
        profile: "Kafka 4".to_owned(),
        access: access_open(),
        data_dir: "~/market/data/kafka".to_owned(),
    }
}

/// The transaction of the attention card: `orders-eos`, 41 s into 60 s.
#[must_use]
pub fn attention() -> Attention {
    Attention {
        count: 1,
        transactional_id: "orders-eos".to_owned(),
        producer_id: 4017,
        producer_epoch: 2,
        partition: "orders-0".to_owned(),
        topic: "orders".to_owned(),
        since: "22:13:33 UTC".to_owned(),
        timeout_secs: 60,
        elapsed_secs: 41,
        held_back: Some(HeldBack {
            last_stable: 16_098,
            high_watermark: 16_104,
        }),
    }
}

/// Home in one of its three states.
#[must_use]
pub fn home(state: HomeState) -> HomeView {
    let mut instance = instance();
    let (topics, partitions) = match state {
        HomeState::Quiet => {
            instance.up_secs = 120;
            instance.last_stop = StopView::None;
            "Nov 9 22:12 UTC".clone_into(&mut instance.started);
            instance.open_partitions = 0;
            instance.open_files = None;
            instance.resident_bytes = Some(3_250_000);
            (0, 0)
        }
        _ => (9, 21),
    };
    let spoke = (state != HomeState::Quiet).then(crate::market::tape::spoke);
    HomeView {
        state,
        listen: ADDRESS.to_owned(),
        loopback: true,
        topics,
        partitions,
        probe: probe_ok(),
        instance,
        unchecked: 0,
        spoke,
        disk: None,
        offline: Vec::new(),
    }
}

/// Connect for the default world.
#[must_use]
pub fn connect() -> ConnectView {
    ConnectView {
        listen: ADDRESS.to_owned(),
        loopback: true,
        probe: probe_ok(),
        access: access_open(),
        snippets: snippets::for_address(ADDRESS),
    }
}

/// The top bar of the default world.
#[must_use]
pub fn chrome() -> crate::model::Chrome {
    crate::model::Chrome {
        address: ADDRESS.to_owned(),
        profile: "Kafka 4 profile".to_owned(),
        security: "Open".to_owned(),
        locked: false,
        unprotected: false,
    }
}

impl HomePages for Market {
    fn schemas(&self) -> &crate::schemas::Schemas {
        static NONE: crate::schemas::Schemas =
            crate::schemas::Schemas::Off(crate::schemas::Off::Absent);
        &NONE
    }

    async fn chrome(&self) -> crate::model::Chrome {
        chrome()
    }

    async fn home(&self, hint: Option<&str>) -> HomeView {
        home(match hint {
            Some("quiet") => HomeState::Quiet,
            Some("attention") => HomeState::Attention(attention()),
            _ => HomeState::Steady,
        })
    }

    async fn connect(&self) -> ConnectView {
        connect()
    }

    async fn probe(&self, _fresh: bool) -> ProbeView {
        probe_ok()
    }
}
