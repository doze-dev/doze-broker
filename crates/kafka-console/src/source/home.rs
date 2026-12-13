//! What the top bar, Home and Connect ask of the source: the chrome, Home, the Connect page, the advertised-listener check
//! and the schema registry beside the broker.

use super::Live;
use crate::facts::{self, Facts};
use crate::format::date_time;
use crate::gather;
use crate::model::{Access, Chrome, ConnectView, HomeView, ProbeView};
use crate::snippets;

/// What the top bar, Home and Connect ask.
pub trait HomePages {
    /// The schema registry, or why there is none (the fixtures have none).
    fn schemas(&self) -> &crate::schemas::Schemas;

    /// The top bar.
    fn chrome(&self) -> impl Future<Output = Chrome> + Send;

    /// Home. `hint` names a state (`quiet`, `attention`) for the fixtures only; a live broker decides by its data.
    fn home(&self, hint: Option<&str>) -> impl Future<Output = HomeView> + Send;

    /// Connect.
    fn connect(&self) -> impl Future<Output = ConnectView> + Send;

    /// The advertised-listener check, from the last result or a new one; `fresh` forces a new one.
    fn probe(&self, fresh: bool) -> impl Future<Output = ProbeView> + Send;
}

impl Live {
    fn access(&self) -> Access {
        let (acls, allow) = self
            .backend
            .instance()
            .map_or((0, true), |i| (i.acls, i.acl_default_allow));
        facts::access(&self.facts, acls, allow)
    }

    /// Home. A read of Home never dials: it shows what the last advertised-listener check said, however old, or "Not
    /// checked" before the first. Home can be refreshed on an interval, and a dial of an unreachable address can hold a read
    /// for up to 1.5 s; only "Check again" (`POST /api/v1/probe`) dials.
    async fn home_view(&self) -> HomeView {
        let now = kafka_wire::ids::TimestampMs::now().get();
        let (topics, partitions) = gather::counts(&self.backend).await;
        let looked = gather::nearest(&self.backend, now).await;
        let access = self.access();
        let instance = self
            .backend
            .instance()
            .map(|i| gather::instance_view(&i, &self.facts, access, now));
        let probe = self.prober.peek();
        let instance = instance.unwrap_or_else(|| unknown_instance(&self.facts));
        HomeView {
            state: gather::choose(topics, looked.attention),
            listen: self.facts.bootstrap(),
            loopback: self.facts.loopback(),
            topics,
            partitions,
            probe,
            instance,
            unchecked: looked.unchecked,
            spoke: self.recorder.as_ref().map(|r| r.spoke()),
            disk: gather::data::alarm(&self.backend, &self.growth).await,
            offline: self
                .backend
                .offline_partitions()
                .into_iter()
                .map(|(topic, partition, cause)| crate::model::OfflinePartition {
                    topic,
                    partition,
                    cause,
                })
                .collect(),
        }
    }
}

/// The instance card for a caller the broker will not describe the cluster to: only what the flags say.
fn unknown_instance(facts: &Facts) -> crate::model::InstanceView {
    crate::model::InstanceView {
        started: date_time(kafka_wire::ids::TimestampMs::now().get()),
        up_secs: 0,
        last_stop: crate::model::StopView::None,
        open_partitions: 0,
        max_open_partitions: 0,
        open_files: None,
        resident_bytes: None,
        threads: None,
        profile: format!("Kafka {}", facts.kafka_major),
        access: facts::access(facts, 0, true),
        data_dir: String::new(),
    }
}

impl HomePages for Live {
    fn schemas(&self) -> &crate::schemas::Schemas {
        &self.schemas
    }

    async fn chrome(&self) -> Chrome {
        facts::chrome(&self.facts, &self.access())
    }

    async fn home(&self, _hint: Option<&str>) -> HomeView {
        self.home_view().await
    }

    async fn connect(&self) -> ConnectView {
        let access = self.access();
        ConnectView {
            listen: self.facts.bootstrap(),
            loopback: self.facts.loopback(),
            probe: self.prober.cached().await,
            access,
            snippets: snippets::for_address(&self.facts.bootstrap()),
        }
    }

    async fn probe(&self, fresh: bool) -> ProbeView {
        if fresh {
            self.prober.run().await
        } else {
            self.prober.cached().await
        }
    }
}
