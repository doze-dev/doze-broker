//! Configs as converge changes them: a topic's declared keys, and the broker-level retention overrides that doze.hcl
//! takes back when it declares retention.
//!
//! Where the broker offers IncrementalAlterConfigs (every Kafka major it stands for but 1) only the keys meant are sent,
//! so a change made by someone else between the read and the write is kept. Kafka 1 has only AlterConfigs, which
//! replaces every config of the resource: there the resource's own configs are read and sent back with the change, and a
//! change made between the two is lost (nothing else is offered).

use std::collections::BTreeMap;

use doze_module::Result;
use doze_module::proto::msg::error::{Error, ErrorKind};
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::{
    AlterConfigsRequest, AlterConfigsResponse, ApiKey, ApiVersionsRequest, ApiVersionsResponse,
    DescribeConfigsRequest, DescribeConfigsResponse, IncrementalAlterConfigsRequest,
    IncrementalAlterConfigsResponse, MetadataRequest, MetadataResponse,
};
use kafka_protocol::protocol::StrBytes;

use super::{Client, DYNAMIC_TOPIC_CONFIG, TOPIC_RESOURCE, refused_as, text};

/// The resource type of a broker (its node id), or of the cluster's defaults (the empty name).
const BROKER_RESOURCE: i8 = 4;
/// The config source of a config set on one broker by its node id.
const DYNAMIC_BROKER_CONFIG: i8 = 2;
/// The config source of a config set for every broker (the resource named "").
const DYNAMIC_DEFAULT_BROKER_CONFIG: i8 = 3;
/// IncrementalAlterConfigs' operations.
const SET: i8 = 0;
const DELETE: i8 = 1;

/// One resource whose configs converge changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Resource<'a> {
    kind: i8,
    name: &'a str,
    /// The source DescribeConfigs gives a config set on this resource itself.
    own: i8,
}

impl<'a> Resource<'a> {
    pub(crate) fn topic(name: &'a str) -> Self {
        Self {
            kind: TOPIC_RESOURCE,
            name,
            own: DYNAMIC_TOPIC_CONFIG,
        }
    }

    /// The defaults every broker takes (what the console's broker settings change).
    pub(crate) fn cluster() -> Self {
        Self {
            kind: BROKER_RESOURCE,
            name: "",
            own: DYNAMIC_DEFAULT_BROKER_CONFIG,
        }
    }

    /// One broker, by its node id.
    pub(crate) fn node(id: &'a str) -> Self {
        Self {
            kind: BROKER_RESOURCE,
            name: id,
            own: DYNAMIC_BROKER_CONFIG,
        }
    }

    pub(crate) fn what(&self) -> String {
        match (self.kind, self.name) {
            (BROKER_RESOURCE, "") => "the broker defaults".to_owned(),
            (BROKER_RESOURCE, id) => format!("broker {id}"),
            (_, name) => format!("topic {name}"),
        }
    }
}

impl Client {
    /// Whether the broker offers IncrementalAlterConfigs (it does unless it stands for Kafka 1).
    pub(crate) async fn offers_incremental(&mut self) -> Result<bool> {
        let a: ApiVersionsResponse = self
            .call(ApiKey::ApiVersions, 0, &ApiVersionsRequest::default())
            .await?;
        let key = ApiKey::IncrementalAlterConfigs as i16;
        Ok(a.error_code == 0 && a.api_keys.iter().any(|k| k.api_key == key))
    }

    /// The broker's node id (the first, and only, broker Metadata lists).
    pub(crate) async fn node_id(&mut self) -> Result<i32> {
        let mut q = MetadataRequest::default();
        q.topics = Some(Vec::new());
        let a: MetadataResponse = self.call(ApiKey::Metadata, 1, &q).await?;
        a.brokers
            .first()
            .map(|b| b.node_id.0)
            .ok_or_else(|| Error::new(ErrorKind::Internal, "Metadata named no broker".to_owned()))
    }

    /// The configs set on the resource itself (not the defaults it falls back to), of `keys` or every one.
    pub(crate) async fn own_configs(
        &mut self,
        on: Resource<'_>,
        keys: Option<&[&str]>,
    ) -> Result<BTreeMap<String, String>> {
        let mut r = DescribeConfigsResource::default();
        r.resource_type = on.kind;
        r.resource_name = text(on.name);
        r.configuration_keys = keys.map(|k| k.iter().map(|k| text(k)).collect());
        let mut q = DescribeConfigsRequest::default();
        q.resources.push(r);
        let a: DescribeConfigsResponse = self.call(ApiKey::DescribeConfigs, 1, &q).await?;
        let Some(res) = a.results.into_iter().next() else {
            return Ok(BTreeMap::new());
        };
        if res.error_code != 0 {
            return Err(refused_as(
                &on.what(),
                "its configs cannot be read",
                res.error_code,
                res.error_message.as_ref(),
            ));
        }
        Ok(res
            .configs
            .into_iter()
            .filter(|c| c.config_source == on.own)
            .filter_map(|c| Some((c.name.to_string(), c.value?.to_string())))
            .collect())
    }

    /// Sets each config given a value and removes each given none, leaving the resource's other configs as they are.
    pub(crate) async fn change_configs(
        &mut self,
        on: Resource<'_>,
        incremental: bool,
        changes: &BTreeMap<String, Option<String>>,
    ) -> Result<()> {
        if incremental {
            return self.change_incrementally(on, changes).await;
        }
        // Kafka 1: the whole set, read and written back with the changes laid over it.
        let mut all = self.own_configs(on, None).await?;
        for (k, v) in changes {
            match v {
                Some(v) => all.insert(k.clone(), v.clone()),
                None => all.remove(k),
            };
        }
        self.replace_configs(on, &all).await
    }

    async fn change_incrementally(
        &mut self,
        on: Resource<'_>,
        changes: &BTreeMap<String, Option<String>>,
    ) -> Result<()> {
        use kafka_protocol::messages::incremental_alter_configs_request::{
            AlterConfigsResource, AlterableConfig,
        };
        let mut r = AlterConfigsResource::default();
        r.resource_type = on.kind;
        r.resource_name = text(on.name);
        for (k, v) in changes {
            let mut c = AlterableConfig::default();
            c.name = text(k);
            c.config_operation = if v.is_some() { SET } else { DELETE };
            c.value = v.as_deref().map(text);
            r.configs.push(c);
        }
        let mut q = IncrementalAlterConfigsRequest::default();
        q.resources.push(r);
        let a: IncrementalAlterConfigsResponse =
            self.call(ApiKey::IncrementalAlterConfigs, 0, &q).await?;
        answered(
            &on,
            a.responses
                .first()
                .map(|r| (r.error_code, r.error_message.as_ref())),
        )
    }

    /// Replaces every config set on the resource with `configs` (AlterConfigs).
    async fn replace_configs(
        &mut self,
        on: Resource<'_>,
        configs: &BTreeMap<String, String>,
    ) -> Result<()> {
        use kafka_protocol::messages::alter_configs_request::{
            AlterConfigsResource, AlterableConfig,
        };
        let mut r = AlterConfigsResource::default();
        r.resource_type = on.kind;
        r.resource_name = text(on.name);
        for (k, v) in configs {
            let mut c = AlterableConfig::default();
            c.name = text(k);
            c.value = Some(text(v));
            r.configs.push(c);
        }
        let mut q = AlterConfigsRequest::default();
        q.resources.push(r);
        let a: AlterConfigsResponse = self.call(ApiKey::AlterConfigs, 0, &q).await?;
        answered(
            &on,
            a.responses
                .first()
                .map(|r| (r.error_code, r.error_message.as_ref())),
        )
    }
}

fn answered(on: &Resource<'_>, first: Option<(i16, Option<&StrBytes>)>) -> Result<()> {
    match first {
        Some((code, message)) if code != 0 => Err(refused_as(
            &on.what(),
            "its configs cannot be set",
            code,
            message,
        )),
        _ => Ok(()),
    }
}
