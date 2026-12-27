//! Changing the configs of one resource, as Apache Kafka 4.3.1 does (source: `ConfigAdminManager.preprocess`,
//! `ControllerConfigurationValidator`, `ConfigurationControlManager`): the same for the legacy AlterConfigs, which
//! replaces what a resource has, and for IncrementalAlterConfigs, which changes it.

use std::collections::HashMap;

use kafka_auth::authz::{Operation, ResourceType};
use kafka_storage::fs::Fs;
use kafka_wire::ResponseError as E;
use kafka_wire::ids::{GroupId, TopicName};

use crate::configs::{self, Change};
use crate::guard::{CLUSTER_DENIED, GROUP_DENIED, TOPIC_DENIED};
use crate::handlers::create_topics::name_message;
use crate::refusal::Refusal;
use crate::{Broker, Caller, blocking};

pub(crate) use kafka_wire::config_resource::{BROKER, BROKER_LOGGER, CLIENT_METRICS, GROUP, TOPIC};

/// What a request asks of one resource.
#[derive(Debug, Clone)]
pub(super) struct Resource {
    pub(super) kind: i8,
    pub(super) name: String,
    pub(super) changes: Vec<Change>,
    /// An operation number IncrementalAlterConfigs does not have, if one was given.
    pub(super) bad_op: Option<i8>,
}

/// An operation number IncrementalAlterConfigs does not have, if the request gave one.
fn bad_operation(r: &Resource) -> Result<(), Refusal> {
    match r.bad_op {
        Some(op) => Err(Refusal::new(
            E::InvalidRequest,
            format!("Unknown operations type {op}"),
        )),
        None => Ok(()),
    }
}

/// What Kafka says of a resource type this broker does not take, or does not know.
pub(crate) fn unsupported(kind: i8) -> Refusal {
    let name = match kind {
        8 => "BROKER_LOGGER",
        16 => "CLIENT_METRICS",
        32 => "GROUP",
        _ => return Refusal::new(E::InvalidRequest, format!("Unknown resource type {kind}")),
    };
    Refusal::new(
        E::InvalidRequest,
        format!("Unsupported resource type: {name}"),
    )
}

impl<F: Fs> Broker<F> {
    /// Each resource, in the order given: `None` if it was changed (or, with `validate_only`, could be), else why not.
    /// `replace` is the legacy request: the configs given are all the resource is to have.
    pub(super) async fn alter_resources(
        &self,
        caller: &Caller,
        resources: &[Resource],
        validate_only: bool,
        replace: bool,
    ) -> Vec<Option<Refusal>> {
        let _one_change_at_a_time = self.config_admin.lock().await;
        let mut count: HashMap<(i8, &str), usize> = HashMap::new();
        for r in resources {
            *count.entry((r.kind, r.name.as_str())).or_default() += 1;
        }
        let mut out = Vec::with_capacity(resources.len());
        for r in resources {
            let twice = count
                .get(&(r.kind, r.name.as_str()))
                .is_some_and(|n| *n > 1);
            out.push(if twice {
                Some(Refusal::new(
                    E::InvalidRequest,
                    "Each resource must appear at most once.",
                ))
            } else {
                self.alter_one(caller, r, validate_only, replace)
                    .await
                    .err()
            });
        }
        out
    }

    /// One resource, in Kafka's order (`ConfigAdminManager.preprocess`, then `ControllerApis`): what is wrong with the
    /// request itself (duplicate keys, null values, and for a broker its name and its configs) is said before the
    /// caller's rights are looked at, so a caller without them sees those first; then ALTER_CONFIGS; then the topic.
    async fn alter_one(
        &self,
        caller: &Caller,
        r: &Resource,
        validate_only: bool,
        replace: bool,
    ) -> Result<(), Refusal> {
        configs::check_request(&r.changes)?;
        match r.kind {
            TOPIC => {
                self.alter_access(caller, r, replace)?;
                bad_operation(r)?;
                self.alter_topic(r, validate_only, replace).await
            }
            BROKER => {
                bad_operation(r)?;
                self.alter_broker(caller, r, validate_only, replace).await
            }
            GROUP => {
                self.alter_access(caller, r, replace)?;
                bad_operation(r)?;
                self.alter_group(r, validate_only, replace)
            }
            other => {
                self.alter_access(caller, r, replace)?;
                Err(unsupported(other))
            }
        }
    }

    /// A group's configs (Kafka's `GroupConfig`, checked as its controller checks them): the group need not exist.
    fn alter_group(&self, r: &Resource, validate_only: bool, replace: bool) -> Result<(), Refusal> {
        let group = GroupId::parse(&r.name).ok();
        let current = group
            .as_ref()
            .map(|g| self.group_configs.of(g))
            .unwrap_or_default();
        let next = crate::group_configs::apply(&r.name, &current, &r.changes, replace)?;
        let Some(group) = group else {
            return Err(Refusal::new(
                E::InvalidRequest,
                format!("Group {} is not valid.", r.name),
            ));
        };
        if validate_only {
            return Ok(());
        }
        blocking::run(|| self.meta.set_group_configs(&group, &next)).map_err(|e| {
            tracing::error!(group = %r.name, error = %e, "configs: could not store a group's configs");
            Refusal::new(E::UnknownServerError, "The configs could not be stored.")
        })?;
        self.group_configs.set(&group, next);
        Ok(())
    }

    /// Whether the caller may ALTER_CONFIGS the resource: on the topic; on the cluster for a broker, its client
    /// metrics (and, in IncrementalAlterConfigs only, its loggers); on the group. Any other type is nobody's to
    /// refuse here.
    fn alter_access(&self, caller: &Caller, r: &Resource, replace: bool) -> Result<(), Refusal> {
        let ask = |kind: ResourceType| {
            self.authz
                .allows(caller, kind, &r.name, Operation::AlterConfigs)
        };
        let cluster = || self.cluster_allows(caller, Operation::AlterConfigs);
        let (allowed, error, message) = match r.kind {
            TOPIC => (
                ask(ResourceType::Topic),
                E::TopicAuthorizationFailed,
                TOPIC_DENIED,
            ),
            BROKER | CLIENT_METRICS => (cluster(), E::ClusterAuthorizationFailed, CLUSTER_DENIED),
            BROKER_LOGGER if !replace => (cluster(), E::ClusterAuthorizationFailed, CLUSTER_DENIED),
            GROUP => (
                ask(ResourceType::Group),
                E::GroupAuthorizationFailed,
                GROUP_DENIED,
            ),
            _ => return Ok(()),
        };
        allowed
            .then_some(())
            .ok_or_else(|| Refusal::new(error, message))
    }

    async fn alter_topic(
        &self,
        r: &Resource,
        validate_only: bool,
        replace: bool,
    ) -> Result<(), Refusal> {
        if r.name.is_empty() {
            return Err(Refusal::new(
                E::InvalidRequest,
                "Default topic resources are not allowed.",
            ));
        }
        let name = TopicName::parse(&r.name)
            .map_err(|e| Refusal::new(E::InvalidTopicException, name_message(e, &r.name)))?;
        let existing = self.meta.topic(&name);
        let current = existing
            .as_ref()
            .filter(|_| !replace)
            .map(|t| t.config.clone())
            .unwrap_or_default();
        // The configs are judged before the topic's absence is.
        let next = configs::apply(&self.defaults.get(), &current, &r.changes)?;
        let missing = || {
            Refusal::new(
                E::UnknownTopicOrPartition,
                format!("The topic '{}' does not exist.", r.name),
            )
        };
        let Some(existing) = existing else {
            return Err(missing());
        };
        if validate_only {
            return Ok(());
        }
        // By its id: the configs were worked out from this topic, and a topic deleted and made again under the name
        // meanwhile is not given them.
        let changed = blocking::run(|| {
            self.meta
                .update_topic_by_id(existing.id, |t| t.with_config(next))
        })
        .map_err(|e| {
            tracing::error!(topic = %r.name, error = %e, "configs: could not store a topic's configs");
            Refusal::new(E::UnknownServerError, "The configs could not be stored.")
        })?
        .ok_or_else(missing)?;
        self.partitions.reconfigure(Some(changed.id)).await;
        if r.changes.iter().any(|c| c.name.starts_with("retention.")) {
            self.seen_to(&changed.name);
        }
        Ok(())
    }

    async fn alter_broker(
        &self,
        caller: &Caller,
        r: &Resource,
        validate_only: bool,
        replace: bool,
    ) -> Result<(), Refusal> {
        let node = self.config.node_id;
        if !r.name.is_empty() {
            let id: i32 = r.name.parse().map_err(|_| {
                Refusal::new(
                    E::InvalidRequest,
                    format!("Node id must be an integer, but it is: {}", r.name),
                )
            })?;
            if id != node {
                return Err(Refusal::new(
                    E::InvalidRequest,
                    format!(
                        "Unexpected broker id, expected {node}, but received {}",
                        r.name
                    ),
                ));
            }
        }
        let mut dynamic = self.defaults.dynamic();
        let scope = if r.name.is_empty() {
            &mut dynamic.cluster
        } else {
            &mut dynamic.own
        };
        let current = if replace {
            Default::default()
        } else {
            scope.clone()
        };
        *scope = configs::apply_to_broker(&current, &r.changes)?;
        // After the name and the configs are found valid, as Kafka does: that is the broker's own preprocessing.
        self.alter_access(caller, r, replace)?;
        if validate_only {
            return Ok(());
        }
        let key = if r.name.is_empty() {
            String::new()
        } else {
            node.to_string()
        };
        let stored = if r.name.is_empty() {
            &dynamic.cluster
        } else {
            &dynamic.own
        };
        blocking::run(|| self.meta.set_broker_configs(&key, stored)).map_err(|e| {
            tracing::error!(error = %e, "configs: could not store the broker's configs");
            Refusal::new(E::UnknownServerError, "The configs could not be stored.")
        })?;
        self.defaults.set(dynamic);
        self.partitions.reconfigure(None).await;
        Ok(())
    }
}
