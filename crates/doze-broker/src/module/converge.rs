//! Keeping the declared topics as declared (converge), naming them for `doze plan` (objects), and the health check.
//!
//! Converge creates a missing topic with its partitions and configs. A topic that
//! exists is brought to what is declared: fewer partitions than declared are raised, and declared configs that differ
//! are set. A config that doze.hcl gave a topic and declares no longer is taken off it (`declared.rs`); one that someone
//! else set is kept, and the log warns if it deletes records. No topic is ever deleted: Kafka cannot remove partitions, so a topic
//! with more than declared keeps them and the log says so; a topic left out of the block keeps its data (and
//! loses the configs doze.hcl gave it), because the module offers no prune.
//!
//! doze.hcl owns the retention it declares (`retention`, `retention_bytes`): the broker is started with it, and a
//! broker-level `log.retention.ms` or `log.retention.bytes` set while it ran (from the console, or a client), which
//! would outrank the start's, is removed, and the log says so. Retention doze.hcl leaves out is the running broker's to
//! change, and is kept.

use std::collections::BTreeMap;
use std::path::Path;

use doze_module::caps::{Converge, Health, Objects};
use doze_module::proto::msg::error::{Error, ErrorKind};
use doze_module::proto::msg::instance::{Object, Toolchain};
use doze_module::{Cx, Result, help};

use super::client::{Client, Resource};
use super::declared::{Declared, deletes};
use super::{Kafka, KafkaSpec, Topic, declared_retention};

/// Log levels of the module protocol.
const WARN: u8 = 1;
const INFO: u8 = 2;

/// What converge did to one topic, in words for the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    Created {
        partitions: i32,
    },
    Raised {
        from: usize,
        to: i32,
    },
    /// More partitions than declared: left as they are.
    Kept {
        has: usize,
        declared: i32,
    },
    Configs(Vec<(String, String)>),
    /// Given by doze.hcl once, and declared no longer: taken off.
    LetGo(Vec<(String, String)>),
    /// On the topic, deleting its records, and not in doze.hcl: left as they are.
    Hidden(Vec<(String, String)>),
}

impl Change {
    fn level(&self) -> u8 {
        match self {
            Change::Kept { .. } | Change::Hidden(_) => WARN,
            Change::Configs(set) if compacts(set) => WARN,
            _ => INFO,
        }
    }

    fn say(&self, topic: &str) -> String {
        match self {
            Change::Created { partitions } => {
                format!("topic {topic}: created with {partitions} partition(s)")
            }
            Change::Raised { from, to } => {
                format!("topic {topic}: partitions raised from {from} to {to}")
            }
            Change::Kept { has, declared } => format!(
                "topic {topic}: has {has} partitions and declares {declared}; Kafka cannot remove partitions, so it keeps {has}"
            ),
            Change::Configs(set) if compacts(set) => format!(
                "topic {topic}: config set: {}; compaction keeps the newest record of each key and deletes every record without one, those already in the topic too",
                list(set)
            ),
            Change::Configs(set) => format!("topic {topic}: config set: {}", list(set)),
            Change::LetGo(gone) => format!(
                "topic {topic}: config removed: {}; doze.hcl declares it no longer",
                list(gone)
            ),
            Change::Hidden(set) => format!(
                "topic {topic}: {} deletes records and is not in doze.hcl; it was left as it is. Declare it there, or remove it from the topic",
                list(set)
            ),
        }
    }
}

/// Whether these configs, set on a topic that was there, start compacting it.
fn compacts(set: &[(String, String)]) -> bool {
    set.iter()
        .any(|(k, v)| k == "cleanup.policy" && deletes(k, v))
}

fn list(configs: &[(String, String)]) -> String {
    let all: Vec<String> = configs.iter().map(|(k, v)| format!("{k}={v}")).collect();
    all.join(", ")
}

/// Brings one topic to what is declared; what was changed. `incremental`: the broker offers IncrementalAlterConfigs.
pub(crate) async fn topic(
    c: &mut Client,
    t: &Topic,
    has: Option<usize>,
    was: &Declared,
    incremental: bool,
) -> Result<Vec<Change>> {
    let want = t.configs();
    let has = match has {
        Some(n) => n,
        None if c.create_topic(&t.name, t.partitions, &want).await? => {
            return Ok(vec![Change::Created {
                partitions: t.partitions,
            }]);
        }
        // Made by someone else since the list was read (a client's auto-create): converge it as it is now.
        None => c
            .topics()
            .await?
            .get(&t.name)
            .map_or(0, |i| i.partitions.len()),
    };
    let mut changes = Vec::new();
    let declared = usize::try_from(t.partitions).unwrap_or(0);
    if declared > has {
        c.add_partitions(&t.name, t.partitions).await?;
        changes.push(Change::Raised {
            from: has,
            to: t.partitions,
        });
    } else if declared < has {
        changes.push(Change::Kept {
            has,
            declared: t.partitions,
        });
    }
    changes.extend(configs(c, &t.name, &want, was, incremental).await?);
    Ok(changes)
}

/// Brings a topic's configs to what is declared (`want`), given what doze.hcl declared before (`was`).
async fn configs(
    c: &mut Client,
    topic: &str,
    want: &BTreeMap<String, String>,
    was: &Declared,
    incremental: bool,
) -> Result<Vec<Change>> {
    let on = Resource::topic(topic);
    let own = c.own_configs(on, None).await?;
    let set: Vec<(String, String)> = want
        .iter()
        .filter(|(k, v)| own.get(*k) != Some(*v))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let gone = was.no_longer(topic, &own, want);
    let hidden: Vec<(String, String)> = own
        .into_iter()
        .filter(|(k, v)| !want.contains_key(k) && deletes(k, v))
        .filter(|kv| !gone.contains(kv))
        .collect();
    // Only the keys declared, now or before: the topic's other configs are not sent, so none set meanwhile is undone.
    let changing: BTreeMap<String, Option<String>> = set
        .iter()
        .map(|(k, v)| (k.clone(), Some(v.clone())))
        .chain(gone.iter().map(|(k, _)| (k.clone(), None)))
        .collect();
    if !changing.is_empty() {
        c.change_configs(on, incremental, &changing).await?;
    }
    let said = [
        (set, Change::Configs as fn(_) -> _),
        (gone, Change::LetGo),
        (hidden, Change::Hidden),
    ];
    Ok(said
        .into_iter()
        .filter(|(configs, _)| !configs.is_empty())
        .map(|(configs, change)| change(configs))
        .collect())
}

/// Removes the broker-level overrides of the retention keys doze.hcl declares (`keys`), for every broker and for this
/// one; a line for the log for each removed.
pub(crate) async fn retention(
    c: &mut Client,
    keys: &[&str],
    incremental: bool,
) -> Result<Vec<String>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let node = c.node_id().await?.to_string();
    let mut said = Vec::new();
    for on in [Resource::cluster(), Resource::node(&node)] {
        let set = c.own_configs(on, Some(keys)).await?;
        if set.is_empty() {
            continue;
        }
        let removing = set.keys().map(|k| (k.clone(), None)).collect();
        c.change_configs(on, incremental, &removing).await?;
        for (k, v) in &set {
            said.push(format!(
                "{}: {k}={v}, set while the broker ran, removed: doze.hcl declares this retention, so its value holds",
                on.what()
            ));
        }
    }
    Ok(said)
}

/// Of the topics the broker has, those that `now` does not declare and whose settings are looked at: the ones doze.hcl
/// declared before, and all of them when there is no record of those (`first`).
fn undeclared<'a>(have: &[&'a str], now: &Declared, was: &Declared, first: bool) -> Vec<&'a str> {
    let named = |d: &Declared, name: &str| d.topics().any(|t| t == name);
    have.iter()
        .copied()
        .filter(|name| !named(now, name) && (first || named(was, name)))
        .collect()
}

/// The broker-level retention keys doze.hcl declares.
fn declared_keys(spec: &KafkaSpec) -> Result<Vec<&'static str>> {
    let (ms, bytes) = declared_retention(spec)?;
    Ok([
        (ms > 0, "log.retention.ms"),
        (bytes > 0, "log.retention.bytes"),
    ]
    .into_iter()
    .filter_map(|(declared, key)| declared.then_some(key))
    .collect())
}

impl Converge for Kafka {
    async fn converge(&self, cx: &Cx<KafkaSpec>, _tc: &Toolchain) -> Result<()> {
        let keys = declared_keys(&cx.spec)?;
        let data = Path::new(&cx.instance.data_dir);
        // Without a record, or with one that cannot be read, nobody knows which configs doze.hcl gave: none is taken off.
        let recorded = Declared::read(data).unwrap_or_else(|why| {
            cx.log(
                WARN,
                format!("the record of what doze.hcl declared cannot be read ({why}); no topic config is removed"),
            );
            None
        });
        let was = recorded.clone().unwrap_or_default();
        let now = Declared::of(&cx.spec.topic);
        // Before the record was kept, doze.hcl may have given any topic a setting that deletes. Said once, for all of them.
        let first = recorded.is_none();
        if !first && cx.spec.topic.is_empty() && keys.is_empty() && was == now {
            return Ok(());
        }
        let unwritten = |why| {
            Error::new(
                ErrorKind::Internal,
                format!("recording what doze.hcl declares: {why}"),
            )
        };
        let both = was.and(&now);
        // The first record is made at the end, so that a stop before it has the warnings said again.
        if !first {
            both.replace(recorded.as_ref(), data).map_err(unwritten)?;
        }
        let mut c = Client::connect(&cx.instance).await?;
        let incremental = c.offers_incremental().await?;
        for line in retention(&mut c, &keys, incremental).await? {
            cx.log(INFO, line);
        }
        let have = c.topics().await?;
        for t in &cx.spec.topic {
            let has = have.get(&t.name).map(|i| i.partitions.len());
            for change in topic(&mut c, t, has, &was, incremental).await? {
                cx.log(change.level(), change.say(&t.name));
            }
        }
        let have: Vec<&str> = have.keys().map(String::as_str).collect();
        for name in undeclared(&have, &now, &was, first) {
            for change in configs(&mut c, name, &BTreeMap::new(), &was, incremental).await? {
                cx.log(change.level(), change.say(name));
            }
        }
        now.replace((!first).then_some(&both), data)
            .map_err(unwritten)
    }
}

impl Objects for Kafka {
    fn objects(&self, cx: &Cx<KafkaSpec>) -> Result<Vec<Object>> {
        Ok(cx
            .spec
            .topic
            .iter()
            .map(|t| {
                let configs: BTreeMap<String, String> = t.configs();
                let configs: Vec<(&str, &str)> = configs
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                Object {
                    kind: "topic".into(),
                    name: t.name.clone(),
                    hash: help::object_hash(&(t.name.as_str(), t.partitions, configs)),
                }
            })
            .collect())
    }
}

impl Health for Kafka {
    async fn health(&self, cx: &Cx<KafkaSpec>) -> Result<()> {
        Client::connect(&cx.instance).await?.ping().await
    }
}

#[cfg(test)]
mod tests;
