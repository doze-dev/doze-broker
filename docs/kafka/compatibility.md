# Compatibility

Your client should not notice that it is not talking to Apache Kafka: doze-broker offers the same APIs at the same
versions, with the same error codes. It shares no code with Kafka. This page lists what it serves, and every difference
we know of.

## Which Kafka it stands for

`--kafka-version` picks the Kafka release the broker behaves as:

| `--kafka-version` | Stands for | Recorded against |
|---|---|---|
| `4` (default) | Kafka 4.4 | Apache Kafka 4.4.0 (KRaft, combined mode) |
| `3` | Kafka 3.9 | apache/kafka 3.9.1 |
| `2` | Kafka 2.8 | Confluent Platform 6.2.15 (Kafka 2.8) |
| `1` | Kafka 1.1 | Confluent Platform 4.1.4 (Kafka 1.1.1) |

At each version the broker offers what a real broker of that release offered when we recorded it, and a test compares
the two lists. The SASL APIs appear only when logins are on. What else changes with the version:

- **The new consumer group protocol (KIP-848)** works at `4` only. At `3` its heartbeat is listed and answered
  UNSUPPORTED_VERSION, as Kafka 3.9 does unless told otherwise.
- **Transactions** use the newer protocol (KIP-890) at `4` and the classic one below it.
- **Share groups (KIP-932)** and **streams groups (KIP-1071)** exist at `4` only.
- **Feature levels (KIP-584)** are listed at `3` and `4`.
- **Old message formats.** Clients from before Kafka 0.11 write formats v0 and v1. At `1`, `2` and `3` the broker
  converts them, both ways. At `4` it lists Produce 0–2 and closes the connection of a client that uses them, as Kafka 4
  does.

## What it serves

At `--kafka-version 4`:

| Area | APIs (versions) |
|---|---|
| Produce and fetch | Produce 0–13 (read from 3), Fetch 4–18, ListOffsets 1–11, Metadata 0–13, OffsetForLeaderEpoch 2–4 |
| Classic groups | FindCoordinator 0–6, JoinGroup 0–9, SyncGroup 0–5, Heartbeat 0–4, LeaveGroup 0–5, OffsetCommit 2–10, OffsetFetch 1–10, OffsetDelete 0, DescribeGroups 0–6, ListGroups 0–5, DeleteGroups 0–3 |
| New-protocol groups | ConsumerGroupHeartbeat 0–1, ConsumerGroupDescribe 0–1 |
| Share groups | ShareGroupHeartbeat 1, ShareGroupDescribe 1, ShareFetch 1–2, ShareAcknowledge 1–2, DescribeShareGroupOffsets 0–1, AlterShareGroupOffsets 0, DeleteShareGroupOffsets 0 |
| Streams groups | StreamsGroupHeartbeat 0–1, StreamsGroupDescribe 0–1, StreamsGroupTopologyDescriptionUpdate 0 |
| Transactions | InitProducerId 0–5, AddPartitionsToTxn 0–5, AddOffsetsToTxn 0–4, EndTxn 0–5, TxnOffsetCommit 0–6, DescribeProducers 0, DescribeTransactions 0, ListTransactions 0–2 |
| Topics | CreateTopics 2–7, DeleteTopics 1–6, CreatePartitions 0–3, DeleteRecords 0–2, DescribeTopicPartitions 0 |
| Configs | DescribeConfigs 1–4, AlterConfigs 0–2, IncrementalAlterConfigs 0–1, ListConfigResources 0–1 |
| Cluster | ApiVersions 0–5, DescribeCluster 0–2, DescribeLogDirs 1–5, AlterReplicaLogDirs 1–2, ElectLeaders 0–2, AlterPartitionReassignments 0–1, ListPartitionReassignments 0, UpdateFeatures 0–2 |
| Security | SaslHandshake 0–1 and SaslAuthenticate 0–2 (with SASL on), DescribeAcls / CreateAcls / DeleteAcls 1–3, DescribeUserScramCredentials 0, AlterUserScramCredentials 0, CreateDelegationToken 1–3, RenewDelegationToken 1–2, ExpireDelegationToken 1–2, DescribeDelegationToken 1–3 |
| Quotas | DescribeClientQuotas 0–1, AlterClientQuotas 0–1 |
| Client telemetry (KIP-714) | GetTelemetrySubscriptions 0, PushTelemetry 0 (unless `--client-telemetry=false`) |

Two-phase commit (KIP-939) is there to try: `--unstable-api-versions` offers InitProducerId v6, and
`--transaction-two-phase-commit` lets producers use it.

## Where it differs from Apache Kafka

- **One node.** A topic you ask for with three replicas is made with one. A single Kafka broker would refuse it, and
  Kafka Connect asks for three. ElectLeaders answers ELECTION_NOT_NEEDED, and partition reassignments finish at once.
- **No APIs between brokers.** WriteTxnMarkers, DescribeQuorum, the Raft voter calls, the share-group state calls and
  the like are not offered. Clients do not send them.
- **No internal topics.** Committed offsets, transactions and schemas are in the broker's own database, not in
  `__consumer_offsets`, `__transaction_state` or `_schemas`. A tool that reads those topics finds nothing.
- **Open by default.** What no ACL covers is allowed. Kafka denies it, and so does `--acl-default deny`.
- **A new consumer group starts sooner.** Its first rebalance waits 200 ms for more members, where Kafka waits 3 s
  (`--group-initial-rebalance-delay`).
- **Group members do not survive a restart.** The group and its offsets do. A consumer that was running gets
  UNKNOWN_MEMBER_ID and joins again, so you see one rebalance.
- **Feature levels are fixed** by `--kafka-version`. UpdateFeatures checks a request as Kafka does and refuses any
  change with INVALID_UPDATE_VERSION.
- **An idempotent producer is remembered for at least the last 16 MiB of a partition.** That matters after a restart, or
  after a partition was closed for being idle, because the broker then learns its producers again from the end of the
  log. A retry of a batch further back would be written twice, or answered OUT_OF_ORDER_SEQUENCE_NUMBER in a
  transaction. A producer gives up on a batch after two minutes by default, so it takes more than 16 MiB written to one
  partition in that time. Kafka keeps snapshots and has no such limit.
- **`segment.ms` runs on the broker's clock**, from when a segment got its first batch, where Kafka uses the batch's
  timestamp. When a partition is opened again the count starts from its last write. A topic written to now and then may
  therefore start new segments only when `segment.bytes` is reached, and retention and compaction wait for that.

## Topic configs

The broker accepts every topic config Kafka has, and refuses a bad value in Kafka's words. These do something:

| Config | Takes effect |
|---|---|
| `cleanup.policy`, `compression.type`, `max.message.bytes`, `message.timestamp.type`, `message.timestamp.after.max.ms`, `message.timestamp.before.max.ms` | on the next request |
| `segment.bytes`, `segment.ms`, `index.interval.bytes` | on the next append |
| `min.cleanable.dirty.ratio`, `min.compaction.lag.ms`, `max.compaction.lag.ms`, `delete.retention.ms` | at the cleaner's next look |
| `retention.ms`, `retention.bytes` | at the next retention pass |

These are stored and shown, and change nothing:

- **About replicas, with one broker:** `min.insync.replicas`, `unclean.leader.election.enable`, and the replication
  throttles.
- **About tiered storage, which it does not have:** `local.retention.ms`, `local.retention.bytes`,
  `remote.storage.enable`, `remote.log.copy.disable`, `remote.log.delete.on.disable`.
- **Tuning this broker does not have:** `compression.gzip.level`, `compression.lz4.level`, `compression.zstd.level`,
  `segment.jitter.ms`, `segment.index.bytes`, `file.delete.delay.ms`, `preallocate`, `flush.messages`, `flush.ms`.
  Flushing is set for the whole broker (`--fsync-interval`, `--fsync-on-ack`).

The console's Config tab says the same for each key.

## Not supported

- More than one broker, replication and rack-aware placement. Rack ids are kept and shown.
- Client certificates (mutual TLS). The broker never asks for one.
- Logging in again on an open connection (KIP-368). A changed password counts for new connections.
- The BROKER_LOGGER and CLIENT_METRICS config resources.

## Clients it is tested with

These run at every `--kafka-version` they can speak. The current ones also run with a login, and over TLS at `4`:

- **Java:** kafka-clients 4.4.0, kafka-clients 2.8.2 (at `1` and `2`), and Kafka Streams 4.4.0 (at `4`).
- **Go:** franz-go (with kadm), sarama, kafka-go.
- **C:** librdkafka, through kcat and a transactional producer.
- **Old clients:** librdkafka in its 0.8, 0.9 and 0.10 compatibility modes, and Kafka 1.1's console tools (at `1`, `2`
  and `3`).

The broker is also compared with Kafka directly. We record the answers of real brokers (Kafka 4.4.0, 4.3.1, 3.9, 2.8 and
1.1) and check that doze-broker gives the same ones.
