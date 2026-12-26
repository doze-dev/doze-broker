# Kafka beside doze-broker

For the APIs with no recording in [`tools/kafka-replay`](../kafka-replay/README.md), run a real Kafka next to the broker
and send both the same requests. You need `kafka_2.13-4.4.0.tgz` from
[kafka.apache.org](https://kafka.apache.org/downloads) and a JDK.

```sh
tools/kafka-oracle/start.sh <kafka_2.13-4.4.0> <folder>      # Kafka on 127.0.0.1:39400; prints its pid
doze-broker --listen 127.0.0.1:39410 --data-dir <a new folder>
cargo run -p kafka-wire --example oracle_diff -- 127.0.0.1:39400 127.0.0.1:39410
```

`start.sh` empties the folder you give it before it starts. Stop Kafka with `kill <pid>`.

`oracle_diff` covers OffsetForLeaderEpoch, DescribeLogDirs, the client quota APIs and the limit on controller requests.
It allows for what must differ (paths, sizes, the order of maps) and exits 1 on anything else.

The other programs here:

- `QuotaMath.java` runs Kafka's own rate and throttle arithmetic. Its output is what
  `crates/kafka-broker/src/quotas/meter/tests.rs` expects. It needs no broker:
  `java -cp '<kafka_2.13-4.4.0>/libs/*' tools/kafka-oracle/QuotaMath.java`.
- `AclProbe.java <host:port>` creates more ACLs than Kafka allows (10,000). Start Kafka with
  `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer` and `super.users=User:ANONYMOUS`
  added. `acl-probe-4.4.0.txt` has Kafka's answers.
- `streams/` compares streams groups (KIP-1071). Run `interop/java/Streams.java` against each broker with
  `JAVA_LOG=debug` and keep the output, then
  `bun tools/kafka-oracle/streams/compare-heartbeats.ts <kafka log> <doze log> v`.
  `streams/tool.sh <kafka folder> <host:port> <out>` runs `kafka-streams-groups.sh` while a word count runs and after it
  stops. The two outputs should differ only in ids and the order of rows.
