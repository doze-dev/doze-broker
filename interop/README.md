# Client interop

Real Kafka clients against the broker, each in the groups, transactions and logins a user of it would have. Run it when
a change touches what a client can see. It is not in CI.

| | Clients | Needs |
|---|---|---|
| `go/` | sarama, franz-go, kafka-go, and librdkafka through `kcat` | Go, kcat |
| `c/` | librdkafka's transactions, which kcat does not have | a C compiler, and the librdkafka kcat uses |
| `java/` | Apache's kafka-clients 4.4.0 and 2.8.2, Kafka Streams 4.4.0 | the JDK in `.prototools` (`cd interop && proto install`), bun |

## Run it

```sh
interop/run.sh                          # the Go clients, on a release build of the broker and a free port
interop/run.sh -only churn              # one scenario
interop/run.sh -java                    # the Java clients instead
interop/run.sh -java-also               # both
interop/run.sh -sasl                    # logins: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
interop/run.sh -tls                     # TLS, with a certificate made for the run (needs openssl)
interop/run.sh -kafka-version 2         # the broker as Kafka 2.8
interop/run.sh -versions                # every version, 1 to 4, then a summary
```

`-only`, `-sasl`, `-tls`, `-java` and `-kafka-version` combine. `INTEROP_PORT=39520` fixes the port, `FRANZ_LOG=1` and
`JAVA_LOG=debug` show a client's own log.

Against a broker you started yourself:

```sh
cd interop/go && go run . -broker 127.0.0.1:9092                        # add -kafka-major N if it runs with --kafka-version N
cd interop && java -cp "$(bun java/fetch.ts 4)" java/Interop.java -broker 127.0.0.1:9092
```

`fetch.ts` downloads the jars from Maven Central, checks each against a SHA-256 in the script, and keeps them in
`~/.cache/doze-interop/java`.

Every scenario prints one line: `ok`, `FAIL`, or `skip` with the API that this version of the broker does not offer. The
suite asks the broker what it offers, so no list here says which scenario belongs to which version.

## What the Go suite does

- **Groups.** Two members of one library, pairs of different libraries with each one leading, and all four together.
  They read 300 records and leave. A new consumer must then read exactly the 50 written after that.
- **churn.** All four in one group while records keep coming. One leaves, one is killed without a word, one joins. Every
  record must be read, and every partition committed to its end.
- **The new group protocol**, with franz-go and librdkafka: alone, and in one group with classic members, joining in
  either order.
- **Transactions.** Commit, abort, commit, from each library that has them. Readers of committed records must see
  exactly the committed ones. `fence-franz-go` has two producers with one id, and `eos-franz-go` consumes, transforms
  and produces with a transaction aborted on the way.
- **compaction**, read back by the clients.

Under `-sasl` each library writes and reads after a login with each mechanism, and must be refused with a wrong
password. Then a user made over the API does the same, and is refused once deleted. Under `-tls` the last check is a
client that does not trust the certificate.

## What the Java suite does

`Interop.java` (`-only NAME` picks one):

| Scenario | |
|---|---|
| `roundtrip-…` | records with headers and nulls, in every codec |
| `idempotent` | 2,000 records with five requests in flight: each once, in order for each key |
| `txn-…` | commit, abort, offsets in a transaction, the last stable offset, epochs, fencing, a timeout, topics by id |
| `group-classic`, `group-848`, `group-848-regex` | members join, commit, leave and take over; a regular expression that picks up a topic made later |
| `rebalance-commits-…` | commits sent while the group changes: none refused, no record read twice |
| `admin-…` | the Admin client: topics, configs, partitions, offsets, ACLs, SCRAM users, quotas, log directories, transactions, groups, with the refusals of each |
| `offsets-for-times-…` | looking an offset up by time, also inside a compressed batch |
| `produce-fetch-limits` | a record that is too large, and one larger than the fetch limit |
| `consumer-validates-position` | `seek` with a leader epoch |

`Share.java` covers share groups (accept, release, reject, a lock that runs out, the delivery limit) and `Streams.java`
runs a word count in Kafka Streams with `group.protocol=streams` (scaling, standby tasks, a restart, a source topic that
is missing at first). Both need Kafka 4 and run with `-java`. Two programs keep `Interop.java` compiling against the 2.8
client, which has none of this.

## Things the clients taught us

Read these before you suspect the broker.

- **Records have keys**, because franz-go puts a whole batch without keys in one partition, and the other members read
  nothing.
- **Which library joins first matters**, since the first member leads and works out the assignment. librdkafka cannot
  read kafka-go's subscription and gives it nothing. Kafka passes the same bytes along, so this is not ours to fix. The
  suite seats the first member before it starts the others.
- **sarama must be told the version.** It does not take it from the broker, and must not claim a newer one
  (`saramaVersion()` in `go/versions.go`).
- **`kcat -o beginning`** ignores what is committed. To carry on from the commit use `-X auto.offset.reset=earliest`.
  kcat reads no option after the first topic.
- **kafka-go** does not ask again for a topic that does not exist yet, so topics are made first. Its `ReadCommitted`
  hands out aborted records and transaction markers, so it is not among the transaction readers.
- **kafka-go and the new group protocol do not mix** in one group: its subscription leaves out a field that a
  coordinator has to read.
- **franz-go and the Java client** use the newer transaction protocol at Kafka 4. sarama and librdkafka stay on the
  classic one, so a run covers both.
- **A group config needs a moment in Kafka** after it is set. The scenarios wait until DescribeConfigs shows it, so that
  they pass against Kafka too.

## Very old clients

`tools/old-profiles-oracle/clients.sh <doze-broker> <port> <out dir>` runs librdkafka as if it were talking to Kafka 0.8,
0.9 and 0.10, and Kafka 1.1's own console tools from Docker, against `--kafka-version` 1, 2 and 3.
