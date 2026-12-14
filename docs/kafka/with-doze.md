# Using it with doze

[doze](https://github.com/doze-dev/doze) runs doze-broker as its `kafka` module: the full build, with the console and
the schema registry, started when your project needs it and stopped when it idles.

## The block

```hcl
module kafka "kafka" {
  version            = 4        # the Kafka major to stand for: 1, 2, 3 or 4 (the default)
  port               = 9092     # the default
  auto_create_topics = false    # default true
  default_partitions = 1        # for auto-created topics, 1 to 1000
  retention          = "7d"     # how long records are kept ("168h", "90m", "7d"); unset keeps them for ever
  retention_bytes    = 0        # per partition; 0 is unbounded

  topic "orders" {
    partitions = 3
  }

  topic "payments" {
    config = { "cleanup.policy" = "compact" }
  }
}
```

Topic names are 1 to 249 characters of letters, digits, `.`, `_` and `-`; partitions are 1 to 1000. A topic config doze
does not know is refused before anything starts, with a suggestion when it looks like a misspelling.

## Your apps

The block's address, `module.kafka.address`, is the broker's `host:port`. Give it to your apps, by convention as
`KAFKA_BROKERS`:

```hcl
app "orders" {
  env = { KAFKA_BROKERS = module.kafka.address }
}
```

A container in the stack reaches the broker at the same address. A Kafka client dials the bootstrap address once and
then the address the broker advertises, so the advertised address must work from where the client runs. With `.doze`
names on it does. With names off it is this machine's loopback, which a container cannot reach: doze warns when one of
the stack's containers reads the address, and does not rewrite it.

`doze init` recognises a project that already talks to Kafka from `KAFKA_BROKERS`, `KAFKA_BOOTSTRAP_SERVERS` or
`KAFKA_URL`, and from the Kafka client packages it uses.

## What doze does with the block

- **On every start** it converges the broker to the block: a missing topic is created; a topic with fewer partitions than
  declared gets more; a config that differs is set. Nothing is ever removed: a topic taken out of the block keeps its
  data, a topic with more partitions than declared keeps them (Kafka cannot remove partitions), and configs the block
  does not name are left as they are. `doze plan` lists the declared topics.
- **Retention is the block's when it declares it.** A `retention` or `retention_bytes` in the block is what the broker
  starts with, and converge removes a broker-wide `log.retention.ms` or `log.retention.bytes` set while it ran (from the
  console or a client), which would otherwise outrank it; the log says which it removed. Leave them out of the block and
  the broker's retention is yours to change while it runs, and stays changed.
- **Addresses:** the broker on its main listener (TCP), the console beside it, and the schema registry.
- **Data** lives in the instance's data directory, so it survives stops and restarts.
- **Health:** when a partition goes offline (a flush or a write to its directory failed, so it takes no more writes),
  the broker tells doze at once, and doze shows "1 partition is offline" (or how many) on the instance, naming the
  partitions and the cause, with Restart as the fix. It clears when the partition's topic is deleted or the partition is
  closed and opened again, and when the broker restarts. It never restarts the broker by itself, and it is the only
  condition the broker reports: a disk running out of room is shown on the web console's Home, not here. A doze older
  than this module hands it no channel, and nothing is said.

## In the doze app

- **Resources:** each topic with its partitions and high-water mark, each group with its lag, members and state.
- **Console tab:** the topics and consumer groups side by side, a live tail of new messages, and two forms: produce a
  message (value, key, headers, partition) and create a topic.
- **Browse tab:** a tree of topics, partitions and messages, newest first, 50 at a time, and each group's offsets and
  lag.
- **The web console:** the app opens the [web console](console.md), which has everything else.

## Coming from the Go edition

The first start on data the Go module left behind converts its metadata (`meta.db`, kept as `meta.db.go`) and keeps the
topics and their records. ACLs, transactional-id state and schema registry subjects are not carried over.
