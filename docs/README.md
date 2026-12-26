# doze-broker's documentation

Using it:

| Page | |
|---|---|
| [Running it](kafka/running.md) | the two builds, a first consumer, tests and CI, containers, upgrading, the flags people change |
| [The console](kafka/console.md) | the web console, and the Lab, where you make the broker slow or make it fail on purpose |
| [Schema registry](kafka/schema-registry.md) | Avro, Protobuf and JSON Schema for Confluent's serialisers |
| [Security](kafka/security.md) | logins, ACLs, TLS, and what is open by default |
| [Data and durability](kafka/data.md) | what is on disk, what a crash can lose, freeing the disk |
| [Compatibility](kafka/compatibility.md) | the APIs it serves, and where it differs from Apache Kafka |
| [Benchmarks](kafka/benchmarks.md) | speed and memory beside Apache Kafka |

Changing it:

| Page | |
|---|---|
| [Architecture](architecture.md) | the parts, and a record's way from a client to disk and back |
| [Decisions](decisions.md) | why some of it is built the way it is |
| [Development](development.md) | the crates, the tests, and how behaviour is held to real Kafka |
| [Releasing](releasing.md) | how a version is built, signed and published |

Using it inside a doze project is covered on doze's own site: [Kafka in a
project](https://doze-dev.com/docs/kafka/in-a-project/).
