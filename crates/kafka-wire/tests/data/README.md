# What real brokers answered

Recordings that the tests of `kafka-wire` compare with. They say what a version profile may offer, so change them only by
recording again.

| File | What it is |
|---|---|
| `api-versions.json` | the ApiVersions answer of a real broker of each major, 1 to 4. The one for 4 is Apache Kafka 4.4.0, one node in KRaft combined mode with its defaults, as `kafka-broker-api-versions.sh` lists it |
| `api-versions-4.4.0-unstable.json` | the same 4.4.0 broker with `unstable.api.versions.enable=true`, recorded by `tools/wire-tail-oracle/Probe.java` (`all-apis`). The one difference is InitProducerId 0–6 (KIP-939) |
| `apiversions-client-software.json`, `apiversions-unsupported-version.json` | Kafka 4.3.1 answering ApiVersions at versions it does and does not serve, and with client names it accepts and refuses |

`transaction.two.phase.commit.enable` changes nothing in either 4.4.0 answer.
