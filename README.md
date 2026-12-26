# doze-broker

[![ci](https://github.com/doze-dev/doze-broker/actions/workflows/ci.yml/badge.svg?event=merge_group)](https://github.com/doze-dev/doze-broker/actions/workflows/ci.yml)

A Kafka-compatible broker for your laptop. It is one program with no JVM and nothing to configure: start it, point any
Kafka client at `127.0.0.1:9092`, and your topics, consumer groups and transactions work as they do in production. It
starts in under a tenth of a second and keeps its data on disk. The download is 2.6 MB, and takes [4.3 MB of
memory](docs/kafka/benchmarks.md) while idle.

It is for development and tests. There is one node and no replication, so do not run production on it.

![A topic in the web console: its records, partitions, size on disk and consumers](docs/kafka/console.webp)

*The web console, which is in the full build.*

## Install

Download the archive for your system from the [releases page](https://github.com/doze-dev/doze-broker/releases). On a
Mac with Apple silicon:

```sh
curl -LO https://github.com/doze-dev/doze-broker/releases/download/module/kafka/v0.2.11/doze-broker_0.2.11_darwin_arm64.tar.gz
tar -xzf doze-broker_0.2.11_darwin_arm64.tar.gz
cd doze-broker_0.2.11_darwin_arm64
./doze-broker
```

```
2026-12-26T06:59:22.123923Z  INFO doze_broker::run: listening addr=127.0.0.1:9092
```

There are archives for Linux (`linux_amd64`, `linux_arm64`) and Windows (`windows_amd64.zip`) too. The other pages say
`doze-broker` without a path: move the program to a folder on your `PATH`, or keep writing `./doze-broker`.

The download is the broker alone. The web console, the schema registry and TLS are in the full build, which you get in
one of two ways:

- [doze](https://github.com/doze-dev/doze) runs it for you when your project's `doze.hcl` has a `kafka` module. See
  [Kafka in a project](https://doze-dev.com/docs/kafka/in-a-project/).
- `cargo build --release -p doze-broker` in a clone of this repository.

## Write and read something

With [kcat](https://github.com/edenhill/kcat), in another terminal:

```console
$ printf 'ord-1|{"customer":"asha","total":8.95}\nord-2|{"customer":"mateo","total":12.60}\n' |
    kcat -b 127.0.0.1:9092 -t orders -P -K '|'

$ kcat -b 127.0.0.1:9092 -t orders -C -e -q -f 'offset %o  %k  %s\n'
offset 0  ord-1  {"customer":"asha","total":8.95}
offset 1  ord-2  {"customer":"mateo","total":12.60}
```

The topic was made when kcat first wrote to it. The records are in `./data`, and they are still there after you stop the
broker with Ctrl-C and start it again.

## Read on

- [Running it](docs/kafka/running.md): your app, tests and CI, containers, the flags people change
- [What it supports](docs/kafka/compatibility.md), and where it differs from Apache Kafka
- [How it works](docs/architecture.md)
- [Every page](docs/README.md)

To change the code, start with [CONTRIBUTING.md](CONTRIBUTING.md).

## Licence and trademarks

Apache License 2.0: see `LICENSE` and `NOTICE`.

Apache Kafka, Kafka and the Kafka logo are trademarks of the Apache Software Foundation. doze-broker is not affiliated
with, endorsed by or sponsored by the Apache Software Foundation; "Kafka-compatible" means it speaks the Kafka protocol.
