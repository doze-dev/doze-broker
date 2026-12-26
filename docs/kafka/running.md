# Running it

```sh
./doze-kafka
```

The broker listens on `127.0.0.1:9092` and keeps everything in `./data`. Give any Kafka client that address:

```properties
bootstrap.servers=127.0.0.1:9092
```

A topic is made, with one partition, the first time a client asks for it. If you would rather have a missing topic be an
error, as it is on most shared clusters, start with `--auto-create-topics=false`.

Ctrl-C or SIGTERM stops the broker. `kill -9` is safe too: nothing it had acknowledged is lost ([Data and
durability](data.md)).

## Two builds

| | Download | Full build |
|---|---|---|
| Topics, groups, transactions, compaction, SASL, ACLs | yes | yes |
| [Web console and Lab](console.md) | no | `127.0.0.1:9093` |
| [Schema registry](schema-registry.md) | no | `127.0.0.1:8081` |
| [TLS](security.md#tls) | no | yes |
| Size of the program, on a Mac | 5 MB | 10 MB |

The download accepts the console and registry flags, warns, and carries on without them, so one command line works with
both builds. It refuses the TLS flags: a broker you asked to encrypt should not start in the clear.

You get the full build through [doze](https://github.com/doze-dev/doze), or by compiling it. For that you need Rust
(`rustup` picks the version in `rust-toolchain.toml`) and a C compiler:

```sh
git clone https://github.com/doze-dev/doze-broker && cd doze-broker
cargo build --release -p doze-kafka
./target/release/doze-kafka
```

Add `--no-default-features` for the same broker as the download. A program you compile yourself reports its version as
`0.0.0`.

## The download on each system

**macOS.** The program is not notarised. If you fetched the archive with a browser, macOS refuses to open it until you
clear the quarantine flag: `xattr -d com.apple.quarantine ./doze-kafka`. An archive fetched with `curl` has no such
flag.

**Windows.** Unzip and run `.\doze-kafka.exe`. It is not code-signed, so SmartScreen may stop it the first time: choose
**More info**, then **Run anyway**.

**Checking the archive.** `checksums.txt` sits beside the archives on the release page. With both in one folder:

```console
$ shasum -a 256 -c checksums.txt --ignore-missing
doze-broker_0.2.10_darwin_arm64.tar.gz: OK
```

In PowerShell, compare `Get-FileHash <archive>` with its line in the file.

## From a container or another machine

A Kafka client uses the bootstrap address once. The broker then tells it which address to use from there on, and that is
where most connection problems come from: the first connection works and the next one goes to a `127.0.0.1` that means
something else inside the container.

So tell the broker what its clients should call it. For clients in Docker on the same Mac or Windows machine:

```sh
doze-kafka --listen 0.0.0.0:9092 --advertised-host host.docker.internal
```

`kcat -L` shows what clients are told:

```console
$ kcat -b 127.0.0.1:9092 -L
Metadata for all topics (from broker -1: 127.0.0.1:9092/bootstrap):
 1 brokers:
  broker 1 at host.docker.internal:9092 (controller)
 0 topics:
```

Every client gets the same address, so with this setting a program on the machine itself must be able to resolve
`host.docker.internal` too.

`0.0.0.0` also lets other machines on your network connect. Read [Security](security.md) first.

## As an older Kafka

`--kafka-version` makes the broker answer as an earlier release does, which helps when production is not on Kafka 4 or
when a client is old:

| `--kafka-version` | Answers as |
|---|---|
| `4` (default) | Kafka 4.4 |
| `3` | Kafka 3.9 |
| `2` | Kafka 2.8 |
| `1` | Kafka 1.1 |

[Compatibility](compatibility.md#which-kafka-it-stands-for) says what each one changes. Clients from before Kafka 0.11
write an older message format, and need `3` or lower.

## Flags people change

`doze-kafka --help` explains every flag, and the [settings page](https://doze-dev.com/docs/kafka/settings/) lists them
as a table. These come up most:

| Flag | Default | |
|---|---|---|
| `--listen HOST:PORT` | `127.0.0.1:9092` | port `0` takes a free one, which is handy in tests: the log says which |
| `--data-dir DIR` | `./data` | one broker per folder |
| `--default-partitions N` | `1` | for topics made on first use |
| `--retention-ms N`, `--retention-bytes N` | `0`, keep everything | the default for topics that set none of their own; bytes are per partition |
| `--message-max-bytes N` | `1048588` | the largest batch a topic takes, unless the topic says otherwise |
| `--group-initial-rebalance-delay D` | `200ms` | how long a new group waits for more members. Kafka waits 3 s |
| `--fsync-on-ack` | off | flush to disk before answering `acks=all` |
| `--console-addr`, `--schema-registry-addr` | ports `9093`, `8081` | they do not follow `--listen`, so a second broker needs its own |
| `--log-level LEVEL` | `info` | also per part, as in `warn,kafka_broker=debug` |

Durations take a unit: `500ms`, `15s`, `5m`, `168h`. The log goes to standard error.

A flag the broker cannot act on stops it before it opens anything, with exit code 2. Any other failed start exits with
1, such as a data folder that is already in use:

```console
$ doze-kafka
Error: another doze-kafka is using the data directory ./data
```

If port 9093 or 8081 is taken and you did not ask for it by name, the broker starts without the console or the registry
and says so in the log.
