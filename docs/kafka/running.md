# Running it

```sh
doze-broker
```

The broker listens on `127.0.0.1:9092` and keeps everything in `./data`. Give any Kafka client that address. Write
`127.0.0.1` and not `localhost`: up to 0.2.10 the broker listens on IPv4 only, and some clients, kcat among them, may
try IPv6 and give up.

A topic is made, with one partition, the first time a client asks for it. If you would rather have a missing topic be an
error, as it is on most shared clusters, start with `--auto-create-topics=false`.

Ctrl-C or SIGTERM stops the broker.

## A consumer

This Java program, with `org.apache.kafka:kafka-clients` on its class path, joins the group `warehouse` and prints what
is in `orders`:

```java
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Warehouse {
    public static void main(String[] args) {
        var config = Map.<String, Object>of(
            "bootstrap.servers", "127.0.0.1:9092",
            "group.id", "warehouse",
            "auto.offset.reset", "earliest");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("orders"));
            while (true) {
                for (var order : consumer.poll(Duration.ofSeconds(1))) {
                    System.out.println(order.key() + " " + order.value());
                }
            }
        }
    }
}
```

Start it twice and the two share the topic's partitions, as in production. A topic made on first use has only one, so
give it more (`--default-partitions 3`) to see both at work. `kcat -b 127.0.0.1:9092 -G warehouse orders` joins the same
group from a terminal.

## In tests and CI

Give each run a broker of its own: port 0 takes a free port, and an empty folder means no topics from last time.

```sh
dir=$(mktemp -d)
doze-broker --listen 127.0.0.1:0 --data-dir "$dir/data" 2> "$dir/log" &
broker=$!
until grep -q 'run: listening addr=' "$dir/log"; do kill -0 $broker || exit 1; sleep 0.1; done
export BOOTSTRAP_SERVERS=$(sed -n 's/.*run: listening addr=//p' "$dir/log")

# run your tests here

kill $broker; wait $broker
rm -r "$dir"
```

On a Linux runner, fetch the `linux_amd64` archive first, as in the [README](../../README.md#install). With the full
build, add `--console=false --schema-registry=false`, or the console takes port 9093.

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

You get the full build through [doze](https://github.com/doze-dev/doze), or by compiling it with Rust and a C compiler:
`cargo build --release -p doze-broker` in a clone leaves it in `target/release`. Add `--no-default-features` for the same
broker as the download. A program you compile yourself reports its version as `0.0.0`.

## The download on each system

**macOS.** The program is not notarised. If you fetched the archive with a browser, macOS refuses to open it until you
clear the quarantine flag: `xattr -d com.apple.quarantine ./doze-broker`. An archive fetched with `curl` has no such
flag.

**Windows.** Unzip and run `.\doze-broker.exe`. It is not code-signed, so SmartScreen may stop it the first time: choose
**More info**, then **Run anyway**.

The read-me in the archive says how to check it against the checksums.

## From a container or another machine

A Kafka client uses the bootstrap address once. The broker then tells it which address to use from there on, and that is
where most connection problems come from: the first connection works and the next one goes to a `127.0.0.1` that means
something else inside the container.

So tell the broker what its clients should call it. For clients in Docker on the same Mac or Windows machine:

```sh
doze-broker --listen 0.0.0.0:9092 --advertised-host host.docker.internal
```

`kcat -L` shows what clients are told:

```console
$ kcat -b 127.0.0.1:9092 -L
Metadata for all topics (from broker -1: 127.0.0.1:9092/bootstrap):
 1 brokers:
  broker 1 at host.docker.internal:9092 (controller)
 0 topics:
```

On Linux the name does not exist in a container until you ask for it:
`docker run --add-host=host.docker.internal:host-gateway …`.

Every client gets the same address, programs on the machine itself included. If `ping host.docker.internal` finds
nothing there, add the line `127.0.0.1 host.docker.internal` to the machine's `/etc/hosts`.

`0.0.0.0` also lets other machines on your network connect. Read [Security](security.md) first.

## As an older Kafka

`--kafka-version 3`, `2` or `1` makes the broker answer as Kafka 3.9, 2.8 or 1.1, which helps when production is not on
Kafka 4 or when a client is old. [Compatibility](compatibility.md#which-kafka-it-stands-for) says what each one changes.

## Upgrading

Stop the broker, replace the program, start it on the same folder. Topics, records and committed offsets are still
there. If you may want to go back, copy the data folder first, while the broker is stopped: a newer version may write
something an older one cannot read.

Up to 0.2.10 the program is called `doze-kafka`, so change the name in your scripts. The variables that began with
`DOZE_KAFKA_` begin with `DOZE_BROKER_`; the old ones are still read, with a warning.

## Flags people change

`doze-broker --help` explains every flag, and the [settings page](https://doze-dev.com/docs/kafka/settings/) lists them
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
$ doze-broker
Error: another doze-broker is using the data directory ./data
```

If port 9093 or 8081 is taken and you did not ask for it by name, the broker starts without the console or the registry
and says so in the log.
