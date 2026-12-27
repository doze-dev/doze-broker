# The benchmark

`run.sh` measures doze-broker and Apache Kafka on one machine, with the same client and the same loads.
[docs/kafka/benchmarks.md](../../docs/kafka/benchmarks.md) has the results, and `results-0.2.5.tsv` the raw run behind
them.

You need a Mac (the script measures with its `ps`, `top`, `sysctl` and `du`), Go, a JDK, and Kafka from
[kafka.apache.org](https://kafka.apache.org/downloads).

```sh
(cd kbench && go build -o kbench .)
export KAFKA=/path/to/kafka_2.13-4.4.0 KAFKA_TGZ=/path/to/kafka_2.13-4.4.0.tgz JAVA_HOME=/path/to/jdk
./run.sh /path/to/doze-broker            # just under an hour; writes kafka-bench-work/results.tsv
```

Leave the machine alone while it runs. The script waits until the load is under 6 before each round, and a busy machine
makes it wait for a long time.

| Variable | Default | |
|---|---|---|
| `ROUNDS` | `3` | the brokers take turns; the result is the median |
| `LOAD_UNDER` | `6` | the 1-minute load that counts as quiet |
| `WORK` | `./kafka-bench-work` | data and logs |
| `OUT` | `$WORK/results.tsv` | |

Each line of the result is `kind`, `round`, `metric`, `value`. `kind` is `doze`, `apache`, or `setup` for the machine,
the versions and the download sizes.

## Is it fair?

- doze-broker is the download, as it ships. Kafka runs its quickstart configuration (KRaft, one node) with only the
  ports and the data folder changed. We used Temurin 21.
- The client is `kbench/`, a small Go program on [franz-go](https://github.com/twmb/franz-go). A Java client would add
  its own start to every timing.
- Both answer `acks=all` when the write is in the page cache.
- One setting favours us: Kafka's quickstart waits 3 s before a new group's first rebalance, doze-broker 0.2 s.

## kbench by hand

`kbench -brokers HOST:PORT -mode MODE` runs one load and prints one result; `kbench -h` lists the flags. `run.sh` uses
`create`, `produce`, `consume`, `steady`, `latency`, `e2e`, `group` and `topics`. Of the others, `market` is handy when
you work on the console: it runs the traffic of a small shop. `commits` commits offsets from `-parts` groups at once, which
shows what a flush of `meta.redb` costs.
