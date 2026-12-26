# Replaying Kafka's answers

Each scenario here is a script of raw Kafka requests. Its recording in `recordings/` is what Apache Kafka answered. The
replay sends the same requests to a `doze-broker` you built and compares every answer, step by step.

It takes under five minutes and is run by hand, not in CI. You need Go.

```sh
cargo build --release -p doze-broker
cd tools/kafka-replay
CONFORMANCE_BIN=$PWD/../../target/release/doze-broker GOWORK=off \
  go test . -run 'TestReplay$' -count=1 -v -timeout 30m
```

To run less:

- `CONFORMANCE_ONLY=<prefix>,<prefix>` picks the scenarios whose names start so.
- `-args -only <name>` picks one.
- `KAFKA_REPLAY_PORTS=39900-39999` keeps to those ports.

`grep -E '^ --- (PASS|FAIL|SKIP)'` over the output gives a list. A scenario that fails leaves the broker's output in
`broker.log`, in its own folder.

## How answers are compared

Ids, timestamps and whatever else a broker makes up are replaced by placeholders, on both sides (`normalize.go`). Any
other difference fails, unless the scenario lists it under `Known` with the reason.

Of the 87 recordings, 64 are replayed. The others are evidence only (`NoReplay`), or were recorded on a disk that was
full (`DiskMiB`); the crate tests cover that case on the simulated disk.

## Recording

This needs Docker. It asks a real Kafka and rewrites the files:

```sh
GOWORK=off go test . -run 'TestRecord$' -count=1 -v -args -record -only <name>
```

Leave out `-only` to record every scenario that is not marked `Frozen`. The image is `apache/kafka:4.3.1` unless the
scenario names another: some old formats come from 3.9.1, and `apiversions-*` from 4.4.0. Two recordings, `api-versions`
and `client-telemetry`, came from another program and cannot be made again this way.

To add a scenario, write a `Scenario` in the `scenarios*.go` file for its area, record it, then replay it.
`TestRecordingsAreCurrent` fails if a scenario has no recording.

## The files

| | |
|---|---|
| `scenarios*.go` | the scripts |
| `harness.go` | what a script can call, and the comparison |
| `wire.go`, `normalize.go`, `produce_batches.go` | the raw connection, the placeholders, record batches |
| `process_target.go`, `targets.go` | starting and stopping the program |
| `recorder.go` | Kafka in Docker |
| `config/` | the settings a scenario may change |

The program reads two variables only for these tests: `DOZE_BROKER_TEST_ASSIGNMENT_INTERVAL`, and
`DOZE_BROKER_TEST_CONTROL`, a socket that applies the offset retention now instead of later.
