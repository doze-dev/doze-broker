# Development

How the code is laid out, how to run it while you work, and how it is tested. For what a pull request goes through, see
[CONTRIBUTING.md](../CONTRIBUTING.md); for how the parts work together, [Architecture](architecture.md).

## Where things are

| Path | |
|---|---|
| `crates/kafka-wire` | the protocol: frames, API versions, record batches. No I/O |
| `crates/kafka-auth` | passwords, SCRAM, ACL decisions, tokens. No I/O |
| `crates/kafka-storage` | partition logs: segments, index, recovery, retention, compaction |
| `crates/kafka-meta` | the database, `meta.redb` |
| `crates/kafka-broker` | a handler for each API; groups, transactions, quotas |
| `crates/kafka-server` | connections, TLS, logins, the Lab's rules |
| `crates/kafka-console` | the console's API, and its built pages in `web-dist` |
| `crates/kafka-registry` | the schema registry |
| `crates/doze-broker` | the program: flags, the doze module, `doze-broker data` |
| `web/` | the console's pages, in React ([its own README](../web/README.md)) |
| `vendor/kafka-protocol` | the message encoder, with our patches |
| `xtask/` | the checks behind `cargo xtask` |
| `tools/`, `interop/`, `bench/` | comparisons with real Kafka, real clients, benchmarks |

Crates whose names start with `doze-` and are not in `crates/` come from [doze](https://github.com/doze-dev/doze) by git
tag. `doze-fs` is the one to know: all file access goes through it, so tests can swap the disk for a simulated one.

## Run what you build

```sh
cargo run -p doze-broker -- --data-dir /tmp/kafka-dev --log-level info,kafka_broker=debug
```

A broker from doze may already be using port 9092 on your machine. Add
`--listen 127.0.0.1:19092 --console-addr 127.0.0.1:19093 --schema-registry-addr 127.0.0.1:18081` to stay out of its way.
To work on the console's pages, leave the broker running and use the dev server in `web/`, which reloads as you type.

## The tests

`cargo test --workspace` runs everything that needs nothing but Rust. A test that wants another program, such as kcat,
skips itself when it is missing; `DOZE_REQUIRE_TOOLS=1` makes it fail instead. A few kinds of test are worth knowing by
name:

- **The simulated disk.** Random work against a disk that fails or loses power at any operation, then a check that
  whatever was flushed is still there. It runs a few cases by default. For more:

  ```sh
  SIM_SEEDS=200 cargo test -p kafka-storage -p kafka-meta --features kafka-storage/sim --release
  ```

  A failure prints its seed, and the seed repeats it exactly.
- **State machines.** Groups are tested without a network or a clock, by walking through their events, at random as well
  as by hand (`crates/kafka-broker/src/groups`).
- **Fuzzing.** Each parser that reads bytes from a stranger has a target. `just fuzz-list` names them and
  `just fuzz kafka-wire fuzz_frame 60` runs one for a minute. It needs nightly Rust and `cargo-fuzz`. A parser is marked
  `// fuzz:parser <target>` in the code, and `cargo xtask fuzz-check` fails if the target does not exist.
- **The console in a browser.** `web/e2e` drives the real program in Firefox, WebKit and Chromium. Run it before you
  send a change to the console: CI does not.

## Held to real Kafka

When Kafka's documentation and Kafka's behaviour differ, clients depend on the behaviour. So we ask Kafka, and compare.

| | |
|---|---|
| [`interop/`](../interop/README.md) | real clients in Go, C and Java, against each `--kafka-version` |
| [`tools/kafka-replay`](../tools/kafka-replay/README.md) | conversations recorded from Kafka 4.3.1, played to doze-broker, answers compared |
| [`tools/kafka-oracle`](../tools/kafka-oracle/README.md) | the same requests to both brokers, side by side |
| `tools/kip890-oracle`, `tools/wire-tail-oracle`, `tools/old-profiles-oracle` | the same idea for transactions, for rarely used API versions, and for Kafka 1.1 to 3.9. Each file says at its top how to run it |
| [`tools/registry-diff`](../tools/registry-diff/README.md) | the schema registry against Confluent's |
| `crates/kafka-wire/tests/data/api-versions.json` | which API versions real brokers offer. An ordinary test compares ours with it |

Apart from the last, these need Kafka, Docker, Go or Java, so a person runs them when a change touches what they cover.

A comment may say that an answer was "recorded". It means one of these files holds what Kafka said.

## Weight

`cargo xtask weight doze-broker` builds the program and compares its size, its number of packages and its idle memory
with `xtask/weight-limits.txt`. The limits are for Linux on x86_64, where CI measures. A Mac's program is smaller, so
passing here does not mean passing there. If a change needs a higher limit, raise it in the same commit and write the
reason beside the line.
