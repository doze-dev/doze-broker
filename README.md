# doze-broker

[![ci](https://github.com/doze-dev/doze-broker/actions/workflows/ci.yml/badge.svg?event=merge_group)](https://github.com/doze-dev/doze-broker/actions/workflows/ci.yml)

A Kafka-compatible broker for local development: one binary, one node, data on disk. Real Kafka clients talk to it as
they would to Kafka; it starts in tens of milliseconds and idles at a few megabytes.

It ships three ways:

- **The doze `kafka` module.** [doze](https://github.com/doze-dev/doze) runs it for a stack: `module kafka "events" {}`
  in `doze.hcl`. The full build: web console, Lab, schema registry, TLS.
- **The standalone download**, `doze-broker`, for a broker without doze: an archive per system on each
  `module/kafka/v<version>` release here (the executable inside is `doze-kafka`).
- **From source**: `cargo build --release -p doze-kafka`.

Start with [docs/kafka](docs/kafka/README.md): install, run, connect clients, the console, security, compatibility and
benchmarks.

## This repository

| Path | What |
|---|---|
| `crates/kafka-*` | the broker: wire protocol, storage, metadata, groups and transactions, auth, server, console, schema registry |
| `crates/doze-kafka` | the binary: the broker, and the doze module face (`kafka-plugin`) |
| `web/` | the console's web app (its built bundle is committed in `crates/kafka-console/web-dist`) |
| `vendor/kafka-protocol` | the protocol crate, patched (`vendor/kafka-protocol/PATCHES.md`) |
| `tools/`, `interop/`, `bench/` | oracles and replays against real Kafka, client interop suites, benchmarks |

It uses doze's module SDK (doze-module, doze-fs, doze-store, …) by git, at the revision `Cargo.toml` pins in
`[workspace.dependencies]`; the module protocol is negotiated at run time, so a module built against one SDK revision
works with every doze of the same protocol major. The repository was cut from doze-dev/doze's history in December 2026;
`git log` goes back to the broker's first commit.

## Build and check

`just` lists the everyday tasks; `cargo xtask gates` is what to run before pushing. `just hooks` opts in to the
committed git hooks (`git config core.hooksPath .githooks`): `pre-commit` checks the format, and `pre-push` refuses a
tree the gates have not passed (`DOZE_SKIP_GATES=1 git push` bypasses it), or one that could reach macOS and `just
mac-check` has not passed on a Mac (`DOZE_SKIP_MAC=1`): CI has no macOS job. Pull requests run CI when they get the `ci`
label, only the jobs their changes can reach ([tools/ci-plan](tools/ci-plan/README.md)), and merge through the merge
queue, which runs every job. [AGENTS.md](AGENTS.md) has the rules a change is held to.

## Licence and trademarks

Apache License 2.0: see `LICENSE` and `NOTICE`.

Apache Kafka, Kafka and the Kafka logo are trademarks of the Apache Software Foundation. doze-broker is not affiliated
with, endorsed by or sponsored by the Apache Software Foundation; "Kafka-compatible" means it speaks the Kafka protocol.
