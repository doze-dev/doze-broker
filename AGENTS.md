# doze-broker: rules for coding agents

A Kafka-compatible broker for local development, in Rust. Read
[docs/development.md](docs/development.md) for where things are and how they are tested,
[docs/architecture.md](docs/architecture.md) before changing how parts work together, and
[CONTRIBUTING.md](CONTRIBUTING.md) for how a change is sent. This file has only what those leave out.

## Names

The products are doze, doze-cloud and doze-broker. Kafka, AWS and Docker are named only as what a product is compatible
with: the program is `doze-broker`. The names with `kafka` in them that stay are the module's key, `kafka-plugin` (the
file doze starts), the crates `kafka-*`, and a few words inside data folders. British spelling in docs and UI text.

## Checking

- Push only after `cargo xtask gates` exits 0. Then look at `git status --short`: the gates can rewrite `Cargo.lock`.
- CI runs on Linux and Windows. A test may not assume the machine's architecture, path separator or line endings. Run
  `cargo clippy --workspace --all-targets -- -D warnings` on Linux too when you can.
- `cargo xtask mac-check` needs kcat. `DOZE_SKIP_GATES=1 git push` is for a push that changes only docs.
- `.github/ci/check.sh` is CI's main job: the gates, plus the download's build, TLS, the simulated disk and the API
  docs.

## Where a change needs a second change

- `web/`: run `bun run build` there and commit `crates/kafka-console/web-dist` too. Never edit that folder.
  `cargo test -p kafka-console` fails on a stale one. It also rewrites `web/src/api/types` when the API's Rust types
  change; commit those, then build again.
- `vendor/kafka-protocol`: add a line to its `PATCHES.md`.
- A parser of bytes from outside: mark it `// fuzz:parser <target>` and add the target in the crate's `fuzz/`.
- A crate that reads a file outside its own folder, or a new top-level path: a line in `tools/ci-plan/rules.ts`.
- More weight: raise the line in `xtask/weight-limits.txt` (the download's are in `ci.yml`, job `weight-kafka`) and
  write why beside it.
- doze's SDK: one tag for all its crates, in the root `Cargo.toml`. Move them together.
- `docs/kafka/benchmarks.md` and `compatibility.md`: doze's website reads their headings and tables. Change the words
  freely, the shape with care, and use no relative links between the headings.
- `docs/kafka/data.md`: released programs link to it. Do not move it.

## Files

- One idea in a file, and its name says which. Never split one because it is long. Names such as `more.rs`, `misc.rs`,
  `part2.rs` or `cases_r4.rs` fail `cargo xtask lint-size`.
- A helper that several files need has one home. `xtask/src/one_owner.rs` lists the ones that were copied around before.
- `tools/release-mac` and `xtask/src/size_names.rs` are the same, word for word, in doze's other repositories, apart
  from `recipe.ts` and its test. Change them everywhere or not at all.
- Tools are bun and TypeScript, never Python. Go and Java are here only as Kafka clients to test against.

## Git

- Never `git stash`: every worktree of a clone shares one stash. Commit work in progress instead.
- `main` changes only through the merge queue. CI starts with the label `ci`; after another push, take it off and put it
  on again.
- An agent does not tag, sign or upload a release ([docs/releasing.md](docs/releasing.md)).
