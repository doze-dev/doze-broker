# doze-broker: notes for agents and contributors

## What this repository is

doze-broker is a Kafka-compatible broker for local development, written in Rust: one binary (`doze-kafka`), one node,
data on disk. It ships as the doze `kafka` module (module key `kafka`, with the web console, the schema registry and
TLS) and as a standalone download (the lean build). It is not a cluster and not for production.

It is one of several repositories:

| Repository | What |
|---|---|
| doze-dev/doze | the platform, and the module SDK this repository uses by git tag (`sdk-vX.Y.Z`) |
| doze-dev/doze-broker | this one: the kafka module, binary `doze-kafka` |
| doze-dev/doze-cloud | the aws module, binary `doze-aws`, module key `aws` |
| doze-dev/doze-containers | the container engine |
| doze-dev/doze-examples | the example stacks (Market, shop) |
| doze-dev/doze-registry | signs module releases |

In prose the products are doze, doze-cloud and doze-broker. Kafka, AWS and Docker are named only as what a product is
compatible with; `doze-kafka` is the command a person types.

## Layout

| Path | What |
|---|---|
| `crates/kafka-wire`, `kafka-auth` | the wire format; principals, SASL and ACLs (no I/O in either) |
| `crates/kafka-storage`, `kafka-meta` | partition logs on disk; the metadata store |
| `crates/kafka-broker`, `kafka-server` | request handlers and their state machines; listener, TLS, sessions |
| `crates/kafka-console`, `kafka-registry` | the console (API, recorder, embedded `web-dist/`); the schema registry |
| `crates/doze-kafka` | the binary: flags, the doze module face (`src/module`), `doze-kafka data` |
| `crates/*/fuzz` | fuzz workspaces (nightly toolchain), one per fuzzed crate, with committed seeds |
| `web/` | the console's React app; `bun run build` writes `crates/kafka-console/web-dist` |
| `vendor/kafka-protocol` | the protocol crate, patched (`PATCHES.md` lists every patch) |
| `xtask/` | `gates`, `lint-size`, `fuzz-check`, `weight`, and `weight-limits.txt` |
| `tools/ci-plan` | what CI runs for a change, and what a Mac must check (bun) |
| `tools/`, `interop/`, `bench/` | oracles and replays against Apache Kafka, client suites, benchmarks: run by hand |
| `.github/ci`, `.github/workflows` | CI's scripts; `ci.yml` and `modules-release.yml` |
| `docs/kafka`, `docs/port/weight.md` | user docs; the weight log |
| `tools/release-mac` | a release's macOS files: built on the owner's Mac, checked and published by the workflow (bun). The same in doze, doze-containers and doze-cloud, apart from `recipe.ts` and its test |

## Build and check

The toolchain is pinned: Rust in `rust-toolchain.toml`, `just` in `.prototools`, bun 1.4.0 in `ci.yml`. Fuzzing needs
a nightly toolchain and `cargo-fuzz`. `just` lists every task; each is a name for a command below.

```sh
cargo xtask gates              # fmt --check, clippy -D warnings, lint-size, fuzz-check, cargo test --workspace
cargo xtask gates --quick      # the same without the tests (stamps nothing)
cargo xtask mac-check          # on a Mac: what this branch needs of what CI cannot check there (below); stamps the tree
cargo xtask mac-check --all    # the same, every part whole: for `main` before a release
.github/ci/check.sh            # CI's check job: the gates plus the lean and TLS builds, the storage simulation, docs
cargo build --release -p doze-kafka                         # the full build; add --no-default-features for the lean one
cargo xtask weight doze-kafka  # release size, package count, idle memory against xtask/weight-limits.txt
just fuzz kafka-wire fuzz_frame 60                          # one fuzz target, 60 seconds (`just fuzz-list`)
cd web && bun install --frozen-lockfile && bun run build && bun run typecheck && bun run lint && bun test
bun test tools/ci-plan && bun tools/ci-plan/guard.ts        # the CI planner's tests and its guard
just hooks                     # opt in to .githooks (git config core.hooksPath .githooks)
```

The hooks: `pre-commit` runs `cargo fmt --all --check` and rewrites nothing. `pre-push` refuses a push whose tree has
not passed the gates: a full `cargo xtask gates` that passes writes the tree's hash to `<git-dir>/doze-gates-ok`, and
the hook compares the pushed commit's tree with it. `DOZE_SKIP_GATES=1 git push` bypasses it (a docs-only push).

The macOS checks are local. CI has no macOS job for any event, the nightly run included (owner 2026-12-24: GitHub
rarely has a Mac runner free); nor has the module release, whose macOS files
are built on the owner's Mac ("Releases"). `cargo xtask mac-check`
runs the parts the planner names for the branch against `origin/main` (`bun tools/ci-plan/plan.ts --mac-checks`), the
lint and tests only for the crates the change reaches, says which it runs and which it leaves out, and writes what
passed beside the tree's hash in `<git-dir>/doze-mac-ok`. `pre-push` asks the planner again and wants all of it there.
It needs kcat. Run it after the gates, on the
tree you push; a second run on one tree runs only what is not stamped. `DOZE_SKIP_MAC=1 git push` bypasses it, from a machine that is not a Mac: then nothing has checked the
change on macOS, so say so in the pull request. No run looks at `main` on macOS either: run
`mac-check --all` on `main` before a release.
The console's browser tests (`web/e2e`, Playwright) run locally, not in CI: see `web/README.md`.

## Rules that will fail a review or CI

- Push only after `cargo xtask gates` exits 0. Afterwards `git status --short` must show only what you meant to change:
  the gates can rewrite `Cargo.lock`, and they fail, stamping nothing, when the tree changed while they ran.
- Linux differs from macOS. CI's runners are x86_64 Linux (and Windows, Linux arm64 for some jobs), never macOS: run
  `cargo clippy --workspace --all-targets -- -D warnings` on Linux too when you can, and never let a test assume the
  host's architecture, path separator or line endings.
- One concept per file, and its name says what that is. Split a file only where it holds two concepts, at the line
  between them; never because it is long. No `.rs` file under `crates/` or `xtask/` passes 1000 lines
  (`cargo xtask lint-size`; it lists files over 700). A name that says only that a file is a piece of another, overflow,
  or which review round made it (`cases_more.rs`, `table_a.rs`, `more/mod.rs`, `misc.rs`, `codec_part2.rs`,
  `console_r4.rs`) fails the same gate, under `crates/`, `xtask/`, `web/src` and `web/e2e`; the rule is the other doze
  repositories' word for word (`xtask/src/size_names.rs` has it). A file whose header says "the rest of …" or
  "more of …" is a size split the gate cannot see: merge it back.
- A helper that was copied from file to file has one owner, and `cargo xtask lint-size` fails a definition of it
  anywhere else under `crates/` (`xtask/src/one_owner.rs` lists them): `kafka_wire::text` (a `&str` as `StrBytes`) and
  `kafka_wire::testing::skip` (a test that cannot run here, failing under `DOZE_REQUIRE_TOOLS=1`).
- Production code does not panic: `unwrap`, `expect`, indexing, `panic!`, `todo!` and `dbg!` are denied by clippy
  outside tests, `unsafe` is forbidden, and functions stay under 70 lines (`Cargo.toml` lints, `clippy.toml`).
- Weight is a feature. The line in `xtask/weight-limits.txt` (and the lean build's lines in `ci.yml`'s `weight-kafka`)
  moves only with a written reason in `docs/port/weight.md`. The lean build carries no HTTP
  (`bun tools/check-kafka-trees.ts`).
- A parser marked `// fuzz:parser <target>` needs `crates/<crate>/fuzz/fuzz_targets/<target>.rs`
  (`cargo xtask fuzz-check`).
- Tooling is bun and TypeScript; no Python. Go and Java appear only as test subjects: the real Kafka clients and
  oracles under `interop/` and `tools/`.
- The SDK is pinned by tag in the root `Cargo.toml`'s `[workspace.dependencies]`: one tag for every SDK crate, moved
  together. A crate may not name the SDK any other way.
- `crates/kafka-console/web-dist` is rebuilt from `web/` (`bun run build`) and committed with the sources; never edit
  it. `cargo test -p kafka-console` and CI's `web` job fail on a stale bundle. The same test rewrites
  `web/src/api/types` when the API's Rust types change: commit them, then rebuild.
- `vendor/kafka-protocol` changes only with a line in its `PATCHES.md`.
- A crate that reads a file outside its own folder needs a line in `tools/ci-plan/rules.ts` (`guard.ts` says which);
  a new top-level path with no rule makes CI run everything.
- Never `git stash` in a shared checkout (the stash is shared by every worktree); use a WIP commit. Commit subjects
  are imperative and say what changed; the body says why.
- British spelling in docs and UI text (licence, behaviour, notarised). Say what a thing does not do.

## How a change lands

Open a pull request. Nothing runs until it has the `ci` label; after each push take the label off and put it back
(`gh pr edit <n> --remove-label ci && gh pr edit <n> --add-label ci`). A pull request runs the jobs its changes can
reach (`bun tools/ci-plan/plan.ts` shows the plan; the label `ci-all` runs every job). `main` changes only through the
merge queue, which runs every job, and `all-green` is the one required check. Never merge red.

## Releases

- A tag `module/kafka/v<version>` pushed here runs `modules-release.yml`: tests and builds per target, then publishes
  the module archives and index to this repository's rolling `kafka` release, and the standalone download to the tag's.
- The macOS files are built on the owner's Mac: `just release-mac module/kafka/v<version> --upload`. Until they are there,
  signed by a key `tools/release-mac/allowed-signers` on main lists, the workflow stops at `mac-files` and publishes
  nothing. An agent never signs or uploads them. `docs/release.md` has the steps.
- Dry run: `gh workflow run modules-release --ref <branch> -f version=<version> -f dry_run=true`, or the label
  `modules-release-dry-run` on a pull request. It publishes nothing and has no macOS files; `just release-mac --dry-run` is that half.
- doze-registry signs what doze installs; `packaging/kafka/README.md` is the standalone archive's read-me.

## Where to read more

- `docs/kafka/development.md`: the crates, and how behaviour is held to Apache Kafka.
- `docs/kafka/compatibility.md`: what is and is not supported; `docs/kafka/with-doze.md`: the module.
- `docs/port/weight.md`: every weight number and why it moved.
- `tools/ci-plan/README.md`: CI's plan and its rules; `web/README.md`: the console and its browser gate.
- `vendor/kafka-protocol/PATCHES.md`, `interop/README.md`, `bench/kafka/README.md`.
- A recording named in a comment is `tools/kafka-replay/recordings/<name>.json`.
