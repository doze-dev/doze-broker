#!/usr/bin/env bash
# The workspace check (ci.yml `check` on Linux, `cargo xtask mac-check` on a Mac): format, lint, test, the builds the workspace run
# leaves out (the lean broker, TLS), the storage simulation, and the docs. Needs bun on PATH.
#
# With no settings it checks everything (a person's run, the merge queue, the nightly run). CI's plan narrows a pull
# request's run (tools/ci-plan):
#   CI_SCOPE          all (default) | crates | none (no Rust step: only the steps that read no crate)
#   CI_CRATES         with CI_SCOPE=crates, `-p a -p b …`: lint, test and document only these crates (every crate the
#                     change reaches); a step of one crate's own runs when that crate is among them
#   CI_PLATFORM_ONLY  true on macOS: only what can differ by platform (lint, tests, the storage simulation); the
#                     platform-free checks (the planner, fmt, size, fuzz markers, trees, docs) are Linux's
set -euo pipefail
step() { echo "::endgroup::"; echo "::group::$*"; "$@"; }
scope=${CI_SCOPE:-all}
read -r -a crates <<< "${CI_CRATES:-}"
platform_only=${CI_PLATFORM_ONLY:-false}
# Whether a crate is among those this run checks.
has() { [ "$scope" = all ] || { [ "$scope" = crates ] && [[ " ${CI_CRATES:-} " == *" -p $1 "* ]]; }; }
echo "::group::start"
echo "scope: $scope ${CI_CRATES:-}"

if [ "$platform_only" != true ]; then
  # The planner's rules do what their tests say, and what it assumes of the code holds (its crate graph is cargo's; every
  # path a crate reads outside its folder is tied to it).
  step bun test tools/ci-plan
  step bun tools/ci-plan/guard.ts
  # What the Mac refuses to build or upload, and what the release workflow refuses to publish.
  # (`./`: without it bun looks for tests in the whole checkout, a full target/ included, and runs out of files.)
  step bun test ./tools/release-mac
  step cargo fmt --check
fi

if [ "$scope" = all ]; then
  step cargo clippy --workspace --all-targets -- -D warnings
  step cargo test --workspace
elif [ "$scope" = crates ]; then
  step cargo clippy "${crates[@]}" --all-targets -- -D warnings
  step cargo test "${crates[@]}"
fi

# The broker without the console (`--no-default-features`) and the console crate on its own: the runs above build the
# default features only. The lean build is the broker with no HTTP in it (ci.yml's weight-kafka job has its lines).
if has doze-broker; then step cargo clippy --no-default-features -p doze-broker -p kafka-console --all-targets -- -D warnings; fi
if has kafka-console; then step cargo test -p kafka-console; fi
# The console's library as a release builds it: without the market world the tests add, so code only the market uses is
# reported dead.
if has kafka-console; then step cargo clippy -p kafka-console --lib -- -D warnings; fi
if has doze-broker; then step cargo test -p doze-broker --no-default-features; fi
# TLS is in the default build, so the runs above cover it; kafka-server's own TLS tests need its feature named, as the
# crate keeps it optional.
if has kafka-server; then
  step cargo test -p kafka-server --features tls
  step cargo clippy -p kafka-server --all-targets --features tls -- -D warnings
fi
# The storage simulation (random workloads, a disk that fails and loses power at every file operation). kafka-meta
# depends on kafka-storage, so it is among the crates whenever either changed.
if has kafka-meta; then SIM_SEEDS=200 step cargo test -p kafka-storage -p kafka-meta --features kafka-storage/sim --release; fi

if [ "$platform_only" != true ]; then
  # No source file grows past the hard size limit (xtask lint-size), and every parser has a fuzz target.
  step cargo xtask lint-size
  step cargo xtask fuzz-check
  # The lean kafka build carries no HTTP and the default build carries the console.
  step bun tools/check-kafka-trees.ts
  # Public docs build without broken links.
  if [ "$scope" = all ]; then
    RUSTDOCFLAGS="-D warnings" step cargo doc --workspace --no-deps
  elif [ "$scope" = crates ]; then
    RUSTDOCFLAGS="-D warnings" step cargo doc "${crates[@]}" --no-deps
  fi
fi
echo "::endgroup::"
