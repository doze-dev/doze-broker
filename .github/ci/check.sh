#!/usr/bin/env bash
# The workspace check (ci.yml `check` on Linux, `macos-check` on macOS): format, lint, test, the builds the workspace run
# leaves out (the lean broker, TLS), the storage simulation, and the docs. Needs bun on PATH.
#   CI_PLATFORM_ONLY  true on macOS: only what can differ by platform (lint, tests, the storage simulation); the
#                     platform-free checks (fmt, size, fuzz markers, trees, docs) are Linux's
set -euo pipefail
step() { echo "::endgroup::"; echo "::group::$*"; "$@"; }
platform_only=${CI_PLATFORM_ONLY:-false}
echo "::group::start"

if [ "$platform_only" != true ]; then step cargo fmt --check; fi

step cargo clippy --workspace --all-targets -- -D warnings
step cargo test --workspace

# The broker without the console (`--no-default-features`) and the console crate on its own: the runs above build the
# default features only. The lean build is the broker with no HTTP in it (ci.yml's weight-kafka job has its lines).
step cargo clippy --no-default-features -p doze-kafka -p kafka-console --all-targets -- -D warnings
step cargo test -p kafka-console
step cargo test -p doze-kafka --no-default-features
# TLS is in the default build, so the runs above cover it; kafka-server's own TLS tests need its feature named, as the
# crate keeps it optional.
step cargo test -p kafka-server --features tls
step cargo clippy -p kafka-server --all-targets --features tls -- -D warnings
# The storage simulation (random workloads, a disk that fails and loses power at every file operation).
SIM_SEEDS=200 step cargo test -p kafka-storage -p kafka-meta --features kafka-storage/sim --release

if [ "$platform_only" != true ]; then
  # No source file grows past the hard size limit (xtask lint-size), and every parser has a fuzz target.
  step cargo xtask lint-size
  step cargo xtask fuzz-check
  # The lean kafka build carries no HTTP and the default build carries the console.
  step bun tools/check-kafka-trees.ts
  # Public docs build without broken links.
  RUSTDOCFLAGS="-D warnings" step cargo doc --workspace --no-deps
fi
echo "::endgroup::"
