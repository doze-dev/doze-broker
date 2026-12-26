# doze-broker tasks. `just` lists them. Each recipe is a name for a command this repo already runs (cargo xtask, the CI
# scripts in .github/ci, the web console's bun scripts); the commands stay the source of truth, so CI and `just` cannot
# drift.

set shell := ["bash", "-euo", "pipefail", "-c"]

# List the recipes.
default:
    @just --list --unsorted

# ── Everyday ────────────────────────────────────────────────────────────────────────────────────────────────────────

# A full pass stamps the tree it checked, which the pre-push hook looks for (`just hooks`).
# The pre-push checks (fmt, clippy, lint-size, fuzz-check, tests). Push only when this exits 0.
gates *args:
    cargo xtask gates {{ args }}

# CI has no macOS job. What passes is stamped beside the tree, which the pre-push hook looks for.
# What this branch needs checked on a Mac: lint and tests, and the module against kcat. `--all`: every part.
mac-check *args:
    cargo xtask mac-check {{ args }}

# The gates without the slow steps.
quick:
    cargo xtask gates --quick

# Format everything.
fmt:
    cargo fmt

# pre-commit checks the format; pre-push refuses a tree the gates have not passed (`DOZE_SKIP_GATES=1 git push`
# bypasses it), and one that could reach macOS and `just mac-check` has not passed (`DOZE_SKIP_MAC=1`). `git config --unset core.hooksPath` opts out.
# Opt in to the committed git hooks (.githooks).
hooks:
    git config core.hooksPath .githooks

# Clippy as CI runs it.
lint:
    cargo clippy --workspace --all-targets -- -D warnings

# Tests: the whole workspace, or one crate (`just test kafka-wire`), extra args passed to cargo.
test crate="" *args:
    if [ -z "{{ crate }}" ]; then cargo test --workspace {{ args }}; else cargo test -p {{ crate }} {{ args }}; fi

# ── CI, locally ─────────────────────────────────────────────────────────────────────────────────────────────────────

# CI's `check` job: fmt, clippy, tests, the lean and TLS builds, the storage simulation, sizes, trees, docs.
ci-check:
    .github/ci/check.sh

# CI's `modules` job: the module boots, and kcat through it.
ci-modules:
    .github/ci/modules.sh

# Release size, package count and idle memory against xtask/weight-limits.txt.
weight:
    cargo xtask weight doze-broker

# ── Fuzzing ─────────────────────────────────────────────────────────────────────────────────────────────────────────

# Every fuzz target, by crate.
fuzz-list:
    for d in crates/*/fuzz; do c=${d#crates/}; echo "${c%/fuzz}: $(ls $d/fuzz_targets | sed 's/\.rs$//' | tr '\n' ' ')"; done

# Fuzz one target for a while, from its seeds (`just fuzz kafka-wire fuzz_frame 60`).
fuzz crate target seconds="30":
    cd crates/{{ crate }}/fuzz && mkdir -p corpus/{{ target }} && \
      seeds=$([ -d seeds/{{ target }} ] && echo seeds/{{ target }} || true) && \
      cargo +nightly fuzz run {{ target }} corpus/{{ target }} $seeds -- -max_total_time={{ seconds }}

# Every marked parser has a fuzz target.
fuzz-check:
    cargo xtask fuzz-check

# ── Builds ──────────────────────────────────────────────────────────────────────────────────────────────────────────

# The broker with its console (the doze module and the full build).
build:
    cargo build --locked --release -p doze-broker

# The standalone download's lean build (no console, schema registry, TLS or module face).
build-lean:
    cargo build --locked --release -p doze-broker --no-default-features

# The web console's packages.
web-install:
    cd web && bun install --frozen-lockfile

# Rebuild the console bundle (crates/kafka-console/web-dist), type-check, lint, unit-test.
web:
    cd web && bun run build && bun run typecheck && bun run lint && bun test

# ── GitHub ──────────────────────────────────────────────────────────────────────────────────────────────────────────

ci-run branch=`git branch --show-current`:
    gh workflow run ci --ref {{ branch }}

ci-status branch=`git branch --show-current`:
    gh run list --workflow ci --branch {{ branch }} --limit 5

# What CI would run for this branch against origin/main (tools/ci-plan).
ci-plan *args:
    bun tools/ci-plan/plan.ts {{ args }}

# The newest module/kafka/v* tag.
module-tags:
    git fetch -q --tags origin
    git tag -l 'module/kafka/v*' --sort=-v:refname | head -1

# ── Cleaning ────────────────────────────────────────────────────────────────────────────────────────────────────────

# What takes room: build folders, corpora, installed packages.
clean-sizes:
    @for p in target target-* crates/*/fuzz/target crates/*/fuzz/corpus crates/*/fuzz/artifacts web/node_modules web/e2e/node_modules shots-*; do \
      if [ -e "$p" ]; then du -sh "$p" 2>/dev/null; fi; done | sort -rh | head -25

# The workspace's build output (target/).
clean yes="": (_clean yes "target")

# Test leftovers: Playwright results, .tmp, screenshot folders, TypeScript build info.
clean-tests yes="": (_clean yes "web/*test-results" "web/*.tmp" "web/*.tsbuildinfo" "shots-*")

# The fuzz targets' builds, grown corpora and crash artifacts (the committed seeds stay).
clean-fuzz yes="": (_clean yes "crates/*/fuzz/target" "crates/*/fuzz/corpus" "crates/*/fuzz/artifacts")

# The console's installed packages (`just web-install` brings them back).
clean-node yes="": (_clean yes "web/*node_modules")

# Finds what matches the patterns (find's -path: `*` also spans folders), keeps what git ignores and holds no tracked
# file, lists it with sizes, asks (unless `yes`), then deletes it. A search starts at the pattern's first folder, so
# `crates/*/fuzz/target` never walks target/.
[positional-arguments]
[private]
_clean yes +patterns:
    #!/usr/bin/env bash
    set -euo pipefail
    shift # $1 is `yes`; the rest are the patterns, one argument each
    found=()
    for pat in "$@"; do
      top=${pat%%/*}
      case "$top" in
        *'*'*) start=. depth=(-maxdepth 1) ;;
        *) start=$top depth=() ;;
      esac
      [ -e "$start" ] || continue
      # A search never walks into node_modules or target unless the pattern names them.
      skip=()
      case "$pat" in *node_modules*) ;; *) skip+=(-name node_modules -o) ;; esac
      case "$pat" in *target*) ;; *) skip+=(-name target -o) ;; esac
      skip+=(-false)
      while IFS= read -r m; do
        m=${m#./}
        git check-ignore -q -- "$m" || continue
        [ -z "$(git ls-files -- "$m" | head -1)" ] || continue
        found+=("$m")
      done < <(find "$start" ${depth[@]+"${depth[@]}"} \( -path "./$pat" -o -path "$pat" \) -prune -print -o \( "${skip[@]}" \) -prune 2>/dev/null)
    done
    if [ ${#found[@]} -eq 0 ]; then echo "nothing to clean"; exit 0; fi
    # What sits inside something already found goes with it.
    kept=()
    for m in "${found[@]}"; do
      inside=0
      for o in "${found[@]}"; do case "$m" in "$o"/*) inside=1 ;; esac; done
      if [ $inside -eq 0 ]; then kept+=("$m"); fi
    done
    found=("${kept[@]}")
    du -sh "${found[@]}" 2>/dev/null | sed 's/^/  /'
    if [ "{{ yes }}" != "yes" ]; then
      read -r -p "Delete these ${#found[@]}? [y/N] " a
      if [ "$a" != "y" ] && [ "$a" != "Y" ]; then echo "kept"; exit 0; fi
    fi
    rm -rf -- "${found[@]}"
    echo "deleted ${#found[@]}"

# A release's macOS files, built and checked on this Mac: `just release-mac module/kafka/vX.Y.Z [--upload]`, or `--dry-run`.
release-mac *args:
    bun tools/release-mac/release-mac.ts {{ args }}
