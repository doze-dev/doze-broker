#!/usr/bin/env bash
# The kafka module face against a real client (ci.yml `modules` on Linux x64 and arm64, `cargo xtask mac-check` on a Mac): the module
# boots through doze's module SDK (module_boot) and kcat produces and consumes through the address it grants
# (module_kcat). The module needs no engine build: the broker is this repository's own binary.
set -euo pipefail
step() { echo "::endgroup::"; echo "::group::$*"; "$@"; }
echo "::group::kcat"
"$(dirname "$0")/kcat.sh"
step cargo test -p doze-broker --test module_boot --test module_kcat --no-fail-fast -- --nocapture
echo "::endgroup::"
