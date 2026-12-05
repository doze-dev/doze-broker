#!/usr/bin/env bash
# The kafka module face against a real client (ci.yml `modules`, on Linux x64 and arm64 and on macOS): the module
# boots through doze's module SDK (module_boot) and kcat produces and consumes through the address it grants
# (module_kcat). The module needs no engine build: the broker is this repository's own binary.
set -euo pipefail
step() { echo "::endgroup::"; echo "::group::$*"; "$@"; }
echo "::group::kcat"
if [ "$(uname -s)" = Linux ]; then
  if ! command -v kcat >/dev/null; then
    # The runner image's Microsoft repository went unsigned (403, "no longer signed") and failed the whole update, so
    # kcat never installed and its tests failed far from the cause. kcat comes from Ubuntu's own archive: drop the
    # third-party lists first so none of them can block it.
    sudo rm -f /etc/apt/sources.list.d/microsoft*
    grep -l packages.microsoft.com /etc/apt/sources.list.d/* 2>/dev/null | xargs -r sudo rm -f || true
    sudo apt-get update -qq
    sudo apt-get install -y -qq kcat
  fi
else
  command -v kcat >/dev/null || brew install kcat >/dev/null
fi
command -v kcat >/dev/null || { echo "kcat did not install"; exit 1; }
step cargo test -p doze-kafka --test module_boot --test module_kcat --no-fail-fast -- --nocapture
echo "::endgroup::"
