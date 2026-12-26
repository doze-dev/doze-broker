#!/usr/bin/env bash
# Installs kcat, the real client doze-broker's module tests drive (module_kcat), on a CI runner: ci.yml's `check`
# and `modules` run those tests with DOZE_REQUIRE_TOOLS=1, where a missing kcat fails them instead of
# skipping. Not for a person's machine (it uses sudo apt-get on Linux, brew on macOS; `cargo
# xtask mac-check` refuses to start without kcat rather than let this install it).
set -euo pipefail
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
