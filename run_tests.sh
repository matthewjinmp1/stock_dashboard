#!/usr/bin/env bash
# Runs every test: the server's in Python, the page's in Node. Nothing contacts the internet.
set -uo pipefail
cd "$(dirname "$0")"

node_bin="$(command -v node || true)"
bundled="$HOME/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/bin/node"
[[ -z "$node_bin" && -x "$bundled" ]] && node_bin="$bundled"

status=0
echo "Server tests"
python3 -m unittest discover -s tests || status=1

echo
echo "Page tests"
if [[ -n "$node_bin" ]]; then
  "$node_bin" --test tests/js/*.test.mjs || status=1
else
  echo "Not run: Node is not installed."
  status=1
fi
exit "$status"
