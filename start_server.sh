#!/usr/bin/env bash
# Runs the server on port 3000 and restarts it when any of its Python files change.
# Changes to the page (public/) need no restart, only a reload.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
ROOT="$(pwd -P)"
export PORT="${PORT:-3000}"

# Stop an older copy of this app's server; leave anything else on the port alone.
for pid in $(lsof -nP -tiTCP:"$PORT" -sTCP:LISTEN 2>/dev/null); do
  folder="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')"
  if [[ "$(ps -p "$pid" -o command=)" == *server.py* && "$folder" == "$ROOT" ]]; then
    echo "Stopping the server already running (process $pid)"
    kill "$pid"
    sleep 1
  else
    echo "Port $PORT is used by another program (process $pid). Stop it, then try again."
    exit 1
  fi
done

checksum() { cat server.py ui_prefs.py stockdash/*.py | md5 -q; }

server=""
trap 'kill "$server" 2>/dev/null; exit' INT TERM
echo "Stock Dashboard: http://localhost:$PORT"
while true; do
  running="$(checksum)"
  python3 server.py &
  server=$!
  while kill -0 "$server" 2>/dev/null && [[ "$(checksum)" == "$running" ]]; do sleep 1; done
  if kill "$server" 2>/dev/null; then echo "The code changed, restarting"; else echo "The server stopped, restarting"; sleep 1; fi
  wait "$server" 2>/dev/null
done
