#!/usr/bin/env bash
set -euo pipefail
ROOT="${STOCK_ROOT:-./data}"
DIR="$ROOT/dashboard"
LOG="$ROOT/logs/dashboard.log"
PIDFILE="$ROOT/meta/_locks/dashboard.pid"

mkdir -p "$ROOT/logs" "$ROOT/meta/_locks"

if [ -f "$PIDFILE" ]; then
  PID="$(cat "$PIDFILE" 2>/dev/null || true)"
  if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
    exit 0
  fi
fi

# Double-check via pgrep
if pgrep -f "$DIR/server.py" >/dev/null 2>&1; then
  pgrep -f "$DIR/server.py" | head -n1 > "$PIDFILE"
  exit 0
fi

cd "$DIR"
STOCK_ROOT="$ROOT" DASH_HOST="0.0.0.0" DASH_PORT="8088" \
  nohup /usr/bin/python3 "$DIR/server.py" >>"$LOG" 2>&1 < /dev/null &
echo $! > "$PIDFILE"
echo "[$(date '+%F %T')] dashboard started pid=$(cat "$PIDFILE") port=8088" >> "$LOG"
