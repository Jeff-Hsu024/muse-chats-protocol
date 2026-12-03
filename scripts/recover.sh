#!/usr/bin/env bash
# recover.sh — zero-token recovery for the Twelve Discord Gateway.
#
# A Muse VM can be restarted or replaced at any time. When that
# happens the only thing lost is the running Gateway process: the
# code, config, token file, queue and settings all live under
# ~/workspace and survive, and /tmp is wiped. This script checks
# whether the Gateway is running and, if it is not, starts it and
# verifies its HTTP API answers.
#
# Pure bash + node + python3, no agent turn, no token use: it never
# prints, logs, or sends any credential. Safe to run at any time —
# a running Gateway is left untouched, and starting an already
# running one is impossible (pidfile + /proc/cmdline check).
#
# The wake hook calls this script on every poll, so recovery after
# a reboot is automatic and silent. Run it by hand after a reboot
# if you do not want to wait for the next hook poll, or to debug a
# Gateway that will not stay up.
#
# Usage: ./scripts/recover.sh [gateway-home]
#   gateway-home defaults to $GATEWAY_HOME / $BRIDGE_HOME, else the
#   standard live path. Exit 0: Gateway running and API answering.
#   Exit 1: could not start it or the API does not answer (see the
#   Gateway log). Exit 2: setup problem (missing files).
set -u

HOME_DIR="${1:-${GATEWAY_HOME:-${BRIDGE_HOME:-$HOME/workspace/goals/twelve-discord-bot-in-jokernov-discord/gateway}}}"
GATEWAY_JS="$HOME_DIR/gateway.mjs"
PID_FILE="$HOME_DIR/gateway.pid"
LOG_FILE="$HOME_DIR/gateway.log"
TOKEN_FILE="$HOME_DIR/bot_token.txt"
CONFIG_FILE="$HOME_DIR/config.json"

gateway_running() {
  local pid=""
  if [ -r "$PID_FILE" ]; then
    pid="$(cat "$PID_FILE" 2>/dev/null || true)"
  fi
  if [ -n "$pid" ] && [ -d "/proc/$pid" ] && grep -q "gateway.mjs" "/proc/$pid/cmdline" 2>/dev/null; then
    return 0
  fi
  # No (valid) pidfile — e.g. the Gateway was started by hand before
  # this script existed. Fall back to a process scan on the exact
  # path and adopt the PID into the pidfile instead of starting a
  # duplicate (a second Gateway would just die on EADDRINUSE).
  # The pattern is built from the expanded path at runtime, so it
  # cannot match this script's own command line.
  local found=""
  found="$(pgrep -f "node $HOME_DIR/gateway.mjs" 2>/dev/null | head -n 1 || true)"
  if [ -n "$found" ] && [ -d "/proc/$found" ]; then
    echo "$found" > "$PID_FILE" 2>/dev/null || true
    return 0
  fi
  # Also accept a Gateway started with a relative path (node
  # gateway.mjs) from inside the gateway home: match by working
  # directory + cmdline, which a stray matching command line from
  # another directory cannot satisfy.
  local p cmdline
  for p in $(pgrep -f "gateway.mjs" 2>/dev/null || true); do
    [ -d "/proc/$p" ] || continue
    [ "$(readlink "/proc/$p/cwd" 2>/dev/null || true)" = "$HOME_DIR" ] || continue
    cmdline="$(tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null || true)"
    case "$cmdline" in
      *node*gateway.mjs*)
        echo "$p" > "$PID_FILE" 2>/dev/null || true
        return 0
        ;;
    esac
  done
  return 1
}

api_status() {
  # Prints "connected=<true|false> token=<true|false>" from /status,
  # or nothing when the API does not answer. The bridge token is
  # read from config.json and used only inside this process.
  if command -v python3 >/dev/null 2>&1; then
    python3 - "$CONFIG_FILE" << 'PYEOF' 2>/dev/null || true
import json, sys, urllib.request
try:
    cfg = json.load(open(sys.argv[1]))
    tok = cfg.get("bridge_token", "")
    port = cfg.get("api_port", 29302)
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/{tok}/status", timeout=5
    ) as r:
        d = json.loads(r.read())
        print("connected=%s token=%s" % (
            d.get("gateway_connected"), d.get("token_present")))
except Exception:
    pass
PYEOF
  fi
}

if gateway_running; then
  echo "gateway already running (pid $(cat "$PID_FILE"))"
  status="$(api_status)"
  [ -n "$status" ] && echo "api status: $status"
  exit 0
fi

# Stale pidfile (process gone): drop it so it cannot mislead us.
rm -f "$PID_FILE" 2>/dev/null || true

if ! command -v node >/dev/null 2>&1; then
  echo "error: node not found in PATH" >&2
  exit 2
fi
if [ ! -f "$GATEWAY_JS" ]; then
  echo "error: gateway.mjs not found in $HOME_DIR" >&2
  exit 2
fi
if [ ! -r "$TOKEN_FILE" ] && [ -z "${DISCORD_BOT_TOKEN:-}" ]; then
  echo "warning: no bot_token.txt and no DISCORD_BOT_TOKEN; the Gateway will start but wait for a token" >&2
fi

GATEWAY_HOME="$HOME_DIR" env -u DISCORD_BOT_TOKEN nohup node "$GATEWAY_JS" >> "$LOG_FILE" 2>&1 &
echo $! > "$PID_FILE" 2>/dev/null || true
echo "gateway started (pid $(cat "$PID_FILE" 2>/dev/null || echo '?'))"

# Wait up to 20s for the HTTP API to answer.
for _ in $(seq 1 20); do
  sleep 1
  if ! gateway_running; then
    echo "error: gateway process died after start; see $LOG_FILE" >&2
    tail -n 5 "$LOG_FILE" 2>/dev/null >&2 || true
    exit 1
  fi
  status="$(api_status)"
  if [ -n "$status" ]; then
    echo "gateway up; api status: $status"
    exit 0
  fi
done

echo "error: gateway process is running but the API did not answer in 20s; see $LOG_FILE" >&2
exit 1
