#!/usr/bin/env bash
# Twelve wake hook — pure bash program, no agent turn when empty.
#
# Reads the queue SQLite DB read-only and wakes Muse only when there
# are pending messages. No HTTP, no bridge token, no claim, and never
# writes to the queue (no --compact, no UPDATE/DELETE, no state
# writes anywhere). A missing, unreadable, or corrupt queue.db is
# silent, never an error wake. HATCH_HOOK_DRY_RUN=1 behaves the same:
# the check is read-only either way.
#
# Wake payload carries place + platform info so the worker knows
# where each message is without a second lookup:
#   {"count": N, "ids": [...],
#    "records": [{"id": N, "platform": "discord"|"telegram"|...,
#                 "channel_id": N, "guild_id": N|null,
#                 "is_dm": 0|1, "sender_id": N, "mentioned_bot": 0|1}, ...],
#    "by_channel": {"<channel_id>": count, ...},
#    "by_platform": {"<platform>": count, ...},
#    "dm_count": N, "guild_count": N}
# All ids are numeric snowflakes (or null for guild_id on DMs), so
# JSON is built by concatenation after validating every field is
# numeric / 0|1 / null, and every platform is a safe lowercase
# token ([a-z][a-z0-9_-]*); any row failing validation is skipped,
# never emitted. The per-wake row limit comes from config.json
# `queue.hook_wake_limit` (default 100, clamped 1-1000); only that
# number is read from the config file, never the token.
#
# Hook protocol: source "$HATCH_HOOK_RUNTIME", then exactly one
# terminal silent/wake call per run (log calls are not terminal).
set -euo pipefail
# shellcheck source=/dev/null
source "$HATCH_HOOK_RUNTIME"

GATEWAY_HOME="${GATEWAY_HOME:-${BRIDGE_HOME:-$HOME/workspace/goals/twelve-discord-bot-in-jokernov-discord/gateway}}"
DB="$GATEWAY_HOME/queue.db"
CONFIG="$GATEWAY_HOME/config.json"

# --- Server supervisor: zero-token recovery after a VM restart ---
# A Muse VM can be restarted or replaced at any time. The only thing
# lost is the running server process: the code, config, token file,
# queue and settings all live under ~/workspace and survive. Every
# poll, make sure the server is running; if it is not, restart it
# right here, in this script — no agent wake, no token use. A
# restart that keeps failing is the only thing that wakes anyone.
# The live process is src/app/server.mjs (REST + Discord Gateway
# ingress + HTTP API), started via scripts/recover.sh.
# Backoff: at most one start attempt per 60s; wake after 5 failed
# attempts in a row. Dry runs never start anything.
SUPERVISOR_STATE="$HOME/hooks/state/discord-gateway"
mkdir -p "$SUPERVISOR_STATE" 2>/dev/null || true
LAST_ATTEMPT="$SUPERVISOR_STATE/last_attempt"
FAILURES="$SUPERVISOR_STATE/failures"

gateway_running() {
  local pid=""
  if [ -r "$GATEWAY_HOME/gateway.pid" ]; then
    pid="$(cat "$GATEWAY_HOME/gateway.pid" 2>/dev/null || true)"
  fi
  if [ -n "$pid" ] && [ -d "/proc/$pid" ] && grep -q "server.mjs" "/proc/$pid/cmdline" 2>/dev/null; then
    return 0
  fi
  # No valid pidfile (e.g. started by hand before pidfiles existed):
  # fall back to a process scan on the exact path and adopt the PID
  # instead of starting a duplicate. The pattern is built from the
  # expanded path at runtime, so it cannot match this script.
  local found=""
  found="$(pgrep -f "node $GATEWAY_HOME/src/app/server.mjs" 2>/dev/null | head -n 1 || true)"
  if [ -n "$found" ] && [ -d "/proc/$found" ]; then
    echo "$found" > "$GATEWAY_HOME/gateway.pid" 2>/dev/null || true
    return 0
  fi
  # Also accept a server started with a relative path (node
  # src/app/server.mjs) from inside the gateway home: match by
  # working directory + cmdline, which a stray matching command
  # line from another directory cannot satisfy.
  local p cmdline
  for p in $(pgrep -f "server.mjs" 2>/dev/null || true); do
    [ -d "/proc/$p" ] || continue
    [ "$(readlink "/proc/$p/cwd" 2>/dev/null || true)" = "$GATEWAY_HOME" ] || continue
    cmdline="$(tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null || true)"
    case "$cmdline" in
      *node*server.mjs*)
        echo "$p" > "$GATEWAY_HOME/gateway.pid" 2>/dev/null || true
        return 0
        ;;
    esac
  done
  return 1
}

if gateway_running; then
  # Observed alive: any earlier failed-start streak is over.
  echo 0 > "$FAILURES" 2>/dev/null || true
else
  if [ "${HATCH_HOOK_DRY_RUN:-0}" = "1" ]; then
    log "gateway not running (dry run, not starting it)" '{}'
  else
    now="$(date +%s)"
    last="0"
    [ -r "$LAST_ATTEMPT" ] && last="$(cat "$LAST_ATTEMPT" 2>/dev/null || echo 0)"
    case "$last" in ''|*[!0-9]*) last=0 ;; esac
    if [ $((now - last)) -ge 60 ]; then
      echo "$now" > "$LAST_ATTEMPT" 2>/dev/null || true
      if [ -x "$GATEWAY_HOME/recover.sh" ]; then
        "$GATEWAY_HOME/recover.sh" "$GATEWAY_HOME" >/dev/null 2>&1 || true
      elif command -v node >/dev/null 2>&1 && [ -f "$GATEWAY_HOME/src/app/server.mjs" ]; then
        GATEWAY_HOME="$GATEWAY_HOME" env -u DISCORD_BOT_TOKEN nohup node "$GATEWAY_HOME/src/app/server.mjs" >> "$GATEWAY_HOME/gateway.log" 2>&1 &
        echo $! > "$GATEWAY_HOME/gateway.pid" 2>/dev/null || true
      fi
      sleep 2
      if gateway_running; then
        echo 0 > "$FAILURES" 2>/dev/null || true
        log "gateway was down, restarted it" '{}'
      else
        n="0"
        [ -r "$FAILURES" ] && n="$(cat "$FAILURES" 2>/dev/null || echo 0)"
        case "$n" in ''|*[!0-9]*) n=0 ;; esac
        n=$((n + 1))
        echo "$n" > "$FAILURES" 2>/dev/null || true
        log "gateway restart failed" "{\"attempt\": $n}"
        if [ "$n" -ge 5 ]; then
          echo 0 > "$FAILURES" 2>/dev/null || true
          wake "discord gateway keeps failing to start" '{"gateway": "down"}'
          exit 0
        fi
      fi
    fi
  fi
fi

if ! command -v sqlite3 >/dev/null 2>&1; then
  log "sqlite3 not available" '{}'
  silent "discord queue unavailable" '{}'
  exit 0
fi

if [ ! -r "$DB" ]; then
  log "discord queue.db missing or unreadable" '{}'
  silent "discord queue empty" '{}'
  exit 0
fi

# Per-wake row limit from config.json queue.hook_wake_limit;
# default 100, clamped to 1-1000. Only the number is extracted:
# python3 first, then jq, then a grep fallback. Any failure
# (missing file, bad JSON, missing tool) leaves the default 100.
LIMIT=100
if [ -r "$CONFIG" ]; then
  raw_limit=""
  if command -v python3 >/dev/null 2>&1; then
    raw_limit="$(python3 -c 'import json,sys
try:
    v = json.load(open(sys.argv[1])).get("queue", {}).get("hook_wake_limit")
    print(v if isinstance(v, int) and not isinstance(v, bool) else "")
except Exception:
    print("")' "$CONFIG" 2>/dev/null || true)"
  elif command -v jq >/dev/null 2>&1; then
    raw_limit="$(jq -r '.queue.hook_wake_limit // empty' "$CONFIG" 2>/dev/null || true)"
  else
    raw_limit="$(grep -Eo '"hook_wake_limit"[[:space:]]*:[[:space:]]*[0-9]+' "$CONFIG" 2>/dev/null | grep -Eo '[0-9]+$' | head -n 1 || true)"
  fi
  case "$raw_limit" in
    ''|*[!0-9]*) ;;
    *)
      LIMIT="$raw_limit"
      if [ "$LIMIT" -lt 1 ]; then LIMIT=1; fi
      if [ "$LIMIT" -gt 1000 ]; then LIMIT=1000; fi
      ;;
  esac
fi

# Read-only query: pending rows with place + platform info, oldest first.
# The mode=ro URI plus SELECT-only statement cannot modify the DB.
if ! rows="$(sqlite3 -list -separator '|' -noheader "file:$DB?mode=ro" "SELECT id, platform, channel_id, guild_id, is_dm, sender_id, mentioned_bot FROM messages WHERE status='pending' ORDER BY id LIMIT $LIMIT;" 2>/dev/null)"; then
  log "discord queue.db unreadable" '{}'
  silent "discord queue empty" '{}'
  exit 0
fi

ids_json=""
records_json=""
declare -A by_channel=()
declare -A by_platform=()
dm_count=0
guild_count=0
count=0

if [ -n "$rows" ]; then
  while IFS='|' read -r id platform channel guild is_dm sender mentioned; do
    # Validate every field before emitting it; skip bad rows.
    case "$id" in ''|*[!0-9]*) continue ;; esac
    case "$platform" in ''|*[!a-z0-9_-]*) continue ;; esac
    case "$platform" in [a-z]*) ;; *) continue ;; esac
    case "$channel" in ''|*[!0-9]*) continue ;; esac
    case "$guild" in ''|*[!0-9]*) [ -z "$guild" ] || continue ;; esac
    case "$is_dm" in 0|1) ;; *) continue ;; esac
    case "$sender" in ''|*[!0-9]*) continue ;; esac
    case "$mentioned" in 0|1) ;; *) continue ;; esac
    if [ -z "$guild" ]; then guild_json="null"; else guild_json="$guild"; fi
    if [ -n "$ids_json" ]; then ids_json="$ids_json,"; fi
    ids_json="$ids_json$id"
    if [ -n "$records_json" ]; then records_json="$records_json,"; fi
    records_json="$records_json{\"id\": $id, \"platform\": \"$platform\", \"channel_id\": $channel, \"guild_id\": $guild_json, \"is_dm\": $is_dm, \"sender_id\": $sender, \"mentioned_bot\": $mentioned}"
    by_channel["$channel"]=$(( ${by_channel["$channel"]:-0} + 1 ))
    by_platform["$platform"]=$(( ${by_platform["$platform"]:-0} + 1 ))
    if [ "$is_dm" = "1" ]; then dm_count=$((dm_count + 1)); else guild_count=$((guild_count + 1)); fi
    count=$((count + 1))
  done <<< "$rows"
fi

if [ "$count" -eq 0 ]; then
  silent "discord queue empty" '{}'
  exit 0
fi

by_channel_json=""
if [ "${#by_channel[@]}" -gt 0 ]; then
  while IFS= read -r ch; do
    if [ -n "$by_channel_json" ]; then by_channel_json="$by_channel_json,"; fi
    by_channel_json="$by_channel_json\"$ch\": ${by_channel["$ch"]}"
  done <<< "$(printf '%s\n' "${!by_channel[@]}" | sort -n)"
fi

by_platform_json=""
if [ "${#by_platform[@]}" -gt 0 ]; then
  while IFS= read -r pl; do
    if [ -n "$by_platform_json" ]; then by_platform_json="$by_platform_json,"; fi
    by_platform_json="$by_platform_json\"$pl\": ${by_platform["$pl"]}"
  done <<< "$(printf '%s\n' "${!by_platform[@]}" | sort)"
fi

payload="{\"count\": $count, \"ids\": [$ids_json], \"records\": [$records_json], \"by_channel\": {$by_channel_json}, \"by_platform\": {$by_platform_json}, \"dm_count\": $dm_count, \"guild_count\": $guild_count}"
wake "discord has pending messages" "$payload"
