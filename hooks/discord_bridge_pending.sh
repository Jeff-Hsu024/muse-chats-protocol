#!/usr/bin/env bash
# Wake hook — pure bash program, no agent turn when empty.
#
# Reads the queue SQLite DB read-only and wakes Muse only when there
# are pending messages. No HTTP, no bridge token, no claim, and never
# writes to the queue (no --compact, no UPDATE/DELETE). The only
# files the hook writes are its own small state files under
# ~/hooks/state (gateway supervisor bookkeeping and the channel
# cooldown below) — never in the gateway home, never in the DB.
# A missing, unreadable, or corrupt queue.db is silent, never an
# error wake. HATCH_HOOK_DRY_RUN=1 never writes state and reports
# the unfiltered pending set.
#
# Wake payload carries place + platform info so the worker knows
# where each message is without a second lookup:
#   {"count": N, "ids": [...],
#    "records": [{"id": N, "platform": "discord"|"telegram"|...,
#                 "channel_id": "1354…", "guild_id": "1354…"|null,
#                 "is_dm": 0|1, "sender_id": "6070…", "mentioned_bot": 0|1}, ...],
#    "by_channel": {"<channel_id>": count, ...},
#    "by_platform": {"<platform>": count, ...},
#    "dm_count": N, "guild_count": N}
# Platform-native ids (channel_id, guild_id, sender_id,
# cooldown_channels) are JSON STRINGS — Discord snowflakes exceed
# the JS safe integer, so a bare JSON number would round on
# JSON.parse and could target the wrong channel. Local SQLite
# record ids (`id`, `ids`) and counts stay numeric. Compatibility
# note: consumers must read these fields as strings (never
# Number()); before this change they were bare numbers.
# All ids are validated as digit strings (or null for guild_id on
# DMs) before emission, and every platform is a safe lowercase
# token ([a-z][a-z0-9_-]*); any row failing validation is skipped,
# never emitted. The per-wake row limit comes from config.json
# `queue.hook_wake_limit` (default 100, clamped 1-1000). Config
# reads are limited to that number, the cooldown seconds and the
# owner id below — the bridge token is never read.
#
# Channel cooldown (proposal item 4, Phase 2): all pending rows of
# one channel already ride in a single wake payload, so repeat
# wakes for the SAME unclaimed rows are pure noise. After a wake
# includes a guild channel, that channel is not woken again for
# `queue.hook_cooldown_secs` (default 120, clamped 0-3600, 0 = off)
# while every pending row in it was already in the earlier wake —
# a NEWER pending row breaks the cooldown immediately. DM channels
# are exempt (a DM is addressed to the bot by definition), and so
# is any channel holding a pending message from the owner
# (config.json `owner_user_id`, a public snowflake). Suppressed
# channels are named in the wake payload as `cooldown_channels`
# when other channels still wake. See docs/wake-behavior.md.
#
# Hook protocol: source "$HATCH_HOOK_RUNTIME", then exactly one
# terminal silent/wake call per run (log calls are not terminal).
# When the script is run by hand (no hook runtime), plain-printing
# stubs let it be tested outside the runtime: silent/wake/log just
# print one line each instead of waking anyone.
set -euo pipefail
if [ -n "${HATCH_HOOK_RUNTIME:-}" ]; then
  # shellcheck source=/dev/null
  source "$HATCH_HOOK_RUNTIME"
else
  silent() { printf 'HOOK_SILENT|%s|%s\n' "$1" "$2"; }
  wake() { printf 'HOOK_WAKE|%s|%s\n' "$1" "$2"; }
  log() { printf 'HOOK_LOG|%s|%s\n' "$1" "$2" >&2; }
fi

# Gateway home: GATEWAY_HOME / BRIDGE_HOME first, else a one-line
# file next to this script (discord_bridge_pending.home) holding
# the gateway-home path — written once at setup. There is no
# portable built-in default: the home is per-setup (the directory
# holding queue.db + config.json). When neither is set, the hook
# says so clearly and stays silent instead of guessing a path
# that belongs to someone else's setup.
GATEWAY_HOME="${GATEWAY_HOME:-${BRIDGE_HOME:-}}"
if [ -z "$GATEWAY_HOME" ]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  if [ -r "$SCRIPT_DIR/discord_bridge_pending.home" ]; then
    GATEWAY_HOME="$(head -n 1 "$SCRIPT_DIR/discord_bridge_pending.home" 2>/dev/null | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' || true)"
  fi
fi
if [ -z "$GATEWAY_HOME" ]; then
  log "GATEWAY_HOME is not set and no discord_bridge_pending.home file sits next to this script; set GATEWAY_HOME to the directory holding queue.db + config.json" '{}'
  silent "discord gateway home not configured" '{}'
  exit 0
fi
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
# A dry run writes no state at all (header promise above), so the
# state dir is only created for live runs.
if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
  mkdir -p "$SUPERVISOR_STATE" 2>/dev/null || true
fi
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
  # A dry run never adopts: writing the pidfile is state, and a
  # dry run writes nothing.
  local found=""
  found="$(pgrep -f "node $GATEWAY_HOME/src/app/server.mjs" 2>/dev/null | head -n 1 || true)"
  if [ -n "$found" ] && [ -d "/proc/$found" ]; then
    if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
      echo "$found" > "$GATEWAY_HOME/gateway.pid" 2>/dev/null || true
    fi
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
        if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
          echo "$p" > "$GATEWAY_HOME/gateway.pid" 2>/dev/null || true
        fi
        return 0
        ;;
    esac
  done
  return 1
}

if gateway_running; then
  # Observed alive: any earlier failed-start streak is over.
  # Live runs only — a dry run writes nothing — and only reset
  # the streak when it is actually non-zero, so a healthy
  # gateway does not rewrite the file on every 5s poll. (An
  # absent file already means a zero streak, so nothing is
  # created for it.)
  if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
    cur="$(cat "$FAILURES" 2>/dev/null || true)"
    case "$cur" in
      0|"") ;;
      *) echo 0 > "$FAILURES" 2>/dev/null || true ;;
    esac
  fi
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

# Cooldown seconds + owner id from the same config file, extracted
# with the same python3 / jq / grep fallback chain as LIMIT above.
# cooldown: queue.hook_cooldown_secs, default 120, clamped 0-3600
# (0 disables the cooldown). owner: owner_user_id (digits only).
COOLDOWN=120
OWNER_ID=""
if [ -r "$CONFIG" ]; then
  raw_cool=""
  raw_owner=""
  if command -v python3 >/dev/null 2>&1; then
    raw_cool="$(python3 -c 'import json,sys
try:
    v = json.load(open(sys.argv[1])).get("queue", {}).get("hook_cooldown_secs")
    print(v if isinstance(v, int) and not isinstance(v, bool) else "")
except Exception:
    print("")' "$CONFIG" 2>/dev/null || true)"
    raw_owner="$(python3 -c 'import json,sys
try:
    v = json.load(open(sys.argv[1])).get("owner_user_id")
    print(v if isinstance(v, (str, int)) and not isinstance(v, bool) else "")
except Exception:
    print("")' "$CONFIG" 2>/dev/null || true)"
  elif command -v jq >/dev/null 2>&1; then
    raw_cool="$(jq -r '.queue.hook_cooldown_secs // empty' "$CONFIG" 2>/dev/null || true)"
    raw_owner="$(jq -r '.owner_user_id // empty' "$CONFIG" 2>/dev/null || true)"
  else
    raw_cool="$(grep -Eo '"hook_cooldown_secs"[[:space:]]*:[[:space:]]*[0-9]+' "$CONFIG" 2>/dev/null | grep -Eo '[0-9]+$' | head -n 1 || true)"
    raw_owner="$(grep -Eo '"owner_user_id"[[:space:]]*:[[:space:]]*"?[0-9]+' "$CONFIG" 2>/dev/null | grep -Eo '[0-9]+$' | head -n 1 || true)"
  fi
  case "$raw_cool" in
    ''|*[!0-9]*) ;;
    *) COOLDOWN="$raw_cool"; if [ "$COOLDOWN" -gt 3600 ]; then COOLDOWN=3600; fi ;;
  esac
  case "$raw_owner" in
    ''|*[!0-9]*) ;;
    *) OWNER_ID="$raw_owner" ;;
  esac
fi

# Cooldown state: one small file per (gateway home, channel) in the
# hook state dir — keyed by a checksum of the gateway-home path so
# different homes never share cooldowns. Content: "<epoch> <max_id>"
# of the last wake that included the channel.
COOLDOWN_DIR="${TWELVE_HOOK_STATE_DIR:-$HOME/hooks/state/discord-bridge-cooldown}/$(printf '%s' "$GATEWAY_HOME" | cksum | cut -d' ' -f1)"

# Read-only query: pending rows with place + platform info, oldest first.
# The mode=ro URI plus SELECT-only statement cannot modify the DB.
if ! rows="$(sqlite3 -list -separator '|' -noheader "file:$DB?mode=ro" "SELECT id, platform, channel_id, guild_id, is_dm, sender_id, mentioned_bot FROM messages WHERE status='pending' ORDER BY id LIMIT $LIMIT;" 2>/dev/null)"; then
  log "discord queue.db unreadable" '{}'
  silent "discord queue empty" '{}'
  exit 0
fi

# Pass 1: validate rows, keep the JSON fragments, and aggregate
# per channel (max pending id, has-DM, has-owner) for the cooldown
# decision below.
declare -a row_ids=() row_frags=() row_chans=() row_plats=() row_dms=()
declare -A chan_max=() chan_dm=() chan_owner=()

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
    if [ -z "$guild" ]; then guild_json="null"; else guild_json="\"$guild\""; fi
    row_ids+=("$id")
    row_frags+=("{\"id\": $id, \"platform\": \"$platform\", \"channel_id\": \"$channel\", \"guild_id\": $guild_json, \"is_dm\": $is_dm, \"sender_id\": \"$sender\", \"mentioned_bot\": $mentioned}")
    row_chans+=("$channel")
    row_plats+=("$platform")
    row_dms+=("$is_dm")
    cur_max="${chan_max[$channel]:-0}"
    if [ "$id" -gt "$cur_max" ]; then chan_max["$channel"]="$id"; fi
    if [ "$is_dm" = "1" ]; then chan_dm["$channel"]=1; fi
    if [ -n "$OWNER_ID" ] && [ "$sender" = "$OWNER_ID" ]; then chan_owner["$channel"]=1; fi
  done <<< "$rows"
fi

# Cooldown decision (item 4): a guild channel whose pending rows
# were ALL already in a wake less than COOLDOWN seconds ago is
# suppressed — the worker was already told; re-waking adds nothing.
# A newer pending id, a DM row, or an owner row in the channel all
# defeat the suppression. Dry runs never suppress (they report the
# unfiltered set, like they never start the gateway).
declare -A cooled=()
cooled_list=""
now_s=""
if [ "$COOLDOWN" -gt 0 ] && [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ] && [ "${#chan_max[@]}" -gt 0 ]; then
  now_s="$(date +%s)"
  for ch in "${!chan_max[@]}"; do
    [ "${chan_dm[$ch]:-0}" = "1" ] && continue
    [ "${chan_owner[$ch]:-0}" = "1" ] && continue
    state_file="$COOLDOWN_DIR/$ch"
    [ -r "$state_file" ] || continue
    last_ts=""; last_max=""
    read -r last_ts last_max < "$state_file" || continue
    case "$last_ts" in ''|*[!0-9]*) continue ;; esac
    case "$last_max" in ''|*[!0-9]*) continue ;; esac
    if [ $((now_s - last_ts)) -lt "$COOLDOWN" ] && [ "${chan_max[$ch]}" -le "$last_max" ]; then
      cooled["$ch"]=1
      cooled_list="$cooled_list $ch"
    fi
  done
fi

# Pass 2: build the payload from the rows that survive the cooldown.
ids_json=""
records_json=""
declare -A by_channel=()
declare -A by_platform=()
declare -A woken_chan=()
dm_count=0
guild_count=0
count=0

for i in "${!row_ids[@]}"; do
  ch="${row_chans[$i]}"
  [ "${cooled[$ch]:-0}" = "1" ] && continue
  if [ -n "$ids_json" ]; then ids_json="$ids_json,"; fi
  ids_json="$ids_json${row_ids[$i]}"
  if [ -n "$records_json" ]; then records_json="$records_json,"; fi
  records_json="$records_json${row_frags[$i]}"
  by_channel["$ch"]=$(( ${by_channel["$ch"]:-0} + 1 ))
  by_platform["${row_plats[$i]}"]=$(( ${by_platform["${row_plats[$i]}"]:-0} + 1 ))
  if [ "${row_dms[$i]}" = "1" ]; then
    dm_count=$((dm_count + 1))
  else
    guild_count=$((guild_count + 1))
    woken_chan["$ch"]=1
  fi
  count=$((count + 1))
done

if [ "$count" -eq 0 ]; then
  if [ -n "$cooled_list" ]; then
    log "discord pending suppressed by channel cooldown" '{}'
    silent "discord pending in cooldown" '{}'
  else
    silent "discord queue empty" '{}'
  fi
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

cooled_json=""
if [ -n "$cooled_list" ]; then
  cooled_arr=""
  for c in $cooled_list; do
    if [ -n "$cooled_arr" ]; then cooled_arr="$cooled_arr,"; fi
    cooled_arr="$cooled_arr\"$c\""
  done
  cooled_json=", \"cooldown_channels\": [$cooled_arr]"
fi

payload="{\"count\": $count, \"ids\": [$ids_json], \"records\": [$records_json], \"by_channel\": {$by_channel_json}, \"by_platform\": {$by_platform_json}, \"dm_count\": $dm_count, \"guild_count\": $guild_count$cooled_json}"

# Record this wake for the cooldown before handing over: each
# woken guild channel cools down from now, up to the max pending
# id this wake carried. Live runs only — a dry run writes nothing.
if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ] && [ "$COOLDOWN" -gt 0 ] && [ "${#woken_chan[@]}" -gt 0 ]; then
  [ -n "$now_s" ] || now_s="$(date +%s)"
  mkdir -p "$COOLDOWN_DIR" 2>/dev/null || true
  for ch in "${!woken_chan[@]}"; do
    printf '%s %s\n' "$now_s" "${chan_max[$ch]}" > "$COOLDOWN_DIR/$ch" 2>/dev/null || true
  done
fi

wake "discord has pending messages" "$payload"
