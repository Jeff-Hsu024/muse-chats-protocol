#!/usr/bin/env bash
# install-token.sh — install a Discord Bot Token into bot_token.txt.
#
# Usage:
#   ./install-token.sh <path-to-file-containing-only-the-token> [gateway-home]
#
# The source file must contain exactly one line: the raw Bot Token
# (a leading "Bot " prefix, if present, is stripped before writing).
# The token is copied to <gateway-home>/bot_token.txt with chmod 600,
# verified, and the source file is then deleted.
#
# The token's first segment is the base64 of the bot id, so the
# script verifies it against the bot_id in <gateway-home>/config.json
# when that file exists (python3, then jq, then a grep fallback —
# the same chain the wake hook uses). With no config.json to check
# against, it falls back to a structural check (three dot-separated
# segments) and warns that the bot id could not be verified. The
# check is per-setup: no bot id is ever hardcoded here.
#
# The gateway home defaults to $GATEWAY_HOME / $BRIDGE_HOME; when
# neither is set and no argument is given, the script refuses to
# guess and exits 2.
#
# The token value is never printed by this script.
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <token-file> [gateway-home]" >&2
  exit 2
fi

SRC="$1"
HOME_DIR="${2:-${GATEWAY_HOME:-${BRIDGE_HOME:-}}}"
if [[ -z "$HOME_DIR" ]]; then
  echo "error: gateway home not given: pass it as the second argument or set GATEWAY_HOME to the directory holding config.json" >&2
  exit 2
fi
DEST="$HOME_DIR/bot_token.txt"

if [[ ! -f "$SRC" ]]; then
  echo "error: source file not found: $SRC" >&2
  exit 1
fi

# Read exactly one non-empty line; refuse multi-line or empty input.
mapfile -t LINES < "$SRC"
if [[ ${#LINES[@]} -ne 1 || -z "${LINES[0]}" ]]; then
  echo "error: source file must contain exactly one non-empty line" >&2
  exit 1
fi

TOKEN="${LINES[0]}"
# Strip a leading "Bot " prefix, like OpenClaw does on read.
TOKEN="${TOKEN#Bot }"
TOKEN="${TOKEN#bot }"

# Expected first segment of the token: base64url (no padding) of the
# bot id, from <gateway-home>/config.json when it exists.
EXPECTED_PREFIX=""
if [[ -r "$HOME_DIR/config.json" ]]; then
  BOT_ID=""
  if command -v python3 >/dev/null 2>&1; then
    BOT_ID="$(python3 -c 'import json,sys
try:
    v = json.load(open(sys.argv[1])).get("bot_id")
    print(v if isinstance(v, (str, int)) and not isinstance(v, bool) else "")
except Exception:
    print("")' "$HOME_DIR/config.json" 2>/dev/null || true)"
  elif command -v jq >/dev/null 2>&1; then
    BOT_ID="$(jq -r '.bot_id // empty' "$HOME_DIR/config.json" 2>/dev/null || true)"
  else
    BOT_ID="$(grep -Eo '"bot_id"[[:space:]]*:[[:space:]]*"?[0-9]+' "$HOME_DIR/config.json" 2>/dev/null | grep -Eo '[0-9]+$' | head -n 1 || true)"
  fi
  case "$BOT_ID" in
    ''|*[!0-9]*) ;;
    *)
      EXPECTED_PREFIX="$(printf '%s' "$BOT_ID" | base64 -w0 2>/dev/null | tr -d '=' | tr '+/' '-_' || true)"
      ;;
  esac
fi

FIRST_SEGMENT="${TOKEN%%.*}"
if [[ -n "$EXPECTED_PREFIX" ]]; then
  if [[ "$FIRST_SEGMENT" != "$EXPECTED_PREFIX" ]]; then
    echo "error: token does not match the bot_id in $HOME_DIR/config.json (first segment is not the base64 of that bot id)" >&2
    exit 1
  fi
else
  if [[ "$TOKEN" != *.*.* ]] || [[ "$FIRST_SEGMENT" =~ [^A-Za-z0-9_-] ]] || [[ ${#FIRST_SEGMENT} -lt 10 ]]; then
    echo "error: token does not look like a Discord bot token (expected three dot-separated segments)" >&2
    exit 1
  fi
  echo "warning: no bot_id in $HOME_DIR/config.json to verify the token against; installed on structural check only" >&2
fi

mkdir -p "$HOME_DIR"
printf '%s' "$TOKEN" > "$DEST.tmp"
chmod 600 "$DEST.tmp"
mv "$DEST.tmp" "$DEST"

# Verify the installed file: one line, correct prefix, mode 600.
INSTALLED_MODE="$(stat -c %a "$DEST")"
if [[ "$INSTALLED_MODE" != "600" ]]; then
  echo "error: installed bot_token.txt is not mode 600" >&2
  exit 1
fi
if [[ -n "$EXPECTED_PREFIX" ]] && ! head -n 1 "$DEST" | grep -q "^${EXPECTED_PREFIX}"; then
  echo "error: installed bot_token.txt does not start with the expected prefix" >&2
  exit 1
fi
if [[ "$(wc -l < "$DEST")" -gt 1 ]]; then
  echo "error: installed bot_token.txt is not a single line" >&2
  exit 1
fi

# Delete the source file now that the token is installed.
rm -f -- "$SRC"
echo "installed bot_token.txt in $HOME_DIR (mode 600); source file deleted"
