#!/usr/bin/env bash
# install-token.sh — install a Discord Bot Token into bot_token.txt.
#
# Usage:
#   ./install-token.sh <path-to-file-containing-only-the-token> [gateway-home]
#
# The source file must contain exactly one line: the raw Bot Token
# (a leading "Bot " prefix, if present, is stripped before writing).
# The token is copied to <gateway-home>/bot_token.txt with chmod 600,
# the copy is verified (single line, starts with MTU3 — the base64 of
# Twelve's bot id), and the source file is then deleted.
#
# The token value is never printed by this script.
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <token-file> [gateway-home]" >&2
  exit 2
fi

SRC="$1"
HOME_DIR="${2:-${GATEWAY_HOME:-/opt/discord-gateway}}"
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

if [[ "$TOKEN" != MTU3* ]]; then
  echo "error: token does not start with the expected prefix for Twelve's bot id" >&2
  exit 1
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
if ! head -n 1 "$DEST" | grep -q '^MTU3'; then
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
