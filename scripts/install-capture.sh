#!/usr/bin/env bash
# Schedules the nightly capture and publish on this Mac (launchd). Safe to re-run after pulling new code.
#
# The `ghcn` command is installed as a uv tool (~/.local/bin), and data goes to ~/ghcn-data, both outside
# ~/Desktop and ~/Documents: macOS privacy controls block background jobs from reading those folders.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=io.github.saisubhash9.ghcn-capture
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
DATA="${GHCN_DATA_DIR:-$HOME/ghcn-data}"
case "$DATA" in
  "$HOME/Desktop"*|"$HOME/Documents"*|"$HOME/Downloads"*)
    echo "$DATA is a folder macOS blocks background jobs from; pick another GHCN_DATA_DIR" >&2
    exit 1 ;;
esac

uv tool install --reinstall --quiet .
GHCN="$(uv tool dir --bin)/ghcn"
[[ -x "$GHCN" ]] || { echo "ghcn was not installed at $GHCN" >&2; exit 1; }

mkdir -p "$DATA/logs" "$(dirname "$PLIST")"
sed -e "s|{{GHCN}}|$GHCN|g" -e "s|{{DATA}}|$DATA|g" ops/ghcn-capture.plist.template > "$PLIST"
plutil -lint -s "$PLIST"

launchctl bootout "gui/$(id -u)" "$PLIST" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$PLIST"
# Run it once now, so a problem shows up today rather than at 22:15.
launchctl kickstart "gui/$(id -u)/$LABEL"
echo "Scheduled: $GHCN nightly --data-dir $DATA (capture, then publish), daily at 22:15; started one run now."
echo "Check it in a minute:  $GHCN status --data-dir \"$DATA\"   (log: $DATA/logs/capture.log)"
