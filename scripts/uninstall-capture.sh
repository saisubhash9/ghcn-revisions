#!/usr/bin/env bash
# Stops the daily capture. Keeps the data in ~/ghcn-data.
set -euo pipefail
PLIST="$HOME/Library/LaunchAgents/io.github.saisubhash9.ghcn-capture.plist"
launchctl bootout "gui/$(id -u)" "$PLIST" 2>/dev/null || true
rm -f "$PLIST"
uv tool uninstall ghcn-revisions 2>/dev/null || true
echo "Daily capture removed. Data kept in ${GHCN_DATA_DIR:-$HOME/ghcn-data}."
