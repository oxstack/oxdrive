#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_DIR="${XDG_BIN_HOME:-$HOME/.local/bin}"
DATA_DIR="${XDG_DATA_HOME:-$HOME/.local/share}"
APP_DIR="$DATA_DIR/applications"
ICON_DIR="$DATA_DIR/icons/hicolor/scalable/apps"

echo "==> Building oxdrive, oxdrive-daemon, and oxdrive-ui (release)..."
cargo build --release --manifest-path "$REPO_DIR/Cargo.toml" \
  -p oxdrive-cli -p oxdrive-daemon -p oxdrive-ui

echo "==> Installing binaries to $BIN_DIR..."
mkdir -p "$BIN_DIR" "$APP_DIR" "$ICON_DIR"
install -m 755 "$REPO_DIR/target/release/oxdrive" "$BIN_DIR/oxdrive"
install -m 755 "$REPO_DIR/target/release/oxdrive-daemon" "$BIN_DIR/oxdrive-daemon"
install -m 755 "$REPO_DIR/target/release/oxdrive-ui" "$BIN_DIR/oxdrive-ui"

echo "==> Installing desktop entry and OXDrive icon..."
install -m 644 "$REPO_DIR/packaging/dev.oxstack.oxdrive.desktop" "$APP_DIR/dev.oxstack.oxdrive.desktop"
install -m 644 "$REPO_DIR/packaging/dev.oxstack.oxdrive.svg" "$ICON_DIR/dev.oxstack.oxdrive.svg"

if command -v update-desktop-database >/dev/null 2>&1; then
  update-desktop-database "$APP_DIR" >/dev/null 2>&1 || true
fi
if command -v gtk-update-icon-cache >/dev/null 2>&1; then
  gtk-update-icon-cache -q -t -f "$DATA_DIR/icons/hicolor" >/dev/null 2>&1 || true
fi

if [[ "${1:-}" == "--enable-service" ]]; then
  echo "==> Installing and enabling systemd --user service..."
  "$BIN_DIR/oxdrive" daemon install
fi

cat <<'EOF'

Installed OXDrive!
  - Launch the desktop app from your app launcher ("OXDrive") or run: oxdrive-ui
  - Optional Waybar / Omarchy bar widget command:
      "exec": "oxdrive status --bar", "return-type": "json", "interval": 5, "on-click": "oxdrive-ui"
EOF
