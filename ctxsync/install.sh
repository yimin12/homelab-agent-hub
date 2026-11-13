#!/usr/bin/env bash
# Install ctxsync on this host (develop.md 30 in the homelab repo). Usage: ctxsync/install.sh <host> [project-roots]
#   host           mbp | orca01 | orca02
#   project-roots  colon-separated globs of project folders (default ~/project)
# Copies ctxsync.py, model.py and mcp-headers.sh to ~/.local/share/ctxsync, writes ~/.config/ctxsync/env,
# and starts it under launchd (macOS, org.example.ctxsync) or a systemd user unit (Linux, ctxsync.service).
# The token must already be in place: homelab scripts/setup_context_tokens.py --install <host>.
set -euo pipefail
host=${1:?usage: install.sh <host> [project-roots]}
roots=${2:-~/project}
here=$(cd "$(dirname "$0")" && pwd)
dest="$HOME/.local/share/ctxsync"
mkdir -p "$dest" "$HOME/.config/ctxsync"
install -m 0755 "$here/ctxsync.py" "$dest/ctxsync.py"
install -m 0644 "$here/../ctxdb/model.py" "$dest/model.py"
install -m 0755 "$here/mcp-headers.sh" "$dest/mcp-headers.sh"
umask 077
cat > "$HOME/.config/ctxsync/env" <<ENV
CTX_HOST=$host
CTX_URL=https://context.dev.example.com
CTX_PROJECT_ROOTS=$roots
CTX_INTERVAL=60
ENV
py=$(command -v python3)
if [ "$(uname)" = Darwin ]; then
  plist="$HOME/Library/LaunchAgents/org.example.ctxsync.plist"
  cat > "$plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>org.example.ctxsync</string>
  <key>ProgramArguments</key><array><string>$py</string><string>$dest/ctxsync.py</string><string>run</string></array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>30</integer>
  <key>ProcessType</key><string>Background</string>
  <key>LowPriorityIO</key><true/>
  <key>StandardOutPath</key><string>$HOME/Library/Logs/ctxsync.log</string>
  <key>StandardErrorPath</key><string>$HOME/Library/Logs/ctxsync.log</string>
</dict></plist>
PLIST
  launchctl bootout "gui/$(id -u)/org.example.ctxsync" 2>/dev/null || true
  launchctl bootstrap "gui/$(id -u)" "$plist"
  echo "launchd: org.example.ctxsync (log ~/Library/Logs/ctxsync.log)"
else
  mkdir -p "$HOME/.config/systemd/user"
  cat > "$HOME/.config/systemd/user/ctxsync.service" <<UNIT
[Unit]
Description=ctxsync: agent context index sync (homelab develop.md 30)
After=network-online.target

[Service]
ExecStart=$py $dest/ctxsync.py run
Restart=always
RestartSec=30
Nice=10

[Install]
WantedBy=default.target
UNIT
  # Without linger a user unit stops at logout and does not start at boot.
  loginctl show-user "$USER" -p Linger 2>/dev/null | grep -q yes || loginctl enable-linger "$USER" || \
    echo "warning: could not enable linger; run: sudo loginctl enable-linger $USER" >&2
  systemctl --user daemon-reload
  systemctl --user enable --now ctxsync.service
  echo "systemd --user: ctxsync.service (journalctl --user -u ctxsync)"
fi
"$py" "$dest/ctxsync.py" once
