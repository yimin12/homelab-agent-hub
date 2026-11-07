#!/usr/bin/env bash
# Install (or update) the Mac executor as a launchd agent of the current user. Safe to re-run.
#   1. python3 ~/project/homelab/scripts/setup_agents_executor_keychain.py   (token: Vault -> Keychain)
#   2. mac-executor/install.sh
# Uninstall: launchctl bootout gui/$(id -u)/org.example.homelab-agents-executor; rm ~/Library/LaunchAgents/org.example.homelab-agents-executor.plist
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
label=org.example.homelab-agents-executor
plist=$HOME/Library/LaunchAgents/$label.plist
python=$(python3 -c "import sys; print(sys.executable)")  # the real interpreter, not a pyenv shim
security find-generic-password -s homelab-agents-executor -a executor >/dev/null 2>&1 || {
  echo "token missing: run ~/project/homelab/scripts/setup_agents_executor_keychain.py first" >&2; exit 1; }
(cd "$here/render" && npm ci --silent --no-audit --no-fund)
mkdir -p "$HOME/Library/LaunchAgents" "$HOME/Library/Logs" "$HOME/agents-work"
# launchd has a bare PATH: give it the directories of node and claude as this shell finds them (nvm).
for tool in node claude; do command -v $tool >/dev/null || { echo "$tool not found on PATH" >&2; exit 1; }; done
launch_path="$(dirname "$(command -v node)"):$(dirname "$(command -v claude)"):$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
sed -e "s|__PYTHON__|$python|" -e "s|__EXECUTOR__|$here/executor.py|" -e "s|__HOME__|$HOME|g" -e "s|__PATH__|$launch_path|" \
  "$here/$label.plist" > "$plist"
plutil -lint "$plist" >/dev/null
"$python" "$here/executor.py" --check   # token and hub reachable (prints the hub's answer, no secrets)
launchctl bootout "gui/$(id -u)/$label" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$plist"
echo "installed: $label (log: ~/Library/Logs/homelab-agents-executor.log)"
