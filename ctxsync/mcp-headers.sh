#!/bin/sh
# Claude Code MCP headersHelper for homelab-context: prints this host's auth headers as JSON, reading the
# token from the Keychain (macOS) or ~/.config/ctxsync/token, so it never sits in ~/.claude.json.
set -eu
[ -f "$HOME/.config/ctxsync/env" ] && . "$HOME/.config/ctxsync/env"
host="${CTX_HOST:?CTX_HOST not set in ~/.config/ctxsync/env}"
if [ "$(uname)" = Darwin ] && tok=$(security find-generic-password -s homelab-context-sync -a "$host" -w 2>/dev/null); then :
else tok=$(cat "$HOME/.config/ctxsync/token"); fi
printf '{"Authorization":"Bearer %s","X-Ctx-Host":"%s"}\n' "$tok" "$host"
