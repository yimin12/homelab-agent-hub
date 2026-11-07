#!/usr/bin/env bash
# Claude reviews the change between two commits and gives a verdict. Used by the pre-push hook
# with your local Claude login (it does not run on GitHub). Read-only tools.
# Exit 0 = approved, 1 = blocked or no verdict.  Usage: scripts/review.sh <base> [<head>]
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
head=${2:-HEAD}
base=${1:-}
if [ -z "$base" ] || [ "$base" = "0000000000000000000000000000000000000000" ] || ! git cat-file -e "$base^{commit}" 2>/dev/null; then
  base=$(git hash-object -t tree /dev/null)  # first push: review everything
fi
exclude=(':!deploy/kustomization.yaml')
stat=$(git diff --stat "$base" "$head" -- . "${exclude[@]}")
if [ -z "$stat" ]; then echo "VERDICT: APPROVE (nothing to review)"; exit 0; fi
# head closes the pipe early on a big diff; that SIGPIPE must not abort the script (pipefail).
diff=$(git diff "$base" "$head" -- . "${exclude[@]}" | head -c 180000 || true)

prompt=$(cat <<'P'
You are the code reviewer for homelab-agents (Python standard library; a hub that runs the Router,
state store and Slack adapter, one Kubernetes Job per task as the worker, a watchdog CronJob; all model
calls go through the Claude Code CLI). The diff to review is on stdin; read any file in the repository
for context. Review for:
- correctness bugs (lost or duplicated events, task state machine errors, crashes in the hub loop)
- security: token checks on every API path, prompt-injection boundaries (third-party text must stay
  wrapped as <untrusted>), worker isolation in the Job spec, secrets in code or logs
- things that break the build, the tests or deployment
Style nits never block. Write a short review in Chinese: findings with file:line, most severe first.
The last line must be exactly one of:
VERDICT: APPROVE
VERDICT: BLOCK
Block only for real bugs, security problems or a broken build.
P
)
out=$(printf '%s\n\nFiles changed:\n%s\n\nDiff (may be truncated):\n%s\n' "$prompt" "$stat" "$diff" |
  claude -p "Review the change described on stdin." --allowedTools "Read,Grep,Glob" --output-format text)
printf '%s\n' "$out"
verdict=$(printf '%s\n' "$out" | grep -E '^VERDICT: (APPROVE|BLOCK)$' | tail -1 || true)
[ "$verdict" = "VERDICT: APPROVE" ]
