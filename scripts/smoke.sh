#!/usr/bin/env bash
# End-to-end without a real model: fake claude on PATH, hub with the local (subprocess) launcher.
# message -> Router dispatch -> worker steps -> ready -> Router relay -> outbox.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
tmp=$(mktemp -d)
port=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
export DATA_DIR=$tmp/data LOCAL_WORK=$tmp/work LAUNCHER=local PORT=$port HUB_URL=http://127.0.0.1:$port
export DASHBOARD_TOKEN=smoke-dash WORKER_SECRET=smoke-worker-secret WATCHDOG_TOKEN=smoke-watchdog CLAUDE_BIN=$PWD/tests/fake/claude PYTHONPATH=$PWD
python3 -m agents.hub 2>"$tmp/hub.err" &
pid=$!; disown "$pid"
trap 'kill $pid 2>/dev/null; rm -rf "$tmp"' EXIT
for _ in $(seq 50); do curl -sf "http://127.0.0.1:$port/healthz" >/dev/null && break; sleep 0.1; done
curl -sf -X POST -H "X-Agents-Token: smoke-dash" -H "X-Agents-User: tester" -H "Content-Type: application/json" \
  -d '{"text":"请做一个冒烟测试"}' "http://127.0.0.1:$port/api/messages" >/dev/null
for _ in $(seq 60); do
  out=$(curl -sf -H "X-Agents-Token: smoke-dash" "http://127.0.0.1:$port/api/outbox")
  echo "$out" | grep -q "可以验收" && break; sleep 0.5
done
tasks=$(curl -sf -H "X-Agents-Token: smoke-dash" "http://127.0.0.1:$port/api/tasks")
report=$(curl -sf -H "X-Agents-Token: smoke-dash" "http://127.0.0.1:$port/api/tasks/1/report")
python3 - "$out" "$tasks" "$report" <<'PY'
import json, sys
out, tasks, report = json.loads(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3]
texts = [m["text"] for m in out]
t = tasks[0]
assert "收到，已派给 worker。" in texts, texts
assert "任务完成，可以验收。" in texts, texts          # relayed, tool trace stripped
assert (t["state"], t["status"], t["summary"]) == ("ready", "done", "smoke done"), t
assert report.startswith("# Smoke report"), report
print("smoke OK:", t["title"], "->", t["state"], "|", " / ".join(reversed(texts)))
PY
