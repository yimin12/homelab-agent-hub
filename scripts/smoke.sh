#!/usr/bin/env bash
# End-to-end without a real model: fake claude on PATH, hub with the local (subprocess) launcher, and the
# real Mac executor daemon (mac-executor/executor.py) against a throwaway Obsidian vault.
# message -> Router dispatch -> worker asks the Mac for a note -> job waits (executor offline) ->
# executor comes up, claims, runs obsidian_read, posts the result -> worker continues -> ready ->
# Router relay -> outbox.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
tmp=$(mktemp -d)
port=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')
export DATA_DIR=$tmp/data LOCAL_WORK=$tmp/work LAUNCHER=local PORT=$port HUB_URL=http://127.0.0.1:$port
export DASHBOARD_TOKEN=smoke-dash WORKER_SECRET=smoke-worker-secret WATCHDOG_TOKEN=smoke-watchdog
export EXECUTOR_TOKEN=smoke-executor CLAUDE_BIN=$PWD/tests/fake/claude PYTHONPATH=$PWD WORKER_POLL_SECONDS=1
mkdir -p "$tmp/vaults/Smoke/.obsidian" "$tmp/vaults/Smoke/notes"
echo "smoke vault content" > "$tmp/vaults/Smoke/notes/a.md"
python3 -m agents.hub 2>"$tmp/hub.err" &
pid=$!; disown "$pid"
epid=
trap 'kill $pid $epid 2>/dev/null; rm -rf "$tmp"' EXIT
for _ in $(seq 50); do curl -sf "http://127.0.0.1:$port/healthz" >/dev/null && break; sleep 0.1; done
api() { curl -sf -H "X-Agents-Token: smoke-dash" "http://127.0.0.1:$port/api/$1"; }
curl -sf -X POST -H "X-Agents-Token: smoke-dash" -H "X-Agents-User: tester" -H "Content-Type: application/json" \
  -d '{"text":"请做一个冒烟测试"}' "http://127.0.0.1:$port/api/messages" >/dev/null
# The Mac is "offline": the job must be queued and wait.
# Wait for the exec job itself: a task also turns "queued" first, and a grep for that line let the check
# below run before the job existed (CI run 45, 2026-12-11).
queued_job='import json,sys; j=json.load(sys.stdin)["exec_jobs"]; assert j and j[0]["status"]=="queued", j'
for _ in $(seq 60); do api snapshot | python3 -c "$queued_job" 2>/dev/null && break; sleep 0.5; done
api snapshot | python3 -c "$queued_job"
AGENTS_HUB=http://127.0.0.1:$port OBSIDIAN_ROOT=$tmp/vaults EXECUTOR_STATE=$tmp/executor \
  python3 mac-executor/executor.py >"$tmp/executor.log" 2>&1 &
epid=$!; disown "$epid"
for _ in $(seq 120); do
  out=$(api outbox)
  echo "$out" | grep -q "可以验收" && break; sleep 0.5
done
tasks=$(api tasks); report=$(api tasks/1/report); snap=$(api snapshot)
python3 - "$out" "$tasks" "$report" "$snap" <<'PY'
import json, sys
out, tasks, report, snap = json.loads(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3], json.loads(sys.argv[4])
texts = [m["text"] for m in out]
t = tasks[0]
assert "收到，已派给 worker。" in texts, texts
assert "任务完成，可以验收。" in texts, texts          # relayed, tool trace stripped
assert (t["state"], t["status"], t["summary"]) == ("ready", "done", "smoke done"), t
assert report.startswith("# Smoke report"), report
job = snap["exec_jobs"][0]
assert (job["status"], job["capability"], job["task_id"]) == ("done", "obsidian_read", 1), job
assert snap["executors"][0]["online"] and snap["executors"][0]["name"] == "mac", snap["executors"]
print("smoke OK:", t["title"], "->", t["state"], "| mac job", job["id"], job["status"], "|", " / ".join(reversed(texts)))
PY
