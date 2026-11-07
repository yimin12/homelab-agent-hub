#!/usr/bin/env bash
# The whole CI, identical locally (pre-push hook) and on Forgejo Actions: unit tests, the end-to-end smoke test
# with a fake model, and (locally, CI_DOCKER=1) the Docker image. Exits non-zero on any failure.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
step() { printf '\n\033[1;35m▶ %s\033[0m\n' "$*"; }

step "unit tests"
python3 -m unittest discover -s tests

step "end-to-end smoke (fake model)"
scripts/smoke.sh

if [ "${CI_DOCKER:-1}" = "1" ] && command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  step "docker image (linux/amd64)"
  docker build -q --platform linux/amd64 -t homelab-agents:ci . >/dev/null
  docker run --rm --platform linux/amd64 homelab-agents:ci claude --version  # the musl binary really runs
fi
step "CI passed"
