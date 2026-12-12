# One image for the hub, the workers and the watchdog: Python (standard library) + the Claude Code CLI.
FROM node:24-alpine AS claude
RUN npm install -g --silent @anthropic-ai/claude-code@2.1.319 && \
    cp -L /usr/local/lib/node_modules/@anthropic-ai/claude-code/bin/claude.exe /claude

FROM python:3.13-alpine
# openssh-client-default: the doctor's host actions (agents/doctor_hosts.py; ssh only, no sshd, no scp/sftp).
# Tools workers commonly need; pip and setuptools are removed (unused, and their vendored packages
# fail the Trivy gate). `apk upgrade` pulls Alpine security fixes the base image lags behind on (busybox,
# openssl in 2026-12); SECURITY_REFRESH (CI passes the date) makes the builder's cache redo it daily.
ARG SECURITY_REFRESH=
RUN apk upgrade --no-cache && apk add --no-cache bash git ripgrep curl ca-certificates tzdata openssh-client-default && \
    (python3 -m pip uninstall -y -q pip setuptools wheel 2>/dev/null || true) && \
    rm -rf /usr/local/lib/python3.*/ensurepip /usr/local/lib/python3.*/site-packages/pip* \
           /usr/local/lib/python3.*/site-packages/setuptools* /usr/local/bin/pip* && \
    adduser -D -u 10001 -h /home/agent agent
COPY --from=claude /claude /usr/local/bin/claude
WORKDIR /app
COPY agents/ ./agents/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1 DISABLE_AUTOUPDATER=1 CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 \
    USE_BUILTIN_RIPGREP=0 HOME=/home/agent
USER 10001
EXPOSE 8080
CMD ["python3", "-m", "agents.hub"]
