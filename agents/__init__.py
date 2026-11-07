"""homelab-agents: the Super-agent design (DeepSeek Harness, validated in research report 02) on k3s.

Router (hub, always on) talks to people and dispatches; one Kubernetes Job per task does the work;
a Watchdog CronJob audits progress. All durable state is in one SQLite file owned by the hub.
"""
