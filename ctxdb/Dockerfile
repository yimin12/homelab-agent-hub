# context-api (develop.md 30): Python + fastembed (ONNX, CPU) + psycopg. Debian slim, because onnxruntime
# has no musl wheels. The embedding model is downloaded at build time, so the pod needs no internet.
FROM python:3.13-slim AS build
COPY ctxdb/requirements.txt /tmp/req.txt
RUN python3 -m venv /venv && /venv/bin/pip install -q --no-cache-dir -r /tmp/req.txt && \
    /venv/bin/python -c "from fastembed import TextEmbedding; \
TextEmbedding('sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2', cache_dir='/models')" && \
    chmod -R a+rX /models && \
    (/venv/bin/pip uninstall -y -q pip setuptools wheel 2>/dev/null || true)

FROM python:3.13-slim
# Debian security updates (the base image lags; Trivy gates fixable HIGH/CRITICAL, e.g. zlib1g in 2026-11).
# SECURITY_REFRESH (CI passes the date): otherwise the builder's cache keeps an old upgrade layer.
ARG SECURITY_REFRESH=
RUN apt-get update -qq && apt-get upgrade -y -qq --no-install-recommends && rm -rf /var/lib/apt/lists/* && \
    (python3 -m pip uninstall -y -q pip setuptools wheel 2>/dev/null || true) && \
    rm -rf /usr/local/lib/python3.*/ensurepip /usr/local/bin/pip* && \
    useradd -u 10001 -M -d /nonexistent ctx
COPY --from=build /venv /venv
COPY --from=build /models /models
WORKDIR /app
COPY ctxdb/ ./ctxdb/
# The deployed homelab-agents system prompts (same commit) are indexed read-only as host "cluster".
COPY agents/ ./agents/
ENV PATH=/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 CTX_MODEL_DIR=/models HF_HUB_OFFLINE=1 \
    CTX_PROMPTS_DIR=/app/agents
USER 10001
EXPOSE 8080
CMD ["python3", "-m", "ctxdb.server"]
