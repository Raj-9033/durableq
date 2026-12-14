#!/bin/sh
# Render (free web service): migrate (adopts an Alembic-era schema), then serve the API with the worker and scheduler
# embedded in the same process (EMBEDDED_WORKER_CONCURRENCY, set in render.yaml).
set -e
python -m durableq.migrate
# Trust X-Forwarded-For from Render's proxy so the per-IP demo limit sees client IPs
# (the global demo cap still protects against spoofed headers).
exec uvicorn api.main:app --host 0.0.0.0 --port "${PORT:-10000}" \
    --proxy-headers --forwarded-allow-ips='*'
