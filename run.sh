#!/usr/bin/env bash
# Start the shared observatory backend.
# Configuration via environment:
#   PORT=8000            listening port
#   OBS_HOST=0.0.0.0     bind address
#   OBSERVATORY_DB=...   SQLite path (default: /workspace/observatory.db)
set -euo pipefail
cd "$(dirname "$0")"
exec python3 -I server.py --host "${OBS_HOST:-0.0.0.0}" --port "${PORT:-8000}" "$@"
