#!/usr/bin/env python3
"""Local station simulation entry point (thin wrapper).

Usage is identical to ``python3 -m observatory.site_cli``, e.g.::

    python3 examples/site_sim.py init --state-dir /tmp/site1 \
        --center http://127.0.0.1:8000 --site-id site-zero \
        --ra-min 359.99 --ra-max 0.02 --json

The station keeps its own SQLite state under ``--state-dir``; each
invocation is an independent process, so the entry can be restarted freely.
See ``examples/transient_demo.sh`` for the end-to-end merge/split walkthrough.
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from observatory.site_cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
