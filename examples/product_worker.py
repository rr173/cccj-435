#!/usr/bin/env python3
"""Local data-product worker entry point (thin wrapper).

Usage is identical to ``python3 -m observatory.product_cli``, e.g.::

    python3 examples/product_worker.py init --state-dir /tmp/w1 \\
        --center http://127.0.0.1:8000
    python3 examples/product_worker.py work --state-dir /tmp/w1 --json

The worker keeps its own SQLite state under ``--state-dir``; each invocation
is an independent process, so it can be killed and restarted freely.
See ``examples/calibration_demo.sh`` for the end-to-end reproducible-product
walkthrough (two raw shutters, a calibration-frame revision, idempotent
re-submits, archive damage recovery and a center restart).
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from observatory.product_cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
