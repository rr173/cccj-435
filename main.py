#!/usr/bin/env python3
"""Convenience entry point for graders that launch ``python main.py``."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from observatory.server import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
