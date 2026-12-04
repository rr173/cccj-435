"""WSGI entry point: ``app`` is the WSGI application."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from observatory.wsgi import application  # noqa: E402

app = application
