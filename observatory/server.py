"""HTTP server entry point: ``python -m observatory`` or ``python server.py``."""
from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from http.server import ThreadingHTTPServer
from typing import Optional

from .api import ApiHandler, error_response, handle_request, json_response
from .engine import ObservatoryService


def build_server(host: str, port: int, db_path: Optional[str],
                 reconcile: bool = False,
                 archive_root: Optional[str] = None) -> tuple[ThreadingHTTPServer, ObservatoryService]:
    service = ObservatoryService(db_path, archive_root=archive_root)
    # State is loaded from SQLite automatically.  We deliberately do NOT
    # regenerate commitments on startup: previously issued (still-future)
    # commitment ids stay valid across a restart.  Stale/missed commitments
    # are reconciled lazily by GET /api/schedule and by every mutating call.
    if reconcile:
        service.startup_reconcile()

    handler = type("BoundApiHandler", (ApiHandler,), {"service": service})

    class _Server(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = True

    httpd = _Server((host, port), handler)
    httpd.observatory_service = service  # type: ignore[attr-defined]
    return httpd, service


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Shared observatory HTTP backend")
    parser.add_argument("--host", default=os.environ.get("OBS_HOST", "0.0.0.0"),
                        help="bind host (default 0.0.0.0 or $OBS_HOST)")
    parser.add_argument("--port", type=int,
                        default=int(os.environ.get("PORT") or os.environ.get("OBS_PORT") or "8000"),
                        help="bind port (default $PORT or 8000)")
    parser.add_argument("--db", default=os.environ.get("OBSERVATORY_DB") or os.environ.get("OBS_DB"),
                        help="SQLite database path")
    parser.add_argument("--archive-root",
                        default=os.environ.get("OBS_ARCHIVE_ROOT"),
                        help="base directory for archive site storage "
                             "(default: <db dir>/archive-sites or $OBS_ARCHIVE_ROOT)")
    parser.add_argument("--replan-on-start", action="store_true",
                        help="force a full replan immediately after loading persisted state")
    args = parser.parse_args(argv)

    httpd, service = build_server(args.host, args.port, args.db,
                                  reconcile=args.replan_on_start,
                                  archive_root=args.archive_root)
    actual_port = httpd.server_address[1]
    print(f"observatory backend v1.3.0 listening on http://{args.host}:{actual_port}",
          flush=True)
    print(f"database: {service.store.db_path}", flush=True)
    print(f"archive root: {service.archives.base_dir}", flush=True)
    print("endpoints: GET /  (catalog), GET /health, GET /openapi.json", flush=True)

    stop = threading.Event()

    def _shutdown(signum, frame):  # noqa: ANN001
        if stop.is_set():
            return
        stop.set()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        httpd.serve_forever(poll_interval=0.2)
    finally:
        httpd.server_close()
        service.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
