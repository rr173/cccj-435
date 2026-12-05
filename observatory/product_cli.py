"""Command-line entry for the independently restartable product worker.

Each invocation is a fresh process opening the same ``--state-dir`` SQLite
state, so the worker can be killed and restarted freely.  All center
communication is synchronous; ``link offline`` (or ``WORKER_LINK=offline``)
simulates a disconnected worker.

Examples
--------
    python3 -m observatory.product_cli init --state-dir /tmp/w1 \
        --center http://127.0.0.1:8000
    python3 -m observatory.product_cli work --state-dir /tmp/w1 --json
    python3 -m observatory.product_cli work --state-dir /tmp/w1 --max-jobs 1
    python3 -m observatory.product_cli loop --state-dir /tmp/w1 --max-seconds 5
    python3 -m observatory.product_cli link --state-dir /tmp/w1 offline
    python3 -m observatory.product_cli runs --state-dir /tmp/w1
    python3 -m observatory.product_cli status --state-dir /tmp/w1
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Optional

from .product_worker import (ProductWorker, WorkerLinkOffline,
                             WorkerRemoteError)


def _emit(payload: Any, as_json: bool, human: Optional[str] = None) -> int:
    if as_json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        return 0
    print(human if human is not None else json.dumps(
        payload, ensure_ascii=False, indent=2, default=str))
    return 0


def _fail(code: str, message: str, as_json: bool, status: int = 5) -> int:
    if as_json:
        print(json.dumps({"ok": False, "error": {"code": code,
                                                  "message": message}},
                         ensure_ascii=False, indent=2), file=sys.stderr)
    else:
        print(f"error[{code}]: {message}", file=sys.stderr)
    return status


def _json_flag(args: argparse.Namespace) -> bool:
    return bool(getattr(args, "json", False)) or os.environ.get(
        "WORKER_CLI_JSON", "").strip().lower() in {"1", "true", "yes"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="observatory.product_cli",
        description="Restartable local data-product worker "
                    "(synchronous center claim/process/commit).")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="create/open local worker state")
    p_init.add_argument("--state-dir", required=True)
    p_init.add_argument("--center", required=True, help="center base URL")
    p_init.add_argument("--worker-id", default=None)
    _add_json(p_init)

    p_work = sub.add_parser("work", help="claim and process one (or N) jobs")
    p_work.add_argument("--state-dir", required=True)
    p_work.add_argument("--max-jobs", type=int, default=1,
                        help="maximum jobs to process in this invocation "
                             "(0 = drain the whole queue)")
    _add_json(p_work)

    p_loop = sub.add_parser("loop", help="keep processing until a time limit")
    p_loop.add_argument("--state-dir", required=True)
    p_loop.add_argument("--max-seconds", type=float, default=None)
    p_loop.add_argument("--idle-sleep", type=float, default=0.3)
    _add_json(p_loop)

    p_claim = sub.add_parser("claim", help="claim one request without processing")
    p_claim.add_argument("--state-dir", required=True)
    _add_json(p_claim)

    p_link = sub.add_parser("link", help="show or set the simulated link state")
    p_link.add_argument("--state-dir", required=True)
    p_link.add_argument("state", nargs="?", choices=["online", "offline"])
    _add_json(p_link)

    p_runs = sub.add_parser("runs", help="list local processing runs")
    p_runs.add_argument("--state-dir", required=True)
    _add_json(p_runs)

    p_status = sub.add_parser("status", help="worker status")
    p_status.add_argument("--state-dir", required=True)
    _add_json(p_status)
    return parser


def _add_json(p: argparse.ArgumentParser) -> None:
    p.add_argument("--json", action="store_true",
                   help="emit machine-readable JSON (also $WORKER_CLI_JSON=1)")


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    as_json = _json_flag(args)
    worker = ProductWorker(args.state_dir)
    try:
        if args.command == "init":
            worker.meta_set("center_base", args.center.rstrip("/"))
            if args.worker_id:
                worker.meta_set("worker_id", args.worker_id)
            return _emit({"ok": True, **worker.status()}, True if as_json else
                         False, human=f"worker {worker.worker_id} initialized; "
                                      f"center={args.center.rstrip('/')}")

        if args.command == "link":
            if args.state:
                st = worker.set_link(args.state == "online")
            else:
                st = worker.link_status()
            return _emit({"ok": True, **st}, as_json,
                         human=f"link={st['link']}")

        if args.command == "status":
            return _emit({"ok": True, "status": worker.status()}, as_json)

        if args.command == "runs":
            runs = worker.list_runs()
            if as_json:
                return _emit({"ok": True, "runs": runs, "count": len(runs)}, True)
            for r in runs:
                print(f"{r['run_id']}  req={r['request_id']} state={r['state']} "
                      f"sha={r['product_sha256'] or '-'} "
                      f"err={r['error_code'] or '-'}")
            print(f"({len(runs)} run(s) in {worker.db_path})")
            return 0

        if args.command == "claim":
            req = worker.claim()
            if req is None:
                return _emit({"ok": True, "request": None, "queue_empty": True},
                             as_json, human="queue empty")
            return _emit({"ok": True, "request": req}, as_json)

        if args.command == "work":
            max_jobs = None if args.max_jobs == 0 else args.max_jobs
            res = worker.run_loop(max_jobs=max_jobs)
            return _emit({"ok": True, **res}, as_json,
                         human=f"processed {res['processed']} job(s)")

        if args.command == "loop":
            res = worker.run_loop(max_seconds=args.max_seconds,
                                  idle_sleep=args.idle_sleep, max_jobs=None)
            return _emit({"ok": True, **res}, as_json,
                         human=f"processed {res['processed']} job(s)")

        parser.error(f"unknown command {args.command}")
        return 2
    except WorkerLinkOffline as exc:
        if as_json:
            print(json.dumps({"ok": False, "offline": True,
                              "error": {"code": "link_offline",
                                        "message": str(exc)}},
                             ensure_ascii=False, indent=2), file=sys.stderr)
            return 6
        return _fail("link_offline", str(exc), False, status=6)
    except WorkerRemoteError as exc:
        payload = {"ok": False, "error": {"code": exc.code,
                                          "message": exc.message,
                                          "status": exc.status,
                                          "details": exc.details}}
        if as_json:
            print(json.dumps(payload, ensure_ascii=False, indent=2),
                  file=sys.stderr)
        else:
            print(f"center error[{exc.code}] HTTP {exc.status}: {exc.message}",
                  file=sys.stderr)
        return 4 if exc.status in (404,) else 5
    finally:
        worker.close()


if __name__ == "__main__":
    sys.exit(main())
