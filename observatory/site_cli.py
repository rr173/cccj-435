"""Command-line entry for the persistent local station simulator.

Every invocation is a fresh process opening the same ``--state-dir`` SQLite
state, which makes the entry independently restartable.  All center
communication is synchronous; ``link offline`` (or ``SITE_LINK=offline``)
simulates a disconnected station while local follow-up registration still
persists.

Examples
--------
    python3 -m observatory.site_cli init --state-dir /tmp/site1 \
        --center http://127.0.0.1:8000 --site-id site-zero \
        --ra-min 359.99 --ra-max 0.02 --json
    python3 -m observatory.site_cli link --state-dir /tmp/site1 offline
    python3 -m observatory.site_cli follow --state-dir /tmp/site1 \
        --alert al_xxx --item TI-1 --id FU-site-zero-1 --json
    python3 -m observatory.site_cli link --state-dir /tmp/site1 online
    python3 -m observatory.site_cli sync --state-dir /tmp/site1 --json
    python3 -m observatory.site_cli followups --state-dir /tmp/site1 --json
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, Optional

from .site_agent import (LinkOffline, LocalConflict, SiteAgent, SiteRemoteError)


def _emit(payload: Any, as_json: bool, human: Optional[str] = None) -> int:
    if as_json:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        return 0
    if human is not None:
        print(human)
    else:
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    return 0


def _fail(code: str, message: str, as_json: bool, status: int = 2) -> int:
    if as_json:
        print(json.dumps({"ok": False, "error": {"code": code, "message": message}},
                         ensure_ascii=False, indent=2), file=sys.stderr)
    else:
        print(f"error[{code}]: {message}", file=sys.stderr)
    return status


def _add_json(p: argparse.ArgumentParser) -> None:
    p.add_argument("--json", action="store_true",
                  help="emit machine-readable JSON (also $SITE_CLI_JSON=1)")


def _json_flag(args: argparse.Namespace) -> bool:
    return bool(getattr(args, "json", False)) or __import__("os").environ.get(
        "SITE_CLI_JSON", "").strip().lower() in {"1", "true", "yes"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="observatory.site_cli",
        description="Persistent local simulation of a transient-alert station "
                    "(synchronous center sync + offline follow-up registration).")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="create/open local state and register with center")
    p_init.add_argument("--state-dir", required=True)
    p_init.add_argument("--center", required=True, help="center base URL")
    p_init.add_argument("--site-id", required=True)
    p_init.add_argument("--ra-min", type=float, required=True)
    p_init.add_argument("--ra-max", type=float, required=True)
    p_init.add_argument("--name", default=None)
    _add_json(p_init)

    p_sync = sub.add_parser("sync", help="pull ordered changes and flush follow-ups")
    p_sync.add_argument("--state-dir", required=True)
    _add_json(p_sync)

    p_link = sub.add_parser("link", help="show or set the simulated link state")
    p_link.add_argument("--state-dir", required=True)
    p_link.add_argument("state", nargs="?", choices=["online", "offline"],
                         help="online/offline (omit to show current)")
    _add_json(p_link)

    p_follow = sub.add_parser("follow", help="register an actual follow-up (works offline)")
    p_follow.add_argument("--state-dir", required=True)
    p_follow.add_argument("--item", required=True, help="followed 测项编号")
    p_follow.add_argument("--alert", default=None, help="origin alert id (auto-resolved if omitted)")
    p_follow.add_argument("--id", default=None, help="station-generated follow-up id")
    p_follow.add_argument("--note", default=None)
    _add_json(p_follow)

    p_list = sub.add_parser("followups", help="list local follow-ups")
    p_list.add_argument("--state-dir", required=True)
    p_list.add_argument("--status", choices=["following", "should_stop"], default=None)
    _add_json(p_list)

    p_show = sub.add_parser("show", help="show one local follow-up with history")
    p_show.add_argument("--state-dir", required=True)
    p_show.add_argument("--id", required=True)
    _add_json(p_show)

    p_alerts = sub.add_parser("alerts", help="list locally synced alerts")
    p_alerts.add_argument("--state-dir", required=True)
    p_alerts.add_argument("--all", action="store_true", help="include ended alerts")
    _add_json(p_alerts)

    p_status = sub.add_parser("status", help="local agent status")
    p_status.add_argument("--state-dir", required=True)
    _add_json(p_status)
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    as_json = _json_flag(args)
    agent = SiteAgent(args.state_dir)
    try:
        if args.command == "init":
            res = agent.init(args.center, args.site_id, args.ra_min, args.ra_max, args.name)
            if as_json:
                return _emit({"ok": True, **res}, True)
            print(f"site {args.site_id} initialized at {args.state_dir}")
            print(f"  center={args.center} interval=[{args.ra_min},{args.ra_max}] "
                  f"cursor={res.get('cursor')}")
            if res.get("seeded_alerts") is not None:
                print(f"  existing alerts seeded: {res['seeded_alerts']}")
            return 0

        if args.command == "sync":
            res = agent.sync()
            if as_json:
                return _emit({"ok": True, **res}, True)
            if res.get("offline"):
                print(f"[offline] {res['message']} (pending uploads={res['pending_followups']})")
                return 0
            print(f"[sync] applied {res['changes_applied']} changes {res['change_seqs']}; "
                  f"uploaded {res['followups_uploaded']}; cursor={res['cursor']}")
            for fu in res.get("followups", []):
                print(f"  - {fu['followup_id']} item={fu['item_id']} "
                      f"status={fu['status']} current={fu.get('current_alert_id')} "
                      f"reported={fu['reported_to_center']}")
            for err in res.get("upload_errors", []):
                print(f"  ! upload failed {err['followup_id']}: {err['code']} {err['message']}")
            return 0

        if args.command == "link":
            if args.state:
                st = agent.set_link(args.state == "online")
            else:
                st = agent.link_status()
            return _emit({"ok": True, "link": st}, as_json,
                         human=f"link={st['link']}" +
                               (" (forced offline by SITE_LINK)" if st.get("env_forced_offline") else ""))

        if args.command == "follow":
            view = agent.register_followup(
                item_id=args.item, alert_id=args.alert,
                followup_id=args.id, note=args.note)
            if as_json:
                return _emit({"ok": True, "followup": view}, True)
            print(f"follow-up {view['followup_id']} registered on {view['item_id']} "
                  f"from {view['origin']['alert_id']} "
                  f"({'OFFLINE local' if view.get('registered_offline') else 'online'})")
            return 0

        if args.command == "followups":
            fus = agent.list_followups(status=args.status)
            if as_json:
                return _emit({"ok": True, "followups": fus, "count": len(fus)}, True)
            for fu in fus:
                stop = f" STOP@{fu['stop']['change_seq']}:{fu['stop']['reason']}" if fu["stop"] else ""
                print(f"{fu['followup_id']}  site={fu['site_id']} item={fu['item_id']} "
                      f"origin={fu['origin']['alert_id']} status={fu['status']} "
                      f"current={fu.get('current_alert_id')} reported={fu['reported_to_center']}{stop}")
            print(f"({len(fus)} follow-up(s) in {args.state_dir})")
            return 0

        if args.command == "show":
            view = agent.followup_view(args.id)
            return _emit({"ok": True, "followup": view}, as_json)

        if args.command == "alerts":
            alerts = agent.list_alerts(active_only=not args.all)
            if as_json:
                return _emit({"ok": True, "alerts": alerts, "count": len(alerts)}, True)
            for a in alerts:
                print(f"{a['alert_id']}  seq={a.get('change_seq')} status={a.get('status')} "
                      f"items={a.get('item_ids')} devices={a.get('device_ids')}")
            print(f"({len(alerts)} alert(s))")
            return 0

        if args.command == "status":
            return _emit({"ok": True, "status": agent.status()}, as_json)

        parser.error(f"unknown command {args.command}")
        return 2
    except LinkOffline as exc:
        return _fail("link_offline", str(exc), as_json)
    except LocalConflict as exc:
        return _fail(exc.code, exc.message, as_json, status=3)
    except SiteRemoteError as exc:
        payload = {"ok": False, "error": {"code": exc.code, "message": exc.message,
                                          "status": exc.status, "details": exc.details}}
        if as_json:
            print(json.dumps(payload, ensure_ascii=False, indent=2), file=sys.stderr)
        else:
            print(f"center error[{exc.code}] HTTP {exc.status}: {exc.message}", file=sys.stderr)
        return 4 if exc.status in (404,) else 5
    finally:
        agent.close()


if __name__ == "__main__":
    raise SystemExit(main())
