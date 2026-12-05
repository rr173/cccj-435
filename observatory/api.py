"""HTTP routing and JSON adaptation for the observatory backend.

The routing core is a pure function ``handle_request`` so the same contract is
served by the stdlib ``http.server`` entry point and by the optional WSGI
adapter in :mod:`observatory.wsgi`.
"""
from __future__ import annotations

import json
import re
import sys
import traceback
from http.server import BaseHTTPRequestHandler
from typing import Any, Dict, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlsplit

from . import timeutil as tu
from .archive import ArchiveError
from .calibration import CalibrationError
from .engine import ObservatoryService, ServiceError
from .model import grant_dict, group_dict, shot_dict
from .transient import TransientError

VERSION = "1.3.0"

ENDPOINT_CATALOG = [
    ("GET", "/health", "liveness/readiness probe"),
    ("GET", "/", "service index and endpoint catalog"),
    ("GET", "/openapi.json", "machine-readable API contract summary"),
    ("POST", "/api/groups", "register an observation group"),
    ("GET", "/api/groups", "list groups"),
    ("GET", "/api/groups/{group_id}", "group detail"),
    ("POST", "/api/plans", "submit a mosaic plan (requirements + windows)"),
    ("GET", "/api/plans", "list plans with progress"),
    ("GET", "/api/plans/{plan_id}", "plan progress, missing grids and its schedule"),
    ("POST", "/api/plans/{plan_id}/requirements", "append requirements to a plan"),
    ("GET", "/api/progress", "progress of every plan"),
    ("POST", "/api/devices", "register/update a device (filters, change time, windows)"),
    ("GET", "/api/devices", "list devices with calendars and active shots"),
    ("GET", "/api/devices/{device_id}", "device detail"),
    ("POST", "/api/devices/{device_id}/windows", "append availability windows"),
    ("POST", "/api/devices/{device_id}/downtime", "report a device downtime window"),
    ("POST", "/api/device-intervals", "add an availability/downtime interval"),
    ("POST", "/api/downtime", "report downtime (body carries device_id)"),
    ("POST", "/api/share-grants", "create a bilateral share permission between groups"),
    ("GET", "/api/share-grants", "list share grants"),
    ("POST", "/api/share-grants/{grant_id}/withdraw", "withdraw a share permission"),
    ("DELETE", "/api/share-grants/{grant_id}", "withdraw a share permission"),
    ("POST", "/api/share-grants/withdraw", "withdraw by grant_id or group pair"),
    ("POST", "/api/schedule", "run the optimiser and return the remaining schedule"),
    ("GET", "/api/schedule", "current directly-usable remaining schedule + objective"),
    ("GET", "/api/state", "full station snapshot"),
    ("GET", "/api/shots", "list shutter records (filters: status, device_id, plan_id)"),
    ("GET", "/api/shots/{shot_id}", "one shutter/commitment record"),
    ("POST", "/api/shots/{shot_id}/start", "accept a shutter start receipt (device mutex)"),
    ("POST", "/api/start-receipts", "start receipt by shot_id or device matching"),
    ("POST", "/api/shots/{shot_id}/result", "supplement a result/QC report"),
    ("POST", "/api/results", "result report by shot_id or matching exposure"),
    ("GET", "/api/events", "recent audit events"),
    ("POST", "/api/archive-sites", "register an archive storage site (directory + byte quota)"),
    ("GET", "/api/archive-sites", "list archive sites with usage and quota"),
    ("GET", "/api/archive-sites/{site_id}", "archive site detail"),
    ("POST", "/api/archive-sites/{site_id}", "update a site's byte quota"),
    ("POST", "/api/archive-sites/{site_id}/decommission", "start decommissioning a site"),
    ("GET", "/api/archive-sites/{site_id}/decommission", "decommission status for a site"),
    ("POST", "/api/archive-sites/{site_id}/decommission/advance", "advance decommission by N steps"),
    ("GET", "/api/decommission", "active decommission status"),
    ("POST", "/api/decommission", "start a decommission (body carries site_id)"),
    ("POST", "/api/decommission/advance", "advance the active decommission"),
    ("POST", "/api/archives", "archive a raw frame (JSON base64 or octet-stream upload)"),
    ("GET", "/api/archives", "list raw-frame archives"),
    ("GET", "/api/archives/{archive_id}", "archive metadata (archive_id or shot_id)"),
    ("DELETE", "/api/archives/{archive_id}", "abort an incomplete (storing) archive"),
    ("GET", "/api/archives/{archive_id}/content", "download the verified raw frame bytes"),
    ("POST", "/api/archives/{archive_id}/heal/{site_id}", "restore a verified copy on a damaged site"),
    ("GET", "/api/shots/{shot_id}/archive", "archive metadata for a shutter"),
    ("POST", "/api/shots/{shot_id}/archive", "archive a raw frame for a shutter (JSON base64)"),
    ("GET", "/api/shots/{shot_id}/archive/content", "download the raw frame by shutter"),
    ("POST", "/api/transient/items", "submit/revise a transient candidate item (item_id+rev+shot+RA/Dec)"),
    ("GET", "/api/transient/items", "list candidate items with revision history and eligibility"),
    ("GET", "/api/transient/items/{item_id}", "one item: revisions, latest eligibility, current alerts"),
    ("POST", "/api/transient/items/{item_id}/revoke", "revoke an item with a higher revision"),
    ("GET", "/api/transient/alerts", "list alert incarnations (filters: status, site_id, item_id)"),
    ("GET", "/api/transient/alerts/{alert_id}", "immutable alert snapshot, lineage successors/predecessors"),
    ("GET", "/api/transient/changes", "ordered recognition changes (since cursor)"),
    ("GET", "/api/transient/changes/{seq}", "one change: ended/created alerts and lineage"),
    ("POST", "/api/transient/sites", "register a station with a fixed inclusive RA interval"),
    ("GET", "/api/transient/sites", "list transient follow-up stations"),
    ("GET", "/api/transient/sites/{site_id}", "station detail"),
    ("GET", "/api/transient/sites/{site_id}/alerts", "current alerts covering the station interval"),
    ("GET", "/api/transient/sites/{site_id}/feed", "ordered site-scoped change feed (since cursor)"),
    ("POST", "/api/transient/sites/{site_id}/sync", "same feed via POST body {since}"),
    ("POST", "/api/transient/followups", "register/补报 a station follow-up (offline-safe, idempotent)"),
    ("GET", "/api/transient/followups", "list follow-ups (filters: site_id, status, item_id)"),
    ("GET", "/api/transient/followups/{followup_id}", "follow-up origin, registration and current disposition"),
    ("GET", "/api/transient/overview", "transient subsystem counts and match parameters"),
    ("POST", "/api/calibration/frames", "register a revisioned calibration frame (completed+verified shutter)"),
    ("GET", "/api/calibration/frames", "list calibration frames with revision history"),
    ("GET", "/api/calibration/frames/{cal_frame_id}", "calibration frame detail and revisions"),
    ("POST", "/api/calibration/frames/{cal_frame_id}/revoke", "idempotently revoke a calibration frame/revision"),
    ("POST", "/api/calibration/recipes", "register a versioned processing recipe (new params = new revision)"),
    ("GET", "/api/calibration/recipes", "list recipes with revision history"),
    ("GET", "/api/calibration/recipes/{recipe_id}", "recipe detail and revisions"),
    ("POST", "/api/calibration/recipes/{recipe_id}/revoke", "idempotently revoke a recipe revision"),
    ("POST", "/api/calibration/requests", "submit/freeze a reproducible data-product request (idempotent)"),
    ("GET", "/api/calibration/requests", "list product requests (filter: status)"),
    ("GET", "/api/calibration/requests/{request_id}", "request status, frozen provenance, attempts and products"),
    ("POST", "/api/calibration/requests/{request_id}/cancel", "admin-cancel a not-started request"),
    ("POST", "/api/calibration/requests/{request_id}/retry", "re-queue a failed request (frozen provenance unchanged)"),
    ("POST", "/api/calibration/requests/{request_id}/fail", "worker: report a retryable processing failure"),
    ("POST", "/api/calibration/requests/{request_id}/product", "worker: stream a finished product (hash-verified commit)"),
    ("GET", "/api/calibration/requests/{request_id}/product/content", "download the latest product for a request"),
    ("POST", "/api/calibration/worker/claim", "worker: atomically claim one queued request"),
    ("POST", "/api/calibration/worker/heartbeat", "worker: extend a processing lease"),
    ("GET", "/api/calibration/products", "list all committed product versions"),
    ("GET", "/api/calibration/products/{product_id}", "one product version with full provenance manifest"),
    ("GET", "/api/calibration/products/{product_id}/content", "download verified product bytes"),
    ("GET", "/api/calibration/diff", "explain the difference between two products (?a=&b=)"),
    ("GET", "/api/calibration/overview", "calibration/product subsystem counts"),
]


def _json_safe(obj: Any) -> Any:
    if isinstance(obj, float):
        # Keep floats clean.
        return obj
    return obj


def json_response(status: int, payload: Any) -> Tuple[int, bytes, Dict[str, str]]:
    body = json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2, default=str)
    return status, body.encode("utf-8"), {"Content-Type": "application/json; charset=utf-8"}


def error_response(exc: Exception) -> Tuple[int, bytes, Dict[str, str]]:
    if isinstance(exc, (ServiceError, ArchiveError, TransientError,
                        CalibrationError)):
        err = {"code": exc.code, "message": exc.message, "status": exc.status}
        details = getattr(exc, "details", None)
        if details:
            err["details"] = details
        payload = {"error": err}
        return json_response(exc.status, payload)
    if isinstance(exc, (ValueError, TypeError, KeyError, json.JSONDecodeError)):
        payload = {"error": {"code": "validation_error", "message": str(exc), "status": 400}}
        return json_response(400, payload)
    traceback.print_exc()
    payload = {"error": {"code": "internal_error", "message": str(exc), "status": 500}}
    return json_response(500, payload)


def _route(pattern: str, path: str) -> Optional[Dict[str, str]]:
    rx = "^" + re.sub(r"\{([a-zA-Z_]+)\}", r"(?P<\1>[^/]+)", pattern) + "/?$"
    m = re.match(rx, path)
    return m.groupdict() if m else None


# ---------------------------------------------------------------------------
# Streaming raw-frame upload/download helpers (shared by the stdlib handler
# and the WSGI adapter).  Bodies up to 512 MiB move in fixed-size chunks.
# ---------------------------------------------------------------------------

class LimitedReader:
    """File-like wrapper that serves at most ``length`` bytes from a stream."""

    def __init__(self, raw, length: int):
        self.raw = raw
        self.remaining = max(0, int(length))

    def read(self, n: int = -1) -> bytes:
        if self.remaining <= 0:
            return b""
        if n is None or n < 0 or n > self.remaining:
            n = self.remaining
        data = self.raw.read(n)
        if not data:
            self.remaining = 0
            return b""
        self.remaining -= len(data)
        return data


def match_upload_path(method: str, path: str) -> Optional[Dict[str, Any]]:
    """Match a streaming raw-frame upload route; returns path params."""
    if method not in ("POST", "PUT"):
        return None
    if re.match(r"^/api/archives/?$", path):
        return {"shot_id": None}
    m = re.match(r"^/api/shots/(?P<sid>[^/]+)/archive/?$", path)
    if m:
        return {"shot_id": m.group("sid")}
    return None


def match_download_path(method: str, path: str) -> Optional[str]:
    """Match a raw-frame download route; returns the archive/shot key."""
    if method != "GET":
        return None
    m = re.match(r"^/api/archives/(?P<key>[^/]+)/content/?$", path)
    if m:
        return m.group("key")
    m = re.match(r"^/api/shots/(?P<key>[^/]+)/archive/content/?$", path)
    if m:
        return m.group("key")
    return None


def match_product_upload_path(method: str, path: str) -> Optional[Dict[str, Any]]:
    """Match a worker product upload route; returns the request id path param."""
    if method not in ("POST", "PUT"):
        return None
    m = re.match(r"^/api/calibration/requests/(?P<rid>[^/]+)/product/?$", path)
    if m:
        return {"request_id": m.group("rid")}
    return None


def match_product_download_path(method: str, path: str) -> Optional[str]:
    """Match a data-product download route; returns the product/request key."""
    if method != "GET":
        return None
    m = re.match(r"^/api/calibration/products/(?P<key>[^/]+)/content/?$", path)
    if m:
        return m.group("key")
    m = re.match(r"^/api/calibration/requests/(?P<key>[^/]+)/product/content/?$", path)
    if m:
        return m.group("key")
    return None


def upload_meta(path_meta: Dict[str, Any], query: Dict[str, Any],
                header_getter) -> Dict[str, Any]:
    """Collect upload metadata from the path, query string and headers."""
    meta: Dict[str, Any] = {}
    if path_meta.get("shot_id"):
        meta["shot_id"] = path_meta["shot_id"]

    def qget(*names: str) -> Optional[str]:
        for n in names:
            v = query.get(n)
            if isinstance(v, list):
                v = v[0] if v else None
            if v not in (None, ""):
                return v
        return None

    for key, names in {
        "shot_id": ("shot_id", "shot", "shotId", "shutter_id"),
        "sha256": ("sha256", "sha", "digest", "content_sha256", "hash"),
        "sites": ("sites", "allowed_sites", "site_ids", "allowed"),
    }.items():
        if key not in meta:
            v = qget(*names)
            if v is not None:
                meta[key] = v
    if header_getter is not None:
        if "shot_id" not in meta:
            v = header_getter("X-Shot-Id") or header_getter("X-Shutter-Id")
            if v:
                meta["shot_id"] = v
        if "sha256" not in meta:
            v = (header_getter("X-Content-Sha256") or header_getter("X-Sha256")
                 or header_getter("X-Sha-256"))
            if v:
                meta["sha256"] = v
        if "sites" not in meta:
            v = header_getter("X-Allowed-Sites") or header_getter("X-Sites")
            if v:
                meta["sites"] = v
    return meta


def _norm_path(path: str) -> str:
    p = unquote(path.split("?", 1)[0])
    # Accept /api/v1 prefix and a few Chinese resource aliases.
    if p.startswith("/api/v1"):
        p = p[len("/api/v1"):] or "/"
    cn = {
        "/计划": "/api/plans", "/计划提交": "/api/plans",
        "/设备": "/api/devices", "/排程": "/api/schedule",
        "/启动回执": "/api/start-receipts", "/启动": "/api/start-receipts",
        "/结果": "/api/results", "/结果补报": "/api/results",
        "/共享许可": "/api/share-grants", "/共享": "/api/share-grants",
        "/进度": "/api/progress", "/状态": "/api/state",
        "/组": "/api/groups", "/停用时窗": "/api/downtime",
        "/原片": "/api/archives", "/归档": "/api/archives",
        "/存储站": "/api/archive-sites", "/站点": "/api/archive-sites",
        "/撤站": "/api/decommission",
        # Slash forms of the transient Chinese aliases must be listed BEFORE
        # the generic "/瞬变" prefix so "/瞬变/测项" resolves to /items.
        "/瞬变/测项": "/api/transient/items",
        "/瞬变/候选": "/api/transient/items",
        "/瞬变/告警": "/api/transient/alerts",
        "/瞬变/变更": "/api/transient/changes",
        "/瞬变/站点": "/api/transient/sites",
        "/瞬变/跟进": "/api/transient/followups",
        "/瞬变": "/api/transient",
        "/瞬变测项": "/api/transient/items",
        "/瞬变候选": "/api/transient/items",
        "/瞬变告警": "/api/transient/alerts",
        "/瞬变变更": "/api/transient/changes",
        "/瞬变站点": "/api/transient/sites",
        "/告警": "/api/transient/alerts",
        "/跟进": "/api/transient/followups",
        "/跟进交接": "/api/transient/followups",
        # Calibration data-product aliases (v1.3).
        "/校准/帧": "/api/calibration/frames",
        "/校准/配方": "/api/calibration/recipes",
        "/校准/请求": "/api/calibration/requests",
        "/校准/产品": "/api/calibration/products",
        "/校准/概览": "/api/calibration/overview",
        "/校准帧": "/api/calibration/frames",
        "/校准配方": "/api/calibration/recipes",
        "/配方": "/api/calibration/recipes",
        "/产品请求": "/api/calibration/requests",
        "/数据产品": "/api/calibration/products",
        "/校准": "/api/calibration",
    }
    cn_candidates = [p]
    if p.startswith("/api/"):
        cn_candidates.append(p[4:])  # also match "/进度" for "/api/进度"
    for cand in cn_candidates:
        matched = False
        for k, v in cn.items():
            if cand == k or cand.startswith(k + "/"):
                rest = cand[len(k):]
                p = v + rest
                matched = True
                break
        if matched:
            break
    if not p.startswith("/api") and p not in ("/", "/health", "/openapi.json", "/index"):
        # Bare resource aliases.
        bare = {
            "/plans": "/api/plans", "/groups": "/api/groups",
            "/devices": "/api/devices", "/schedule": "/api/schedule",
            "/progress": "/api/progress", "/state": "/api/state",
            "/shots": "/api/shots", "/grants": "/api/share-grants",
            "/share-grants": "/api/share-grants", "/results": "/api/results",
            "/start-receipts": "/api/start-receipts",
            "/archives": "/api/archives", "/sites": "/api/archive-sites",
            "/archive-sites": "/api/archive-sites", "/decommission": "/api/decommission",
            "/transient": "/api/transient", "/transients": "/api/transient",
            "/alerts": "/api/transient/alerts", "/followups": "/api/transient/followups",
            "/calibration": "/api/calibration",
            "/cal-frames": "/api/calibration/frames",
            "/recipes": "/api/calibration/recipes",
            "/product-requests": "/api/calibration/requests",
            "/products": "/api/calibration/products",
        }
        if p in bare:
            p = bare[p]
        elif re.match(r"^/(plans|groups|devices|schedule|progress|state|shots|grants|share-grants|results|start-receipts|archives|sites|archive-sites|decommission|transient|transients|alerts|followups|calibration|cal-frames|recipes|product-requests|products)(/|$)", p):
            head, _, rest = p.strip("/").partition("/")
            mapping = {"plans": "/api/plans", "groups": "/api/groups",
                       "devices": "/api/devices", "schedule": "/api/schedule",
                       "progress": "/api/progress", "state": "/api/state",
                       "shots": "/api/shots", "grants": "/api/share-grants",
                       "share-grants": "/api/share-grants", "results": "/api/results",
                       "start-receipts": "/api/start-receipts",
                       "archives": "/api/archives", "sites": "/api/archive-sites",
                       "archive-sites": "/api/archive-sites",
                       "decommission": "/api/decommission",
                       "transient": "/api/transient", "transients": "/api/transient",
                       "alerts": "/api/transient/alerts",
                       "followups": "/api/transient/followups",
                       "calibration": "/api/calibration",
                       "cal-frames": "/api/calibration/frames",
                       "recipes": "/api/calibration/recipes",
                       "product-requests": "/api/calibration/requests",
                       "products": "/api/calibration/products"}
            p = mapping[head] + ("/" + rest if rest else "")
    return p


def handle_request(service: ObservatoryService, method: str, raw_path: str,
                   query: Dict[str, list], body: Any) -> Tuple[int, Any]:
    """Dispatch one request. Returns (http_status, json_serialisable_payload)."""
    path = _norm_path(urlsplit(raw_path).path)
    q = {k: v[0] if isinstance(v, list) and v else v for k, v in query.items()}
    if body is None:
        body = {}
    if not isinstance(body, dict):
        raise ServiceError(400, "bad_request", "JSON request body must be an object")
    now_override = tu.parse_time(q.get("now") or body.get("now")) if (q.get("now") or body.get("now")) else None

    def qint(name, default=None):
        try:
            return int(q[name]) if name in q else default
        except (TypeError, ValueError):
            return default

    # -- index / docs ----------------------------------------------------
    if method == "GET" and path in ("/", "/index", "/api", "/api/"):
        return 200, {
            "service": "shared-school-observatory-backend",
            "version": VERSION,
            "description": "Multi-school mosaic planning, shareable exposures, "
                           "device scheduling, start/result receipts and restart-safe state.",
            "time": tu.isoformat(tu.now_epoch()),
            "db": service.store.db_path,
            "endpoints": [{"method": m, "path": p, "description": d} for m, p, d in ENDPOINT_CATALOG],
            "api_docs": "/openapi.json",
        }
    if method == "GET" and path in ("/health", "/healthz", "/ping", "/api/health", "/api/healthz"):
        return 200, {"status": "ok", "version": VERSION, "time": tu.isoformat(tu.now_epoch()),
                     "db": service.store.db_path, "tables": "sqlite"}
    if method == "GET" and path == "/openapi.json":
        return 200, OPENAPI

    # -- groups ----------------------------------------------------------
    if path == "/api/groups":
        if method == "POST":
            return 201, {"ok": True, "group": service.create_group(body)}
        if method == "GET":
            groups = [group_dict(g) for g in service.store.list_groups()]
            return 200, {"groups": groups, "items": groups, "data": groups, "count": len(groups)}
    m = _route("/api/groups/{gid}", path)
    if m and method == "GET":
        row = service.store.get_group(m["gid"])
        if not row:
            raise ServiceError(404, "group_not_found", f"unknown group {m['gid']}")
        return 200, M_group(row)

    # -- plans -----------------------------------------------------------
    if path == "/api/plans":
        if method == "POST":
            detail = service.create_plan(body, now=now_override)
            prog = detail["plan"]
            return 201, {"ok": True, **prog, "plan": prog, "schedule": detail["schedule"]}
        if method == "GET":
            plans = [service.plan_progress(p["plan_id"]) for p in service.store.list_plans()]
            return 200, {"plans": plans, "items": plans, "data": plans, "count": len(plans)}
    if path == "/api/plans/progress" and method == "GET":
        plans = [service.plan_progress(p["plan_id"], now=now_override)
                 for p in service.store.list_plans()]
        return 200, {"plans": plans, "items": plans,
                     "all_complete": all(p["complete"] for p in plans) if plans else True}
    m = _route("/api/plans/{pid}/requirements", path)
    if m and method == "POST":
        pid = m["pid"]
        plan = service.store.get_plan(pid)
        if not plan:
            raise ServiceError(404, "plan_not_found", f"unknown plan {pid}")
        reqs = body.get("requirements") or body.get("grids") or body.get("items") or [body]
        merged = {"plan_id": pid, "group_id": plan["group_id"], "requirements": reqs}
        detail = service.create_plan(merged, now=now_override)
        prog = detail["plan"]
        return 201, {"ok": True, **prog, "plan": prog, "schedule": detail["schedule"]}
    m = _route("/api/plans/{pid}/progress", path)
    if m and method == "GET":
        prog = service.plan_progress(m["pid"], now=now_override)
        return 200, {**prog, "plan": prog}
    m = _route("/api/plans/{pid}", path)
    if m and method == "GET":
        pid = m["pid"]
        prog = service.plan_progress(pid, now=now_override)
        view = service.schedule_view(now=now_override)
        sched = [s for s in view["schedule"]
                 if any(a.get("plan_id") == pid for a in s.get("attribution", []))]
        return 200, {**prog, "plan": prog, "schedule": sched}

    if path == "/api/progress" and method == "GET":
        plans = [service.plan_progress(p["plan_id"], now=now_override)
                 for p in service.store.list_plans()]
        return 200, {"plans": plans, "items": plans,
                     "all_complete": all(p["complete"] for p in plans) if plans else True}

    # -- devices ---------------------------------------------------------
    if path == "/api/devices":
        if method == "POST" or method == "PUT":
            d = service.register_device(body, now=now_override)
            return 200, {"ok": True, "device": d, **d}
        if method == "GET":
            devs = [service.device_detail(d["device_id"]) for d in service.store.list_devices()]
            return 200, {"devices": devs, "items": devs, "data": devs, "count": len(devs)}
    m = _route("/api/devices/{did}/windows", path)
    if m and method == "POST":
        body = dict(body)
        body.setdefault("device_id", m["did"])
        rows = service.add_intervals(body, force_kind="available", now=now_override)
        return 201, {"ok": True, "intervals": rows, "device": service.device_detail(m["did"])}
    m = _route("/api/devices/{did}/downtime", path)
    if m and method == "POST":
        body = dict(body)
        body.setdefault("device_id", m["did"])
        rows = service.add_downtime(body, now=now_override)
        return 201, {"ok": True, "downtime_windows": rows, "intervals": rows,
                     "device": service.device_detail(m["did"])}
    m = _route("/api/devices/{did}/start", path)
    if m and method == "POST":
        body = dict(body)
        body.setdefault("device_id", m["did"])
        res = service.start_receipt(body, now=now_override)
        return 200, {"ok": True, **res["shot"], "shot": res["shot"],
                     "accepted": res["accepted"], "idempotent": res.get("idempotent", False)}
    m = _route("/api/devices/{did}", path)
    if m and method == "GET":
        return 200, service.device_detail(m["did"])
    if path == "/api/device-intervals" and method == "POST":
        rows = service.add_intervals(body, now=now_override)
        return 201, {"ok": True, "intervals": rows}
    if path == "/api/device-intervals" and method == "GET":
        did = q.get("device_id")
        rows = service.store.list_intervals(did)
        out = [{"interval_id": r["interval_id"], "device_id": r["device_id"],
                "kind": r["kind"], "start": tu.isoformat(r["start"]),
                "end": tu.isoformat(r["end"]), "start_epoch": r["start"],
                "end_epoch": r["end"], "note": r.get("note")} for r in rows]
        return 200, {"intervals": out, "items": out}
    if path == "/api/downtime" and method == "POST":
        rows = service.add_downtime(body, now=now_override)
        return 201, {"ok": True, "downtime_windows": rows, "intervals": rows}
    if path in ("/api/outages", "/api/outage", "/api/maintenance") and method == "POST":
        rows = service.add_downtime(body, now=now_override)
        return 201, {"ok": True, "downtime_windows": rows, "intervals": rows}

    # -- share grants ----------------------------------------------------
    if path in ("/api/share-grants", "/api/grants", "/api/shares",
                "/api/sharing", "/api/share"):
        if method == "POST":
            g = service.create_grant(body, now=now_override)
            return 201, {"ok": True, "grant": g, **g}
        if method == "GET":
            grants = [grant_dict(g) for g in service.store.list_grants()]
            active = [g for g in grants if g["active"]]
            return 200, {"share_grants": grants, "grants": grants, "shares": grants,
                         "active": active, "items": grants, "count": len(grants)}
    for base in ("/api/share-grants", "/api/grants", "/api/shares",
                "/api/sharing", "/api/share"):
        m = _route(base + "/{gid}/withdraw", path)
        if m and method == "POST":
            revoked = service.withdraw_grant(grant_id=m["gid"], now=now_override)
            return 200, {"ok": True, "revoked": revoked, "grant": revoked[0]}
        m = _route(base + "/{gid}", path)
        if m and method == "DELETE":
            revoked = service.withdraw_grant(grant_id=m["gid"], now=now_override)
            return 200, {"ok": True, "revoked": revoked, "grant": revoked[0]}
    if path in ("/api/share-grants/withdraw", "/api/grants/withdraw",
                "/api/shares/withdraw", "/api/sharing/withdraw",
                "/api/share/withdraw") and method == "POST":
        revoked = service.withdraw_grant(body=body, now=now_override)
        return 200, {"ok": True, "revoked": revoked, "grant": revoked[0]}

    # -- scheduling ------------------------------------------------------
    if path in ("/api/schedule", "/api/schedule/run", "/api/scheduling/run",
                "/api/schedule/generate", "/api/plans/schedule",
                "/api/schedules", "/api/scheduling"):
        if method == "POST":
            view = service.replan(now=now_override)
            return 200, {"ok": True, **view}
        if method == "GET":
            view = service.schedule_view(now=now_override)
            return 200, view
    if path in ("/api/schedule/remaining", "/api/remaining-schedule", "/api/remaining") and method == "GET":
        view = service.schedule_view(now=now_override)
        return 200, {"schedule": view["schedule"], "commitments": view["schedule"],
                     "objective": view["objective"], "now": view["now_iso"]}

    if path in ("/api/state", "/api/observatory/state", "/api/overview",
                "/api/snapshot", "/api/status") and method == "GET":
        return 200, service.full_state(now=now_override)

    # -- shots / receipts / results -------------------------------------
    if path == "/api/shots" and method == "GET":
        status = q.get("status")
        did = q.get("device_id") or q.get("device")
        rows = service.store.list_shots(status=status, device_id=did)
        pid = q.get("plan_id")
        out = []
        for r in rows:
            d = shot_dict(r)
            if pid and not any(a.get("plan_id") == pid for a in d["attribution"]):
                continue
            out.append(d)
        return 200, {"shots": out, "items": out, "data": out, "count": len(out)}
    m = _route("/api/shots/{sid}/start", path)
    if m and method == "POST":
        res = service.start_receipt(dict(body, shot_id=m["sid"]), now=now_override)
        return 200, {"ok": True, **res["shot"], "shot": res["shot"],
                     "accepted": res["accepted"], "idempotent": res.get("idempotent", False)}
    m = _route("/api/shots/{sid}/start-receipt", path)
    if m and method == "POST":
        res = service.start_receipt(dict(body, shot_id=m["sid"]), now=now_override)
        return 200, {"ok": True, **res["shot"], "shot": res["shot"], "accepted": True}
    m = _route("/api/shots/{sid}/result", path)
    if m and method == "POST":
        res = service.report_result(dict(body, shot_id=m["sid"]), now=now_override)
        return 200, {"ok": True, **res}
    m = _route("/api/shots/{sid}/report", path)
    if m and method == "POST":
        res = service.report_result(dict(body, shot_id=m["sid"]), now=now_override)
        return 200, {"ok": True, **res}
    m = _route("/api/shots/{sid}/results", path)
    if m and method == "POST":
        res = service.report_result(dict(body, shot_id=m["sid"]), now=now_override)
        return 200, {"ok": True, **res}
    m = _route("/api/shots/{sid}/qc", path)
    if m and method == "POST":
        res = service.report_result(dict(body, shot_id=m["sid"]), now=now_override)
        return 200, {"ok": True, **res}
    m = _route("/api/shots/{sid}", path)
    if m and method == "GET":
        row = service.store.get_shot(m["sid"])
        if not row:
            raise ServiceError(404, "shot_not_found", f"unknown shot {m['sid']}")
        return 200, shot_dict(row)

    if path in ("/api/start-receipts", "/api/start-receipt", "/api/start", "/api/receipts") \
            and method == "POST":
        res = service.start_receipt(body, now=now_override)
        return 200, {"ok": True, **res["shot"], "shot": res["shot"],
                     "accepted": res["accepted"], "idempotent": res.get("idempotent", False)}
    if path in ("/api/results", "/api/result-reports", "/api/result", "/api/exposures",
                "/api/reports", "/api/quality-reports", "/api/qc", "/api/quality") and method == "POST":
        res = service.report_result(body, now=now_override)
        return 200, {"ok": True, **res}
    if path in ("/api/results", "/api/exposures") and method == "GET":
        rows = service.store.list_shots()
        out = [shot_dict(r) for r in rows]
        return 200, {"results": out, "exposures": out, "shots": out, "items": out,
                     "count": len(out)}

    if path == "/api/events" and method == "GET":
        limit = qint("limit", 100) or 100
        rows = service.store.query("SELECT * FROM events ORDER BY event_id DESC LIMIT ?", (limit,))
        return 200, {"events": rows, "items": rows}

    # -- raw-frame archive sites ------------------------------------------
    if path == "/api/archive-sites":
        if method == "POST":
            view, created = service.archives.register_site(body)
            return (201 if created else 200), {"ok": True, "site": view, **view}
        if method == "GET":
            sites = service.archives.list_sites()
            return 200, {"sites": sites, "items": sites, "data": sites,
                         "count": len(sites)}
    m = _route("/api/archive-sites/{sid}/decommission/advance", path)
    if m and method == "POST":
        steps = body.get("steps", q.get("steps", 1))
        if body.get("all") or q.get("all") in ("1", "true", "yes"):
            steps = 1_000_000
        try:
            steps = int(steps)
        except (TypeError, ValueError):
            steps = 1
        view = service.archives.advance(site_id=m["sid"], steps=steps)
        return 200, {"ok": True, "decommission": view, **view}
    m = _route("/api/archive-sites/{sid}/decommission", path)
    if m and method == "POST":
        view = service.archives.start_decommission(m["sid"])
        return 201, {"ok": True, "decommission": view, **view}
    if m and method == "GET":
        return 200, service.archives.decommission_status(site_id=m["sid"])
    m = _route("/api/archive-sites/{sid}", path)
    if m and method == "GET":
        view = service.archives.site_view_by_id(m["sid"])
        return 200, {"site": view, **view}
    if m and method == "POST":
        view = service.archives.update_site(m["sid"], body)
        return 200, {"ok": True, "site": view, **view}
    if path == "/api/decommission":
        if method == "POST":
            site_id = body.get("site_id") or body.get("site") or body.get("id")
            if not site_id:
                raise ServiceError(400, "site_id_required", "site_id is required")
            view = service.archives.start_decommission(str(site_id))
            return 201, {"ok": True, "decommission": view, **view}
        if method == "GET":
            return 200, service.archives.decommission_status()
    if path == "/api/decommission/advance" and method == "POST":
        steps = body.get("steps", q.get("steps", 1))
        if body.get("all") or q.get("all") in ("1", "true", "yes"):
            steps = 1_000_000
        try:
            steps = int(steps)
        except (TypeError, ValueError):
            steps = 1
        view = service.archives.advance(steps=steps)
        return 200, {"ok": True, "decommission": view, **view}

    # -- raw-frame archives (metadata + JSON base64 upload) ----------------
    if path == "/api/archives":
        if method == "POST":
            status, view = service.archives.upload_json(body)
            return status, {"ok": True, "archive": view, **view}
        if method == "GET":
            items = service.archives.list_archives()
            return 200, {"archives": items, "items": items, "data": items,
                         "count": len(items)}
    m = _route("/api/archives/{aid}", path)
    if m and method == "GET":
        view = service.archives.archive_view(m["aid"])
        return 200, {"archive": view, **view}
    if m and method == "DELETE":
        res = service.archives.delete_archive(m["aid"])
        return 200, {"ok": True, **res}
    m = _route("/api/archives/{aid}/heal/{sid}", path)
    if m and method == "POST":
        b64 = body.get("content_base64") or body.get("data_base64")
        if not b64:
            raise ServiceError(400, "content_base64_required",
                               "heal requires content_base64 matching the digest")
        import base64 as _b64
        data = _b64.b64decode(b64)
        view = service.archives.heal_copy(m["aid"], m["sid"], data)
        return 200, {"ok": True, "archive": view, **view}
    m = _route("/api/shots/{sid}/archive", path)
    if m and method == "GET":
        view = service.archives.archive_view(m["sid"])
        return 200, {"archive": view, **view}
    if m and method == "POST":
        status, view = service.archives.upload_json(body, shot_id=m["sid"])
        return status, {"ok": True, "archive": view, **view}

    # -- transient alerts + station follow-up handoff ---------------------
    T = service.transients
    if path in ("/api/transient/items", "/api/transients/items",
                "/api/transient/reports", "/api/transient/candidates",
                "/api/transient/candidate-items"):
        if method == "POST":
            res = T.submit_item(body, now=now_override)
            return (201 if res.get("created") else 200), {"ok": True, **res}
        if method == "GET":
            return 200, T.list_items(item_id=q.get("item_id") or q.get("item"))
    m = _route("/api/transient/items/{iid}/revoke", path)
    if m and method == "POST":
        rb = dict(body)
        rb.setdefault("item_id", m["iid"])
        rb["revoke"] = True
        res = T.submit_item(rb, now=now_override)
        return (201 if res.get("created") else 200), {"ok": True, **res}
    m = _route("/api/transient/items/{iid}", path)
    if m and method == "GET":
        iv = T.item_view(m["iid"])
        return 200, {"ok": True, "item": iv, **iv}

    if path in ("/api/transient/alerts", "/api/transients/alerts"):
        if method == "GET":
            alerts = T.list_alerts(status=q.get("status") or q.get("state"),
                                   site_id=q.get("site_id") or q.get("site"),
                                   item_id=q.get("item_id") or q.get("item"))
            return 200, {"alerts": alerts, "items": alerts, "data": alerts,
                         "count": len(alerts)}
    m = _route("/api/transient/alerts/{aid}", path)
    if m and method == "GET":
        av = T.get_alert(m["aid"])
        return 200, {"ok": True, "alert": av, **av}

    if path in ("/api/transient/changes", "/api/transients/changes") and method == "GET":
        since = qint("since", 0) or 0
        changes = T.list_changes(since=since, limit=qint("limit", 200) or 200)
        return 200, {"changes": changes, "items": changes, "count": len(changes),
                     "latest_seq": T.latest_seq()}
    m = _route("/api/transient/changes/{seq}", path)
    if m and method == "GET":
        try:
            seq = int(m["seq"])
        except (TypeError, ValueError):
            raise ServiceError(400, "invalid_seq", f"change seq must be an integer: {m['seq']}")
        cv = T.change_view(seq)
        return 200, {"ok": True, "change": cv, **cv}

    if path in ("/api/transient/sites", "/api/transients/sites",
                "/api/transient/stations"):
        if method == "POST":
            reg = T.register_site(body)
            return (201 if reg.get("created") else 200), {"ok": True, **reg}
        if method == "GET":
            sites = T.list_sites()
            return 200, {"sites": sites, "items": sites, "data": sites,
                         "count": len(sites)}
    m = _route("/api/transient/sites/{sid}/feed", path)
    if m and method == "GET":
        feed = T.site_feed(m["sid"], since=qint("since", 0) or 0,
                           limit=qint("limit", 2000) or 2000)
        return 200, {"ok": True, **feed}
    m = _route("/api/transient/sites/{sid}/sync", path)
    if m and method == "POST":
        raw_since = body.get("since", q.get("since", 0))
        try:
            since = int(raw_since or 0)
        except (TypeError, ValueError):
            raise ServiceError(400, "invalid_since", "since must be an integer seq")
        feed = T.site_feed(m["sid"], since=since)
        return 200, {"ok": True, **feed}
    m = _route("/api/transient/sites/{sid}/alerts", path)
    if m and method == "GET":
        alerts = T.site_alerts(m["sid"])
        return 200, {"ok": True, "alerts": alerts, "items": alerts,
                     "count": len(alerts)}
    m = _route("/api/transient/sites/{sid}", path)
    if m and method == "GET":
        sv = T.get_site(m["sid"])
        return 200, {"ok": True, "site": sv, **sv}

    if path in ("/api/transient/followups", "/api/transients/followups",
                "/api/transient/follow-ups", "/api/transient/handoffs"):
        if method == "POST":
            res = T.report_followup(body, now=now_override)
            return (201 if res.get("created") else 200), {"ok": True, **res}
        if method == "GET":
            fus = T.list_followups(site_id=q.get("site_id") or q.get("site"),
                                   status=q.get("status") or q.get("state"),
                                   item_id=q.get("item_id") or q.get("item"))
            return 200, {"followups": fus, "items": fus, "data": fus,
                         "count": len(fus)}
    m = _route("/api/transient/followups/{fid}", path)
    if m and method == "GET":
        fv = T.get_followup(m["fid"])
        return 200, {"ok": True, "followup": fv, **fv}

    if path in ("/api/transient/overview", "/api/transients/overview",
                "/api/transient/status") and method == "GET":
        return 200, T.overview()

    # -- reproducible calibrated data products (v1.3) --------------------
    C = service.calibration
    if path in ("/api/calibration/frames", "/api/calibration/cal-frames",
                "/api/calibrations/frames"):
        if method == "POST":
            res = C.register_calibration_frame(body, now=now_override)
            return (201 if res.get("created") else 200), {"ok": True, **res}
        if method == "GET":
            frames = C.list_cal_frames()
            return 200, {"calibration_frames": frames, "items": frames,
                         "data": frames, "count": len(frames)}
    m = _route("/api/calibration/frames/{cid}/revoke", path)
    if m and method == "POST":
        res = C.revoke_calibration_frame(m["cid"], body, now=now_override)
        return (201 if res.get("created") else 200), {"ok": True, **res}
    m = _route("/api/calibration/frames/{cid}", path)
    if m and method == "GET":
        view = C.cal_frame_view(m["cid"],
                                revision=qint("revision") or None)
        return 200, {"ok": True, "calibration_frame": view, **view}

    if path in ("/api/calibration/recipes", "/api/calibrations/recipes"):
        if method == "POST":
            res = C.register_recipe(body, now=now_override)
            return (201 if res.get("created") else 200), {"ok": True, **res}
        if method == "GET":
            recipes = C.list_recipes()
            return 200, {"recipes": recipes, "items": recipes,
                         "data": recipes, "count": len(recipes)}
    m = _route("/api/calibration/recipes/{rid}/revoke", path)
    if m and method == "POST":
        res = C.revoke_recipe(m["rid"], body, now=now_override)
        return (201 if res.get("created") else 200), {"ok": True, **res}
    m = _route("/api/calibration/recipes/{rid}", path)
    if m and method == "GET":
        view = C.recipe_view(m["rid"], revision=qint("revision") or None)
        return 200, {"ok": True, "recipe": view, **view}

    # Worker-facing claim / heartbeat (must precede generic /requests/{id}).
    if path in ("/api/calibration/worker/claim",
                "/api/calibration/worker/claim-next") and method == "POST":
        worker_id = str(body.get("worker_id")
                        or q.get("worker_id") or "anonymous-worker")
        req = C.claim_next_request(worker_id, now=now_override)
        if req is None:
            return 200, {"ok": True, "request": None, "queue_empty": True}
        return 200, {"ok": True, "request": req}
    if path == "/api/calibration/worker/heartbeat" and method == "POST":
        rid = body.get("request_id") or q.get("request_id")
        wid = str(body.get("worker_id") or q.get("worker_id") or "")
        return 200, {"ok": True, **C.heartbeat(str(rid), wid)}

    if path in ("/api/calibration/requests", "/api/calibration/product-requests"):
        if method == "POST":
            res = C.submit_request(body, now=now_override)
            return (201 if res.get("created") else 200), {"ok": True, **res}
        if method == "GET":
            reqs = C.list_requests(status=q.get("status") or q.get("state"))
            return 200, {"requests": reqs, "items": reqs, "data": reqs,
                         "count": len(reqs)}
    m = _route("/api/calibration/requests/{rid}/cancel", path)
    if m and method == "POST":
        res = C.cancel_request(m["rid"], body)
        return (201 if res.get("created") else 200), {"ok": True, **res}
    m = _route("/api/calibration/requests/{rid}/retry", path)
    if m and method == "POST":
        view = C.retry_request(m["rid"])
        return 200, {"ok": True, "request": view, **view}
    m = _route("/api/calibration/requests/{rid}/fail", path)
    if m and method == "POST":
        wid = str(body.get("worker_id") or q.get("worker_id") or "anonymous-worker")
        code = str(body.get("error_code") or body.get("code") or "processing_failed")
        msg = str(body.get("message") or body.get("error") or code)
        return 200, {"ok": True,
                     "request": C.fail_request(m["rid"], wid, code, msg)}
    m = _route("/api/calibration/requests/{rid}/product/content", path)
    if m and method == "GET":
        # Byte streaming is intercepted by match_product_download_path in the
        # HTTP/WSGI layer; a direct handle_request caller gets metadata only.
        view = C.request_view(m["rid"])
        return 200, {"ok": True, "request": view,
                     "latest_product": view.get("latest_product"),
                     "note": "use the streaming content endpoint over HTTP"}
    m = _route("/api/calibration/requests/{rid}/product", path)
    if m and method == "GET":
        view = C.request_view(m["rid"])
        return 200, {"ok": True, "request": view, **view}
    m = _route("/api/calibration/requests/{rid}", path)
    if m and method == "GET":
        view = C.request_view(m["rid"])
        return 200, {"ok": True, "request": view, **view}

    if path in ("/api/calibration/products", "/api/calibration/product-versions"):
        if method == "GET":
            products = C.list_products(request_id=q.get("request_id") or q.get("request"))
            return 200, {"products": products, "items": products,
                         "data": products, "count": len(products)}
    if path in ("/api/calibration/diff", "/api/calibration/products/diff") \
            and method == "GET":
        a = q.get("a") or q.get("product_a")
        b = q.get("b") or q.get("product_b")
        if not a or not b:
            raise ServiceError(400, "diff_params_required",
                               "diff requires ?a=<product_id>&b=<product_id>")
        return 200, {"ok": True, "diff": C.diff_products(str(a), str(b))}
    m = _route("/api/calibration/products/{pid}/content", path)
    if m and method == "GET":
        # Byte streaming is handled by match_product_download_path; this branch
        # only serves direct (non-HTTP) callers and still verifies the digest.
        res = C.open_product_content(m["pid"])
        return 200, {"ok": True, "product": res["product"],
                     "verified": True,
                     "note": "use the streaming content endpoint over HTTP"}
    m = _route("/api/calibration/products/{pid}", path)
    if m and method == "GET":
        view = C.get_product(m["pid"])
        return 200, {"ok": True, "product": view, **view}

    if path in ("/api/calibration/overview", "/api/calibrations/overview",
                "/api/calibration/status") and method == "GET":
        return 200, C.overview()

    raise ServiceError(404, "not_found", f"no route for {method} {path}")


OPENAPI = {
    "openapi": "3.0.3",
    "info": {"title": "Shared School Observatory API", "version": VERSION,
             "description": "Stdlib-only Python HTTP backend. All times accept ISO-8601 "
                            "or epoch seconds; outputs include ISO and epoch fields."},
    "servers": [{"url": "http://localhost:8000"}],
    "paths": {
        "/api/plans": {"post": {"summary": "Submit mosaic plan",
                                "requestBody": {"content": {"application/json": {"schema": {
                                    "type": "object",
                                    "required": ["group_id", "requirements"],
                                    "properties": {
                                        "plan_id": {"type": "string"},
                                        "group_id": {"type": "string"},
                                        "title": {"type": "string"},
                                        "windows": {"type": "array", "items": {"type": "array"}},
                                        "grid_windows": {"type": "object"},
                                        "requirements": {"type": "array", "items": {"type": "object",
                                            "required": ["grid_id", "filter", "min_exposure_sec"],
                                            "properties": {
                                                "req_id": {"type": "string"},
                                                "grid_id": {"type": "string"},
                                                "filter": {"type": "string"},
                                                "min_exposure_sec": {"type": "number"},
                                                "windows": {"type": "array",
                                                            "items": {"type": "array"}}}}}}}}}}},
                 "get": {"summary": "List plans with progress"}},
        "/api/devices": {"post": {"summary": "Register device", "requestBody": {
            "content": {"application/json": {"schema": {"type": "object",
                "required": ["device_id"],
                "properties": {"device_id": {"type": "string"}, "name": {"type": "string"},
                                "filters": {"type": "array", "items": {"type": "string"}},
                                "filter_change_sec": {"type": "number"},
                                "initial_filter": {"type": "string"},
                                "availability_windows": {"type": "array"},
                                "downtime_windows": {"type": "array"}}}}}}}},
        "/api/share-grants": {"post": {"summary": "Create group share agreement",
            "requestBody": {"content": {"application/json": {"schema": {"type": "object",
                "required": ["group_a", "group_b"],
                "properties": {"group_a": {"type": "string"}, "group_b": {"type": "string"},
                               "grid_id": {"type": "string"}, "filter": {"type": "string"},
                               "requirement_ids": {"type": "array"}}}}}}}},
        "/api/schedule": {"get": {"summary": "Remaining schedule + objective"},
                          "post": {"summary": "Re-run optimiser"}},
        "/api/shots/{shot_id}/start": {"post": {"summary": "Start receipt (device mutex)"}},
        "/api/shots/{shot_id}/result": {"post": {"summary": "Result/QC report"}},
        "/api/devices/{device_id}/downtime": {"post": {"summary": "Report downtime"}},
        "/api/archive-sites": {"post": {"summary": "Register archive site (dir + quota)",
                                        "requestBody": {"content": {"application/json": {"schema": {
                                            "type": "object", "required": ["site_id", "quota_bytes"],
                                            "properties": {
                                                "site_id": {"type": "string"},
                                                "quota_bytes": {"type": "integer"},
                                                "root_dir": {"type": "string"}}}}}}},
                               "get": {"summary": "List archive sites with usage"}},
        "/api/archive-sites/{site_id}/decommission": {
            "post": {"summary": "Start decommissioning the site"},
            "get": {"summary": "Decommission status"}},
        "/api/archive-sites/{site_id}/decommission/advance": {
            "post": {"summary": "Advance decommission by N steps (body: steps/all)"}},
        "/api/archives": {"post": {"summary": "Archive a raw frame: JSON "
                                              "{shot_id, sha256, sites, content_base64} or "
                                              "application/octet-stream with metadata in "
                                              "query/headers"},
                          "get": {"summary": "List raw-frame archives"}},
        "/api/archives/{archive_id}/content": {"get": {"summary": "Download verified raw frame"}},
        "/api/shots/{shot_id}/archive": {"get": {"summary": "Archive metadata for a shutter"},
                                         "post": {"summary": "Archive a raw frame for a shutter"}},
        "/api/transient/items": {
            "post": {"summary": "Submit/revise a transient candidate (item_id, positive revision, "
                                "shot_id, ra/dec degrees; revoke=true withdraws)",
                     "requestBody": {"content": {"application/json": {"schema": {
                         "type": "object",
                         "required": ["item_id", "revision", "shot_id", "ra", "dec"],
                         "properties": {
                             "item_id": {"type": "string"}, "revision": {"type": "integer", "minimum": 1},
                             "shot_id": {"type": "string"}, "ra": {"type": "number", "description": "RA in degrees"},
                             "dec": {"type": "number", "minimum": -90, "maximum": 90},
                             "revoke": {"type": "boolean"}}}}}}},
            "get": {"summary": "List candidate items with revision history and eligibility"}},
        "/api/transient/alerts": {"get": {"summary": "List immutable alert incarnations "
                                                      "(filters status/site_id/item_id)"}},
        "/api/transient/alerts/{alert_id}": {"get": {"summary": "Alert snapshot at issue with "
                                                                 "lineage successors/predecessors"}},
        "/api/transient/changes": {"get": {"summary": "Ordered recognition changes (?since=seq)"}},
        "/api/transient/changes/{seq}": {"get": {"summary": "One change with ended/created alerts "
                                                            "and merge/split lineage"}},
        "/api/transient/sites": {
            "post": {"summary": "Register a station with a fixed inclusive RA interval (wrap-aware)",
                     "requestBody": {"content": {"application/json": {"schema": {
                         "type": "object", "required": ["site_id", "ra_min", "ra_max"],
                         "properties": {"site_id": {"type": "string"}, "name": {"type": "string"},
                                        "ra_min": {"type": "number"}, "ra_max": {"type": "number"}}}}}}},
            "get": {"summary": "List transient stations"}},
        "/api/transient/sites/{site_id}/feed": {"get": {"summary": "Ordered site-scoped change feed "
                                                                    "(?since=cursor)"}},
        "/api/transient/followups": {
            "post": {"summary": "Register/补报 a station follow-up (station-generated id; "
                                "idempotent; conflict 409)"},
            "get": {"summary": "List follow-ups (filters site_id/status/item_id)"}},
        "/api/transient/followups/{followup_id}": {"get": {"summary": "Follow-up origin, local "
                                                                        "registration and current disposition"}},
        "/api/transient/overview": {"get": {"summary": "Transient subsystem counts and match rules"}},
        "/api/calibration/frames": {
            "post": {"summary": "Register a revisioned calibration frame "
                                "(completed + verifiably archived shutter, type/filter/device/window)"},
            "get": {"summary": "List calibration frames with revision history"}},
        "/api/calibration/frames/{cal_frame_id}": {"get": {"summary": "Calibration frame detail and revisions"}},
        "/api/calibration/frames/{cal_frame_id}/revoke": {"post": {"summary": "Idempotent revocation (new requests only)"}},
        "/api/calibration/recipes": {
            "post": {"summary": "Register a versioned recipe (new kind/params fingerprint = new revision)"},
            "get": {"summary": "List recipes with revision history"}},
        "/api/calibration/recipes/{recipe_id}": {"get": {"summary": "Recipe detail and revisions"}},
        "/api/calibration/recipes/{recipe_id}/revoke": {"post": {"summary": "Idempotent recipe revocation"}},
        "/api/calibration/requests": {
            "post": {"summary": "Submit/freeze a reproducible product request "
                                "(stable id, raw shots + explicit cal frame/rev each, recipe id/rev; idempotent)"},
            "get": {"summary": "List product requests (filter status)"}},
        "/api/calibration/requests/{request_id}": {"get": {"summary": "Request status, frozen provenance, attempts and products"}},
        "/api/calibration/requests/{request_id}/cancel": {"post": {"summary": "Admin-cancel a not-started request"}},
        "/api/calibration/requests/{request_id}/retry": {"post": {"summary": "Re-queue a failed request (frozen provenance unchanged)"}},
        "/api/calibration/requests/{request_id}/fail": {"post": {"summary": "Worker: report a retryable failure"}},
        "/api/calibration/requests/{request_id}/product": {"post": {"summary": "Worker: stream finished product (hash-verified atomic commit)"}},
        "/api/calibration/requests/{request_id}/product/content": {"get": {"summary": "Download the latest product for a request"}},
        "/api/calibration/worker/claim": {"post": {"summary": "Worker: atomically claim one queued request"}},
        "/api/calibration/products": {"get": {"summary": "List committed product versions"}},
        "/api/calibration/products/{product_id}": {"get": {"summary": "One product version with full provenance manifest"}},
        "/api/calibration/products/{product_id}/content": {"get": {"summary": "Download verified product bytes"}},
        "/api/calibration/diff": {"get": {"summary": "Explain differences between two products (?a=&b=)"}},
        "/api/calibration/overview": {"get": {"summary": "Calibration/product subsystem counts"}},
    },
}


# ---------------------------------------------------------------------------
# stdlib HTTP adapter
# ---------------------------------------------------------------------------

class ApiHandler(BaseHTTPRequestHandler):
    service: Optional[ObservatoryService] = None
    server_version = f"ObservatoryAPI/{VERSION}"

    def log_message(self, fmt: str, *args) -> None:  # concise stderr log
        sys.stderr.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

    def _send(self, status: int, payload: Any, headers: Optional[Dict[str, str]] = None) -> None:
        if headers is None:
            status, body, headers = json_response(status, payload)
        else:
            body = payload if isinstance(payload, bytes) else json.dumps(
                payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PUT,DELETE,OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type,X-Now,Authorization")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _read_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 32 * 1024 * 1024:
            raise ServiceError(413, "payload_too_large", "request body exceeds 32 MiB")
        raw = self.rfile.read(length)
        if not raw:
            return {}
        ctype = (self.headers.get("Content-Type") or "").lower()
        if "json" in ctype or raw[:1] in (b"{", b"["):
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise ServiceError(400, "invalid_json", f"invalid JSON body: {exc}")
            if isinstance(parsed, list):
                # Allow a bare list as a batch? Wrap not needed; reject object requirement.
                return {"_batch": parsed}
            return parsed if isinstance(parsed, dict) else {}
        # Form-encoded fallback.
        from urllib.parse import parse_qsl
        return {k: v for k, v in parse_qsl(raw.decode("utf-8", "replace"))}

    def _dispatch(self, method: str) -> None:
        assert self.service is not None
        try:
            parts = urlsplit(self.path)
            path = _norm_path(parts.path)
            query = parse_qs(parts.query, keep_blank_values=True)

            # Streaming raw-frame upload (any non-JSON content type).
            if method in ("POST", "PUT"):
                up = match_upload_path(method, path)
                ctype = (self.headers.get("Content-Type") or "").lower()
                if up is not None and "json" not in ctype:
                    length = int(self.headers.get("Content-Length") or -1)
                    if length < 0:
                        raise ArchiveError(411, "length_required",
                                           "Content-Length is required")
                    meta = upload_meta(up, query, self.headers.get)
                    status, view = self.service.archives.upload_stream(
                        meta, LimitedReader(self.rfile, length), length)
                    self._send(status, {"ok": True, "archive": view, **view})
                    return
                # Streaming worker product upload (hash-verified commit).
                pup = match_product_upload_path(method, path)
                if pup is not None and "json" not in ctype:
                    length = int(self.headers.get("Content-Length") or -1)
                    if length < 0:
                        raise CalibrationError(411, "length_required",
                                               "Content-Length is required")
                    flat_q = {k: v[0] if isinstance(v, list) and v else v
                              for k, v in query.items()}
                    worker_id = str(flat_q.get("worker_id")
                                    or self.headers.get("X-Worker-Id")
                                    or "anonymous-worker")
                    sha = flat_q.get("sha256") or self.headers.get("X-Content-Sha256")
                    view = self.service.calibration.complete_request(
                        pup["request_id"], worker_id,
                        LimitedReader(self.rfile, length), length,
                        declared_sha256=sha)
                    self._send(200, {"ok": True, "request": view, **view})
                    return

            # Streaming raw-frame download (hash-verified before responding).
            if method == "GET":
                key = match_download_path(method, path)
                if key is not None:
                    res = self.service.archives.open_content(key)
                    self.send_response(200)
                    for k, v in res["headers"].items():
                        self.send_header(k, v)
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    for chunk in res["chunks"]:
                        self.wfile.write(chunk)
                    return
                pkey = match_product_download_path(method, path)
                if pkey is not None:
                    res = self.service.calibration.open_product_content(pkey)
                    self.send_response(200)
                    for k, v in res["headers"].items():
                        self.send_header(k, v)
                    self.send_header("Access-Control-Allow-Origin", "*")
                    self.end_headers()
                    for chunk in res["chunks"]:
                        self.wfile.write(chunk)
                    return

            body = self._read_body()
            status, payload = handle_request(self.service, method, self.path, query, body)
            self._send(status, payload)
        except Exception as exc:  # noqa: BLE001 - last-resort boundary
            st, data, hdrs = error_response(exc)
            self._send(st, data, hdrs)

    def do_GET(self) -> None:
        self._dispatch("GET")

    def do_POST(self) -> None:
        self._dispatch("POST")

    def do_PUT(self) -> None:
        self._dispatch("PUT")

    def do_DELETE(self) -> None:
        self._dispatch("DELETE")

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PUT,DELETE,OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type,X-Now,Authorization")
        self.send_header("Content-Length", "0")
        self.end_headers()
