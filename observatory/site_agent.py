"""Persistent local station simulator for the transient handoff.

A :class:`SiteAgent` is the "local site" side of the feature.  It keeps its
own SQLite state under ``--state-dir`` (so the entry process can be killed
and restarted and everything — config, sync cursor, known alerts, locally
registered follow-ups — survives), and talks to the center with ordinary
synchronous JSON HTTP calls (stdlib ``urllib``).

Disconnect/recovery is simulated explicitly with a persisted link state
(``link online|offline``, also honoured via ``SITE_LINK=offline``): while the
link is down every network call raises :class:`LinkOffline` *before* touching
the socket, ``sync`` reports the gap and local follow-up registration keeps
working and is durably queued.  On the next online ``sync`` the agent pulls
the ordered site-scoped feed since its cursor, applies each complete change
unit, advances its local follow-up state machine (the same
continue/stop rule as the center), and uploads queued follow-ups for
center admission/reconciliation.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import timeutil as tu
from .transient import ra_in_interval

AGENT_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_alerts (
    alert_id TEXT PRIMARY KEY,
    change_seq INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    view_json TEXT NOT NULL DEFAULT '{}',
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_changes (
    seq INTEGER PRIMARY KEY,
    payload_json TEXT NOT NULL DEFAULT '{}',
    applied_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS agent_followups (
    followup_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    origin_alert_id TEXT NOT NULL,
    origin_revision INTEGER,
    local_registered_at REAL NOT NULL,
    note TEXT,
    status TEXT NOT NULL DEFAULT 'following',
    current_alert_id TEXT NOT NULL,
    stop_change_seq INTEGER,
    stop_reason TEXT,
    history_json TEXT NOT NULL DEFAULT '[]',
    reported INTEGER NOT NULL DEFAULT 0,
    center_json TEXT,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_agent_fu_status ON agent_followups(status);
"""


class LinkOffline(Exception):
    """Raised locally when the simulated station link is down."""


class SiteRemoteError(Exception):
    def __init__(self, status: int, code: str, message: str, details: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


class LocalConflict(Exception):
    """A local operation conflicts with the persisted record."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def new_local_followup_id(site_id: str) -> str:
    return f"fu_{site_id}_{uuid.uuid4().hex[:8]}"


class SiteAgent:
    """One station's durable local state and synchronous center client."""

    def __init__(self, state_dir: str | os.PathLike[str],
                 center_base: Optional[str] = None):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.state_dir / "site-state.sqlite3"
        self.conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(AGENT_SCHEMA)
        if center_base:
            self.meta_set("center_base", center_base.rstrip("/"))

    def close(self) -> None:
        self.conn.close()

    # ------------------------------------------------------------------
    # meta / link
    # ------------------------------------------------------------------
    def meta_get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = self.conn.execute("SELECT v FROM agent_meta WHERE k=?", (key,)).fetchone()
        return row["v"] if row else default

    def meta_set(self, key: str, value: Any) -> None:
        self.conn.execute(
            "INSERT INTO agent_meta(k,v) VALUES(?,?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (key, str(value)))
        self.conn.commit()

    @property
    def initialized(self) -> bool:
        return self.meta_get("initialized") == "1"

    @property
    def config(self) -> Dict[str, Any]:
        if not self.initialized:
            raise LocalConflict("not_initialized",
                                 "site state is not initialized; run `init` first")
        return {
            "center_base": self.meta_get("center_base", ""),
            "site_id": self.meta_get("site_id", ""),
            "name": self.meta_get("name", ""),
            "ra_min": float(self.meta_get("ra_min", "0")),
            "ra_max": float(self.meta_get("ra_max", "0")),
            "cursor": int(self.meta_get("cursor", "0") or 0),
        }

    def env_link_offline(self) -> bool:
        return os.environ.get("SITE_LINK", "").strip().lower() in {
            "offline", "down", "0", "false", "no"}

    def link_up(self) -> bool:
        if self.env_link_offline():
            return False
        return self.meta_get("link", "online") != "offline"

    def set_link(self, up: bool) -> Dict[str, Any]:
        self.meta_set("link", "online" if up else "offline")
        return {"link": "online" if up else "offline",
                "env_forced_offline": self.env_link_offline()}

    def link_status(self) -> Dict[str, Any]:
        return {"link": "online" if self.link_up() else "offline",
                "persisted": self.meta_get("link", "online"),
                "env_forced_offline": self.env_link_offline()}

    # ------------------------------------------------------------------
    # synchronous HTTP
    # ------------------------------------------------------------------
    def _request(self, method: str, path: str, body: Optional[dict] = None,
                 query: Optional[dict] = None, timeout: float = 20.0) -> Any:
        if not self.link_up():
            raise LinkOffline(f"simulated link is down (persisted link="
                              f"{self.meta_get('link', 'online')}, "
                              f"SITE_LINK={os.environ.get('SITE_LINK', '')!r})")
        base = self.meta_get("center_base", "")
        if not base:
            raise LocalConflict("center_not_configured", "center base URL is not configured")
        url = base + path
        if query:
            url += "?" + urllib.parse.urlencode({k: v for k, v in query.items()
                                                  if v is not None})
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
                err = payload.get("error", payload)
                raise SiteRemoteError(exc.code, err.get("code", "http_error"),
                                      err.get("message", raw[:300]),
                                      err.get("details"))
            except (json.JSONDecodeError, AttributeError):
                raise SiteRemoteError(exc.code, "http_error", raw[:300])
        except urllib.error.URLError as exc:
            raise SiteRemoteError(0, "center_unreachable", str(exc.reason))

    # ------------------------------------------------------------------
    # init / registration
    # ------------------------------------------------------------------
    def init(self, center_base: str, site_id: str, ra_min: float, ra_max: float,
             name: Optional[str] = None) -> Dict[str, Any]:
        center_base = center_base.rstrip("/")
        # Persist the center URL before the first synchronous call so that
        # every later invocation (a fresh process opening this state dir) can
        # reach the center without being told the URL again.
        self.meta_set("center_base", center_base)
        if self.initialized:
            cfg = self.config
            if cfg["site_id"] != site_id:
                raise LocalConflict("site_id_mismatch",
                                    f"state dir already belongs to {cfg['site_id']}; "
                                    f"refusing to reinitialize as {site_id}")
            # Restart-safe re-registration is idempotent at the center; the
            # local cursor and alerts are deliberately left untouched.
            reg = self._request("POST", "/api/transient/sites", {
                "site_id": site_id, "name": name or cfg["name"],
                "ra_min": cfg["ra_min"], "ra_max": cfg["ra_max"]})
            return {"initialized": True, "already": True,
                    "site": reg.get("site"), "link": self.link_status(),
                    "cursor": cfg["cursor"],
                    "local_alerts": self.count_alerts(active_only=True)}

        reg = self._request("POST", "/api/transient/sites", {
            "site_id": site_id, "name": name or site_id,
            "ra_min": ra_min, "ra_max": ra_max})
        now = time.time()
        self.meta_set("site_id", site_id)
        self.meta_set("name", name or site_id)
        self.meta_set("ra_min", float(ra_min))
        self.meta_set("ra_max", float(ra_max))
        self.meta_set("link", "online")
        latest = int(reg.get("latest_seq") or 0)
        self.meta_set("cursor", latest)
        for av in reg.get("active_alerts", []):
            self.conn.execute(
                """INSERT OR REPLACE INTO agent_alerts(alert_id,change_seq,status,view_json,updated_at)
                   VALUES(?,?, 'active', ?, ?)""",
                (av["alert_id"], int(av.get("change_seq") or 0),
                 json.dumps(av, ensure_ascii=False), now))
        self.conn.commit()
        self.meta_set("initialized", "1")
        return {"initialized": True, "already": False,
                "site": reg.get("site"), "latest_seq": latest,
                "cursor": latest,
                "seeded_alerts": [a["alert_id"] for a in reg.get("active_alerts", [])],
                "link": self.link_status()}

    # ------------------------------------------------------------------
    # alerts / changes application
    # ------------------------------------------------------------------
    def _upsert_alert_view(self, av: dict, now: float) -> None:
        self.conn.execute(
            """INSERT INTO agent_alerts(alert_id,change_seq,status,view_json,updated_at)
               VALUES(?,?,?,?,?)
               ON CONFLICT(alert_id) DO UPDATE SET change_seq=excluded.change_seq,
                 status=excluded.status, view_json=excluded.view_json,
                 updated_at=excluded.updated_at""",
            (av["alert_id"], int(av.get("change_seq") or 0), av.get("status", "active"),
             json.dumps(av, ensure_ascii=False), now))

    def get_local_alert(self, alert_id: str) -> Optional[dict]:
        row = self.conn.execute("SELECT * FROM agent_alerts WHERE alert_id=?",
                                 (alert_id,)).fetchone()
        return json.loads(row["view_json"]) if row else None

    def list_alerts(self, active_only: bool = True) -> List[dict]:
        sql = "SELECT view_json FROM agent_alerts"
        if active_only:
            sql += " WHERE status='active'"
        sql += " ORDER BY change_seq DESC, alert_id"
        return [json.loads(r["view_json"]) for r in self.conn.execute(sql).fetchall()]

    def count_alerts(self, active_only: bool = True) -> int:
        sql = "SELECT COUNT(*) AS c FROM agent_alerts"
        if active_only:
            sql += " WHERE status='active'"
        return int(self.conn.execute(sql).fetchone()["c"])

    def _apply_change(self, ch: dict, now: float) -> List[str]:
        """Apply one complete site-scoped change and advance local follow-ups.

        Returns the follow-up ids whose disposition changed in this change.
        """
        seq = int(ch["seq"])
        changed_fu: List[str] = []
        for av in ch.get("created", []):
            self._upsert_alert_view(av, now)
        for av in ch.get("ended", []):
            self._upsert_alert_view(av, now)
        self.conn.execute(
            "INSERT OR REPLACE INTO agent_changes(seq,payload_json,applied_at) VALUES(?,?,?)",
            (seq, json.dumps(ch, ensure_ascii=False), now))

        fus = self.conn.execute("SELECT * FROM agent_followups").fetchall()
        ended_ids = {a["alert_id"] for a in ch.get("ended", [])}
        created_views = {a["alert_id"]: a for a in ch.get("created", [])}
        cfg = self.config
        for fu in fus:
            history = json.loads(fu["history_json"] or "[]")
            if fu["status"] == "should_stop":
                continue  # frozen: no late notification revives it
            current = fu["current_alert_id"]
            if current not in ended_ids:
                continue
            choice = None
            for e in ch.get("lineage", []):
                if e.get("from_alert_id") != current:
                    continue
                to_id = e.get("to_alert_id")
                av = created_views.get(to_id)
                if av is None:
                    continue
                item = next((it for it in av.get("items", [])
                             if it["item_id"] == fu["item_id"]), None)
                if item is None:
                    continue
                if not ra_in_interval(item["ra"], cfg["ra_min"], cfg["ra_max"]):
                    continue
                choice = (to_id, e, item)
                break
            if choice is None:
                reason = self._local_stop_reason(current, fu["item_id"], ch)
                history.append({"seq": seq, "change_seq": seq, "kind": "stop",
                                "from_alert_id": current, "to_alert_id": None,
                                "reason": f"continuity broken at change {seq}: {reason}",
                                "reason_code": reason,
                                "at": now, "at_iso": tu.isoformat(now)})
                self.conn.execute(
                    """UPDATE agent_followups SET status='should_stop',
                           stop_change_seq=?, stop_reason=?, history_json=?, updated_at=?
                       WHERE followup_id=?""",
                    (seq, reason, json.dumps(history, ensure_ascii=False), now,
                     fu["followup_id"]))
                changed_fu.append(fu["followup_id"])
            else:
                to_id, edge, item = choice
                history.append({
                    "seq": seq, "change_seq": seq, "kind": "continue",
                    "from_alert_id": current, "to_alert_id": to_id,
                    "relation": edge.get("relation"),
                    "shared_item_ids": edge.get("shared_item_ids", []),
                    "revision": item.get("revision"),
                    "reason": f"continues into {to_id} ({edge.get('relation')})",
                    "at": now, "at_iso": tu.isoformat(now)})
                self.conn.execute(
                    """UPDATE agent_followups SET current_alert_id=?,
                           history_json=?, updated_at=? WHERE followup_id=?""",
                    (to_id, json.dumps(history, ensure_ascii=False), now,
                     fu["followup_id"]))
                changed_fu.append(fu["followup_id"])
        return changed_fu

    @staticmethod
    def _local_stop_reason(current: str, item_id: str, ch: dict) -> str:
        out_edges = [e for e in ch.get("lineage", [])
                     if e.get("from_alert_id") == current]
        if not out_edges:
            return "branch_ended_no_successor"
        for e in out_edges:
            to = next((a for a in ch.get("created", [])
                       if a["alert_id"] == e.get("to_alert_id")), None)
            if to is None:
                continue
            if any(it["item_id"] == item_id for it in to.get("items", [])):
                return "item_out_of_coverage"
        return "item_not_in_successor_branch"

    def sync(self) -> Dict[str, Any]:
        """Pull changes, apply them, and flush queued follow-ups."""
        if not self.initialized:
            raise LocalConflict("not_initialized", "run `init` before sync")
        cfg = self.config
        if not self.link_up():
            pending = self.conn.execute(
                "SELECT COUNT(*) AS c FROM agent_followups WHERE reported=0").fetchone()["c"]
            return {"synced": False, "offline": True,
                    "message": "link down; no synchronization attempted",
                    "cursor": cfg["cursor"], "pending_followups": pending,
                    "link": self.link_status()}

        since = cfg["cursor"]
        feed = self._request("GET",
                             f"/api/transient/sites/{urllib.parse.quote(cfg['site_id'])}"
                             f"/feed", query={"since": since})
        now = time.time()
        changed_fus: List[str] = []
        new_cursor = int(feed.get("latest_seq") or since)
        # Apply every projected change and advance the cursor in one local
        # transaction so a restart can never skip or double-apply a change.
        with self.conn:
            for ch in feed.get("changes", []):
                changed_fus.extend(self._apply_change(ch, now))
            self.conn.execute(
                "INSERT INTO agent_meta(k,v) VALUES('cursor',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(new_cursor),))
        uploaded, upload_errors = self._upload_pending()
        return {
            "synced": True, "offline": False,
            "since": since, "cursor": new_cursor,
            "changes_applied": len(feed.get("changes", [])),
            "change_seqs": [c["seq"] for c in feed.get("changes", [])],
            "followups_advanced": sorted(set(changed_fus)),
            "followups_uploaded": uploaded,
            "upload_errors": upload_errors,
            "latest_seq": feed.get("latest_seq"),
            "link": self.link_status(),
            "followups": [self.followup_view(r["followup_id"])
                          for r in self.conn.execute(
                              "SELECT followup_id FROM agent_followups ORDER BY created_at")],
        }

    def _upload_pending(self) -> tuple[List[str], List[dict]]:
        rows = self.conn.execute(
            "SELECT * FROM agent_followups WHERE reported=0 ORDER BY created_at").fetchall()
        uploaded: List[str] = []
        errors: List[dict] = []
        for fu in rows:
            payload = {
                "followup_id": fu["followup_id"],
                "site_id": fu["site_id"],
                "alert_id": fu["origin_alert_id"],
                "item_id": fu["item_id"],
                "revision": fu["origin_revision"],
                "registered_at": fu["local_registered_at"],
                "note": fu["note"],
                "offline": True,
                "source": "site-agent",
            }
            try:
                res = self._request("POST", "/api/transient/followups", payload)
            except (SiteRemoteError, LinkOffline) as exc:
                errors.append({"followup_id": fu["followup_id"],
                               "code": getattr(exc, "code", "link_offline"),
                               "message": str(exc)})
                continue
            fv = res.get("followup", {})
            now = time.time()
            self.conn.execute(
                """UPDATE agent_followups SET reported=1, center_json=?,
                       status=?, current_alert_id=?, stop_change_seq=?, stop_reason=?,
                       updated_at=? WHERE followup_id=?""",
                (json.dumps(fv, ensure_ascii=False), fv.get("status", "following"),
                 fv.get("current_alert_id"),
                 (fv.get("stop") or {}).get("change_seq") if fv.get("stop") else None,
                 (fv.get("stop") or {}).get("reason") if fv.get("stop") else None,
                 now, fu["followup_id"]))
            self.conn.commit()
            uploaded.append(fu["followup_id"])
        return uploaded, errors

    # ------------------------------------------------------------------
    # local follow-up registration (works offline)
    # ------------------------------------------------------------------
    def register_followup(self, item_id: str, alert_id: Optional[str] = None,
                         followup_id: Optional[str] = None,
                         note: Optional[str] = None) -> Dict[str, Any]:
        if not self.initialized:
            raise LocalConflict("not_initialized", "run `init` before registering follow-ups")
        cfg = self.config
        fid = followup_id or new_local_followup_id(cfg["site_id"])
        existing = self.conn.execute(
            "SELECT * FROM agent_followups WHERE followup_id=?", (fid,)).fetchone()
        if existing is not None:
            if (existing["site_id"] == cfg["site_id"]
                    and existing["item_id"] == item_id
                    and existing["origin_alert_id"] == alert_id):
                view = self.followup_view(fid)
                view["idempotent"] = True
                return view
            raise LocalConflict(
                "followup_conflict",
                f"local follow-up id {fid} already records a different origin "
                f"(item={existing['item_id']}, alert={existing['origin_alert_id']})")

        if alert_id is None:
            matches = [a for a in self.list_alerts(active_only=True)
                       if any(it["item_id"] == item_id for it in a.get("items", []))]
            if len(matches) != 1:
                raise LocalConflict(
                    "alert_resolution_failed",
                    f"item {item_id} is in {len(matches)} local current alerts; "
                    "pass --alert explicitly")
            alert_id = matches[0]["alert_id"]
        alert = self.get_local_alert(alert_id)
        if alert is None:
            raise LocalConflict("alert_not_synced",
                                f"alert {alert_id} is not in the local synced state; "
                                "run `sync` first")
        if alert.get("status") != "active":
            raise LocalConflict("alert_not_active",
                                f"alert {alert_id} is ended in the local view; choose a "
                                "current alert")
        item = next((it for it in alert.get("items", []) if it["item_id"] == item_id), None)
        if item is None:
            raise LocalConflict("item_not_in_alert",
                                f"alert {alert_id} does not contain item {item_id}")
        if not ra_in_interval(item["ra"], cfg["ra_min"], cfg["ra_max"]):
            raise LocalConflict("item_out_of_coverage",
                                f"item {item_id} RA {item['ra']} outside local coverage")

        now = time.time()
        history = [{
            "seq": 0, "change_seq": 0, "kind": "registered",
            "from_alert_id": None, "to_alert_id": alert_id,
            "reason": f"local station registration on {item_id} from {alert_id}",
            "at": now, "at_iso": tu.isoformat(now),
            "offline": not self.link_up(),
        }]
        self.conn.execute(
            """INSERT INTO agent_followups(followup_id,site_id,item_id,origin_alert_id,
                   origin_revision,local_registered_at,note,status,current_alert_id,
                   history_json,reported,payload_json,created_at,updated_at)
               VALUES(?,?,?,?,?,?,?, 'following', ?, ?, 0, ?, ?, ?)""",
            (fid, cfg["site_id"], item_id, alert_id, item.get("revision"), now, note,
             alert_id, json.dumps(history, ensure_ascii=False),
             json.dumps({"item_id": item_id, "alert_id": alert_id, "note": note},
                        ensure_ascii=False), now, now))
        self.conn.commit()
        view = self.followup_view(fid)
        view["idempotent"] = False
        view["registered_offline"] = not self.link_up()
        return view

    def followup_view(self, fid: str) -> Dict[str, Any]:
        row = self.conn.execute(
            "SELECT * FROM agent_followups WHERE followup_id=?", (fid,)).fetchone()
        if row is None:
            raise LocalConflict("followup_not_found", f"unknown local follow-up {fid}")
        history = json.loads(row["history_json"] or "[]")
        center_raw = row["center_json"]
        center = json.loads(center_raw) if center_raw else None
        origin_alert = self.get_local_alert(row["origin_alert_id"])
        current_alert = self.get_local_alert(row["current_alert_id"])
        return {
            "followup_id": row["followup_id"],
            "id": row["followup_id"],
            "site_id": row["site_id"],
            "item_id": row["item_id"],
            "note": row["note"],
            "status": row["status"],
            "state": row["status"],
            "should_stop": row["status"] == "should_stop",
            "current_alert_id": row["current_alert_id"] if row["status"] == "following" else None,
            "origin": {
                "alert_id": row["origin_alert_id"],
                "origin_revision": row["origin_revision"],
                "alert": origin_alert,
                "local_registered_at": tu.isoformat(row["local_registered_at"]),
                "local_registered_epoch": row["local_registered_at"],
            },
            "stop": ({"change_seq": row["stop_change_seq"], "reason": row["stop_reason"]}
                     if row["status"] == "should_stop" else None),
            "history": history,
            "reported_to_center": bool(row["reported"]),
            "center_disposition": (center or {}).get("disposition") if center else None,
            "center_current_alert_id": (center or {}).get("current_alert_id") if center else None,
            "center_stop": (center or {}).get("stop") if center else None,
            "created_at": tu.isoformat(row["created_at"]),
            "updated_at": tu.isoformat(row["updated_at"]),
        }

    def list_followups(self, status: Optional[str] = None) -> List[Dict[str, Any]]:
        sql = "SELECT followup_id FROM agent_followups"
        params: list = []
        if status in ("following", "should_stop"):
            sql += " WHERE status=?"
            params.append(status)
        sql += " ORDER BY created_at, followup_id"
        return [self.followup_view(r["followup_id"])
                for r in self.conn.execute(sql, tuple(params)).fetchall()]

    def status(self) -> Dict[str, Any]:
        cfg = self.config if self.initialized else None
        fu_rows = self.conn.execute(
            "SELECT status, COUNT(*) AS c, SUM(CASE WHEN reported=0 THEN 1 ELSE 0 END) AS pending "
            "FROM agent_followups GROUP BY status").fetchall()
        return {
            "state_dir": str(self.state_dir),
            "db_path": str(self.db_path),
            "initialized": self.initialized,
            "config": cfg,
            "link": self.link_status(),
            "local_active_alerts": self.count_alerts(True),
            "local_all_alerts": self.count_alerts(False),
            "applied_changes": int(self.conn.execute(
                "SELECT COUNT(*) AS c FROM agent_changes").fetchone()["c"]),
            "followups": {r["status"]: int(r["c"]) for r in fu_rows},
            "pending_uploads": int(sum(int(r["pending"] or 0) for r in fu_rows)),
        }
