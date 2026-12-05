"""Transient discovery alerts and site follow-up handoff (v1.2).

This module adds the transient-observation layer on top of the shared SQLite
store.  It is deliberately self-contained (only the stdlib + the existing
:class:`~observatory.storage.Store`):

* **Candidate items** are submitted/revised by a measurement-item id
  (``item_id``) with a fixed shutter id, a positive integer revision and
  RA/Dec in degrees.  Versioning rules:
    - identical ``(item_id, revision, content)`` resubmission returns the
      original acceptance;
    - same revision with different content is rejected (``409``);
    - a late lower revision cannot overwrite a higher one (``409``);
    - a higher revision with ``revoke=true`` withdraws the item.
* **Recognition** uses only the latest revision of each item when it is not
  revoked and its fixed shutter currently has positive valid (QC-qualified)
  exposure.  Item time is the shutter's actual start.  Two items are linked
  when their great-circle separation is at most 30 arcsec *and* their times
  differ by at most 120 s; edges close under transitive closure and the
  angular test wraps correctly across RA=0.  Every connected component with
  at least two distinct devices becomes an alert.
* **Alert incarnations** are immutable snapshots.  Each recognition pass
  that changes the basis appends one monotonic :class:`Change`; alerts whose
  basis is unchanged keep their id.  Old alerts stay queryable by id with
  their at-issue content and carry lineage to the new alerts that succeed
  them when they share items (``continue`` / ``merge`` / ``split``); alerts
  without a successor are explicitly ended.
* **Stations** register one fixed inclusive RA interval (wrap-aware).  A
  station feed is the ordered, site-projected view of changes: an alert is
  sent only when one of its items lies in the interval, and the invalidation
  and continuation of one correction affecting the station are delivered as
  one complete change unit.  Registration also returns the alerts that
  already exist.
* **Follow-ups** are started at a station on an in-coverage item of a
  currently synced alert; local registration works offline and carries the
  station-generated follow-up id plus the origin alert/item.  On
  reconnection the follow-up is reported to the center, which admits it when
  it was valid against the immutable origin and replays the missed change
  history to answer "which branch to follow now or should stop".  A single
  failed continuity step freezes the follow-up as ``should_stop`` forever;
  duplicate reports are idempotent and conflicting payloads never overwrite
  the original record.
"""
from __future__ import annotations

import hashlib
import json
import math
import time
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from . import timeutil as tu
from .model import first_key
from .storage import Store, new_id

MATCH_ARCSEC = 30.0
MATCH_TIME_SEC = 120.0
EPS_DEG = 1e-9
EPS_SEC = 1e-6

REVOKE_WORDS = {
    "revoke", "revoked", "revocation", "withdraw", "withdrawn", "cancel",
    "cancelled", "canceled", "retract", "deleted", "delete", "remove",
    "撤销", "撤回", "作废", "取消",
}


class TransientError(Exception):
    """Domain error carrying an HTTP status, machine code and details."""

    def __init__(self, status: int, code: str, message: str,
                 details: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


TRANSIENT_SCHEMA = """
CREATE TABLE IF NOT EXISTS tr_item_revisions (
    item_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    action TEXT NOT NULL DEFAULT 'report',
    shot_id TEXT,
    ra REAL,
    dec REAL,
    content_hash TEXT NOT NULL,
    body_json TEXT NOT NULL DEFAULT '{}',
    accept_json TEXT NOT NULL DEFAULT '{}',
    accepted_at REAL NOT NULL,
    PRIMARY KEY (item_id, revision)
);
CREATE INDEX IF NOT EXISTS idx_tr_items_item ON tr_item_revisions(item_id);

CREATE TABLE IF NOT EXISTS tr_changes (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    at REAL NOT NULL,
    reason TEXT NOT NULL,
    ref TEXT,
    summary_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS tr_alerts (
    alert_id TEXT PRIMARY KEY,
    change_seq INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','ended')),
    basis_hash TEXT NOT NULL,
    alert_key TEXT NOT NULL,
    item_ids_json TEXT NOT NULL DEFAULT '[]',
    device_ids_json TEXT NOT NULL DEFAULT '[]',
    snapshot_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    ended_at REAL,
    end_change_seq INTEGER,
    end_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_tr_alerts_status ON tr_alerts(status);
CREATE INDEX IF NOT EXISTS idx_tr_alerts_change ON tr_alerts(change_seq);

CREATE TABLE IF NOT EXISTS tr_lineage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    change_seq INTEGER NOT NULL,
    from_alert_id TEXT NOT NULL,
    to_alert_id TEXT NOT NULL,
    relation TEXT NOT NULL CHECK (relation IN ('continue','merge','split')),
    shared_item_ids_json TEXT NOT NULL DEFAULT '[]',
    UNIQUE(change_seq, from_alert_id, to_alert_id)
);
CREATE INDEX IF NOT EXISTS idx_tr_lineage_change ON tr_lineage(change_seq);
CREATE INDEX IF NOT EXISTS idx_tr_lineage_from ON tr_lineage(from_alert_id);
CREATE INDEX IF NOT EXISTS idx_tr_lineage_to ON tr_lineage(to_alert_id);

CREATE TABLE IF NOT EXISTS tr_sites (
    site_id TEXT PRIMARY KEY,
    name TEXT,
    ra_min REAL NOT NULL,
    ra_max REAL NOT NULL,
    wrap INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS tr_followups (
    followup_id TEXT PRIMARY KEY,
    site_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    origin_alert_id TEXT NOT NULL,
    origin_revision INTEGER,
    local_registered_at REAL,
    note TEXT,
    payload_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'following'
        CHECK (status IN ('following','should_stop')),
    current_alert_id TEXT,
    stop_change_seq INTEGER,
    stop_reason TEXT,
    processed_seq INTEGER NOT NULL DEFAULT 0,
    reported_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tr_fu_site ON tr_followups(site_id);
CREATE INDEX IF NOT EXISTS idx_tr_fu_item ON tr_followups(item_id);
CREATE INDEX IF NOT EXISTS idx_tr_fu_status ON tr_followups(status);

CREATE TABLE IF NOT EXISTS tr_followup_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    followup_id TEXT NOT NULL,
    seq INTEGER NOT NULL DEFAULT 0,
    kind TEXT NOT NULL,
    from_alert_id TEXT,
    to_alert_id TEXT,
    reason TEXT,
    detail_json TEXT NOT NULL DEFAULT '{}',
    at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tr_fu_events_fu ON tr_followup_events(followup_id, event_id);
"""


# ---------------------------------------------------------------------------
# Geometry / canonical helpers
# ---------------------------------------------------------------------------

def normalize_ra(ra: float) -> float:
    """Normalise a right-ascension in degrees to [0, 360)."""
    r = float(ra)
    if not math.isfinite(r):
        raise ValueError("ra must be a finite number of degrees")
    return r % 360.0


def normalize_ra_endpoint(value: float) -> float:
    """Normalise a registered interval endpoint.

    Like :func:`normalize_ra` but preserves an explicit ``360`` upper bound
    so a full-sky interval ``[0, 360]`` stays a normal non-wrapping range.
    """
    r = float(value)
    if not math.isfinite(r):
        raise ValueError("ra endpoint must be a finite number of degrees")
    if r == 360.0:
        return 360.0
    return r % 360.0


def angular_sep_arcsec(ra1: float, dec1: float, ra2: float, dec2: float) -> float:
    """Great-circle separation in arcseconds, correct across RA=0."""
    ra1r = math.radians(normalize_ra(ra1))
    ra2r = math.radians(normalize_ra(ra2))
    d_dec = math.radians(float(dec2) - float(dec1))
    # Wrap the RA delta into [-pi, pi] so 359.999 vs 0.001 is ~7.2 arcsec.
    d_ra = (ra2r - ra1r + math.pi) % (2.0 * math.pi) - math.pi
    lat1 = math.radians(float(dec1))
    lat2 = math.radians(float(dec2))
    a = (math.sin(d_dec / 2.0) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin(d_ra / 2.0) ** 2)
    a = min(1.0, max(0.0, a))
    return math.degrees(2.0 * math.asin(math.sqrt(a))) * 3600.0


def ra_in_interval(ra: float, ra_min: float, ra_max: float) -> bool:
    """Inclusive RA interval test; ``ra_min > ra_max`` means wrap through 0."""
    r = normalize_ra(ra)
    lo, hi = float(ra_min), float(ra_max)
    if lo <= hi:
        return lo - EPS_DEG <= r <= hi + EPS_DEG
    return r >= lo - EPS_DEG or r <= hi + EPS_DEG


def canonical_hash(core: Any) -> str:
    blob = json.dumps(core, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _positive_revision(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("revision must be a positive integer, not a boolean")
    if isinstance(value, int):
        rev = value
    elif isinstance(value, float):
        if not value.is_integer():
            raise ValueError("revision must be a positive integer")
        rev = int(value)
    elif isinstance(value, str):
        s = value.strip()
        if not s.isdigit():
            raise ValueError("revision must be a positive integer")
        rev = int(s)
    else:
        raise ValueError("revision must be a positive integer")
    if rev < 1:
        raise ValueError("revision must be a positive integer (>= 1)")
    return rev


def _is_revoke_body(body: dict) -> bool:
    flag = first_key(body, ["revoke", "revoked", "is_revoke", "is_revoked",
                            "withdraw", "withdrawn", "cancel", "cancelled"])
    if isinstance(flag, bool):
        return flag
    if isinstance(flag, (int, float)) and not isinstance(flag, bool):
        return flag != 0
    if isinstance(flag, str) and flag.strip().lower() in {"1", "true", "yes", "y", "revoke"}:
        return True
    action = first_key(body, ["action", "type", "kind", "op", "operation"])
    if isinstance(action, str) and action.strip().lower() in REVOKE_WORDS:
        return True
    status = first_key(body, ["status", "state"])
    if isinstance(status, str) and status.strip().lower() in REVOKE_WORDS:
        return True
    return False


class _UnionFind:
    def __init__(self, n: int):
        self.parent = list(range(n))
        self.size = [1] * n

    def find(self, x: int) -> int:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return
        if self.size[ra] < self.size[rb]:
            ra, rb = rb, ra
        self.parent[rb] = ra
        self.size[ra] += self.size[rb]


def cluster_items(items: List[Dict[str, Any]]) -> List[List[Dict[str, Any]]]:
    """Connected components under the 30 arcsec / 120 s pairwise rule.

    Edges are pairwise and closure is transitive (an item may bridge two
    groups that are individually too far apart).
    """
    n = len(items)
    uf = _UnionFind(n)
    edges: List[Tuple[int, int, float, float]] = []
    for i in range(n):
        for j in range(i + 1, n):
            a, b = items[i], items[j]
            sep = angular_sep_arcsec(a["ra"], a["dec"], b["ra"], b["dec"])
            dt = abs(float(a["time_epoch"]) - float(b["time_epoch"]))
            if sep <= MATCH_ARCSEC + 1e-9 and dt <= MATCH_TIME_SEC + EPS_SEC:
                uf.union(i, j)
                edges.append((i, j, sep, dt))
    groups: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
    for idx, it in enumerate(items):
        groups[uf.find(idx)].append(it)
    out = [sorted(g, key=lambda x: (x["item_id"], x["revision"]))
           for g in groups.values()]
    out.sort(key=lambda g: min(it["item_id"] for it in g))
    return out


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------

class TransientService:
    """Center-side transient recognition, alerts, stations and follow-ups."""

    def __init__(self, store: Store):
        self.store = store
        with store.lock:
            store.conn.executescript(TRANSIENT_SCHEMA)

    # ------------------------------------------------------------------
    # Candidate item ingestion / versioning
    # ------------------------------------------------------------------
    def submit_item(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        if not isinstance(body, dict):
            raise TransientError(400, "bad_request", "body must be a JSON object")
        now = now or tu.now_epoch()
        item_id = first_key(body, ["item_id", "itemId", "item", "candidate_id",
                                   "candidateId", "discovery_id", "discoveryId",
                                   "测项编号", "测项", "编号"])
        if item_id is None or str(item_id).strip() == "":
            raise TransientError(400, "item_id_required",
                                 "transient item requires item_id (测项编号)")
        item_id = str(item_id).strip()
        try:
            revision = _positive_revision(first_key(
                body, ["revision", "revision_number", "rev", "rev_no",
                       "revisionNo", "修订号", "修订"]))
        except ValueError as exc:
            raise TransientError(400, "invalid_revision", str(exc))
        revoke = _is_revoke_body(body)
        action = "revoke" if revoke else "report"

        shot_id = first_key(body, ["shot_id", "shotId", "shutter_id", "shutterId",
                                   "shutter", "shot", "快门ID", "快门"])
        shot_id = str(shot_id).strip() if shot_id is not None and str(shot_id).strip() else None

        ra = dec = None
        if not revoke or first_key(body, ["ra", "ra_deg", "ra_degrees", "raDeg",
                                          "right_ascension", "赤经"]) is not None:
            ra_raw = first_key(body, ["ra", "ra_deg", "ra_degrees", "raDeg",
                                      "right_ascension", "ra_degree", "赤经"])
            if ra_raw is None:
                raise TransientError(400, "ra_required",
                                     "candidate requires ra in degrees (赤经)")
            try:
                ra = normalize_ra(ra_raw)
            except (TypeError, ValueError) as exc:
                raise TransientError(400, "invalid_ra", f"invalid ra: {exc}")
        if not revoke or first_key(body, ["dec", "dec_deg", "dec_degrees", "decDeg",
                                          "declination", "decl", "赤纬"]) is not None:
            dec_raw = first_key(body, ["dec", "dec_deg", "dec_degrees", "decDeg",
                                       "declination", "decl", "dec_degree", "赤纬"])
            if dec_raw is None:
                raise TransientError(400, "dec_required",
                                     "candidate requires dec in degrees (赤纬)")
            try:
                dec = float(dec_raw)
                if not math.isfinite(dec) or not -90.0 <= dec <= 90.0:
                    raise ValueError("dec must be within [-90, 90] degrees")
            except (TypeError, ValueError) as exc:
                raise TransientError(400, "invalid_dec", f"invalid dec: {exc}")

        core = {"action": action, "shot_id": shot_id,
                "ra": None if ra is None else round(ra, 10),
                "dec": None if dec is None else round(dec, 10)}
        content_hash = canonical_hash(core)

        with self.store.transaction(immediate=True):
            existing = self.store.query_one(
                "SELECT * FROM tr_item_revisions WHERE item_id=? AND revision=?",
                (item_id, revision))
            if existing is not None:
                if existing["content_hash"] == content_hash:
                    acceptance = json.loads(existing["accept_json"] or "{}")
                    self.store.log_event("transient_item_duplicate", item_id,
                                         {"revision": revision, "acceptance_id": acceptance.get("acceptance_id")})
                    return {
                        "created": False, "idempotent": True,
                        "acceptance": acceptance,
                        "acceptance_id": acceptance.get("acceptance_id"),
                        "item": self.item_view(item_id),
                        "change": None,
                        "alerts": self.active_alerts_for_item(item_id),
                    }
                raise TransientError(
                    409, "revision_content_conflict",
                    f"item {item_id} revision {revision} already exists with different content; "
                    "same revision cannot be changed",
                    details={"item_id": item_id, "revision": revision,
                             "existing_content_hash": existing["content_hash"],
                             "submitted_content_hash": content_hash})

            latest = self.store.query_one(
                "SELECT MAX(revision) AS m FROM tr_item_revisions WHERE item_id=?",
                (item_id,))
            max_rev = int(latest["m"]) if latest and latest["m"] is not None else 0
            if revision < max_rev:
                raise TransientError(
                    409, "stale_revision",
                    f"item {item_id} already has revision {max_rev}; "
                    f"late revision {revision} cannot overwrite it",
                    details={"item_id": item_id, "revision": revision,
                             "latest_revision": max_rev})

            # One item is fixedly tied to one actually-exposed shutter.
            prior = self.store.query_one(
                "SELECT shot_id FROM tr_item_revisions WHERE item_id=? "
                "AND shot_id IS NOT NULL ORDER BY revision DESC LIMIT 1",
                (item_id,))
            fixed_shot = prior["shot_id"] if prior else None
            if shot_id is None and fixed_shot is not None:
                shot_id = fixed_shot  # revoke revisions may omit the shutter
            if shot_id is not None and fixed_shot is not None and shot_id != fixed_shot:
                raise TransientError(
                    409, "item_shot_fixed",
                    f"item {item_id} is fixed to shutter {fixed_shot}; "
                    f"revision {revision} cites {shot_id}",
                    details={"item_id": item_id, "fixed_shot_id": fixed_shot,
                             "submitted_shot_id": shot_id})

            shot_row = None
            if shot_id is not None:
                shot_row = self.store.get_shot(shot_id)
                if shot_row is None:
                    raise TransientError(404, "shot_not_found",
                                         f"unknown shutter {shot_id}")
                if not shot_row.get("actual_start") and shot_row.get("status") == "planned":
                    raise TransientError(
                        409, "shot_not_exposed",
                        f"shutter {shot_id} has no actual start yet; a candidate "
                        "must reference an already-exposed shutter")

            acceptance_id = new_id("ac")
            accepted_at = now
            self.store.execute(
                """INSERT INTO tr_item_revisions(item_id,revision,action,shot_id,ra,dec,
                       content_hash,body_json,accept_json,accepted_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (item_id, revision, action, shot_id, ra, dec, content_hash,
                 json.dumps(body, ensure_ascii=False, default=str), "{}", accepted_at))

            change = self._reevaluate_locked(
                reason="item_submission", ref=f"{item_id}#{revision}:{action}", now=now)

            acceptance = {
                "acceptance_id": acceptance_id,
                "item_id": item_id,
                "revision": revision,
                "action": action,
                "shot_id": shot_id,
                "ra": ra, "dec": dec,
                "accepted_at": tu.isoformat(accepted_at),
                "accepted_epoch": accepted_at,
                "idempotent": False,
                "change_seq": change["seq"] if change else None,
                "change": change,
            }
            self.store.execute(
                "UPDATE tr_item_revisions SET accept_json=? WHERE item_id=? AND revision=?",
                (json.dumps(acceptance, ensure_ascii=False), item_id, revision))
            self.store.log_event("transient_item_accepted", item_id,
                                 {"revision": revision, "action": action,
                                  "acceptance_id": acceptance_id,
                                  "change_seq": acceptance["change_seq"]})
            return {
                "created": True, "idempotent": False,
                "acceptance": acceptance,
                "acceptance_id": acceptance_id,
                "item": self.item_view(item_id),
                "change": change,
                "alerts": self.active_alerts_for_item(item_id),
            }

    # ------------------------------------------------------------------
    # Recognition inputs
    # ------------------------------------------------------------------
    def _shot_valid_sec(self, shot: dict) -> Tuple[float, Optional[bool], Optional[str]]:
        """Current valid exposure seconds of a shutter (QC-adjusted)."""
        q = shot.get("qualified_sec")
        if q is not None:
            return max(0.0, float(q)), (bool(shot["qc_passed"]) if shot.get("qc_passed") is not None else None), shot.get("quality")
        ast = shot.get("actual_start")
        aend = shot.get("actual_end")
        if ast is not None and aend is not None and float(aend) > float(ast):
            return max(0.0, float(aend) - float(ast)), None, shot.get("quality")
        if shot.get("status") in ("started", "completed"):
            return max(0.0, float(shot.get("duration_sec") or 0.0)), None, shot.get("quality")
        return 0.0, None, shot.get("quality")

    def _eligible_items(self) -> List[Dict[str, Any]]:
        rows = self.store.query(
            "SELECT * FROM tr_item_revisions ORDER BY item_id, revision")
        latest: Dict[str, dict] = {}
        for r in rows:
            latest[r["item_id"]] = r  # ascending revision -> last wins
        items: List[Dict[str, Any]] = []
        for item_id, row in latest.items():
            if row["action"] == "revoke":
                continue
            shot_id = row.get("shot_id")
            if not shot_id:
                continue
            shot = self.store.get_shot(shot_id)
            if shot is None:
                continue
            actual_start = shot.get("actual_start")
            if actual_start is None:
                continue
            valid_sec, qc_passed, quality = self._shot_valid_sec(shot)
            if not valid_sec > 1e-9:
                continue
            items.append({
                "item_id": item_id,
                "revision": int(row["revision"]),
                "action": row["action"],
                "shot_id": shot["shot_id"],
                "device_id": shot["device_id"],
                "ra": normalize_ra(row["ra"]),
                "dec": float(row["dec"]),
                "time_epoch": float(actual_start),
                "valid_exposure_sec": round(valid_sec, 6),
                "qualified_sec": shot.get("qualified_sec"),
                "qc_passed": qc_passed,
                "quality": quality,
                "shot_status": shot["status"],
                "actual_start_epoch": float(actual_start),
                "actual_end_epoch": shot.get("actual_end"),
                "shot_duration_sec": shot.get("duration_sec"),
            })
        return items

    def _snapshot_item(self, it: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "item_id": it["item_id"],
            "revision": it["revision"],
            "action": it["action"],
            "shot_id": it["shot_id"],
            "device_id": it["device_id"],
            "ra": round(it["ra"], 10),
            "ra_deg": round(it["ra"], 10),
            "dec": round(it["dec"], 10),
            "dec_deg": round(it["dec"], 10),
            "time_epoch": it["time_epoch"],
            "time_iso": tu.isoformat(it["time_epoch"]),
            "actual_start_epoch": it["actual_start_epoch"],
            "actual_start_iso": tu.isoformat(it["actual_start_epoch"]),
            "valid_exposure_sec": it["valid_exposure_sec"],
            "qualified_sec": it["qualified_sec"],
            "qc_passed": it["qc_passed"],
            "quality": it["quality"],
            "shot_status": it["shot_status"],
            "evidence": {
                "shot_id": it["shot_id"],
                "device_id": it["device_id"],
                "status": it["shot_status"],
                "actual_start_epoch": it["actual_start_epoch"],
                "actual_start_iso": tu.isoformat(it["actual_start_epoch"]),
                "actual_end_epoch": it["actual_end_epoch"],
                "actual_end_iso": tu.isoformat(it["actual_end_epoch"])
                if it.get("actual_end_epoch") is not None else None,
                "duration_sec": it.get("shot_duration_sec"),
                "qualified_sec": it["qualified_sec"],
                "valid_exposure_sec": it["valid_exposure_sec"],
                "qc_passed": it["qc_passed"],
                "quality": it["quality"],
            },
        }

    def _basis_hash(self, snap_items: List[Dict[str, Any]]) -> str:
        fingerprint = [
            [it["item_id"], it["revision"], it["action"], it["shot_id"],
             it["ra"], it["dec"], it["time_epoch"], it["valid_exposure_sec"],
             it["qualified_sec"], it["qc_passed"], it["quality"],
             it["shot_status"]]
            for it in snap_items
        ]
        return canonical_hash(fingerprint)

    # ------------------------------------------------------------------
    # Recognition pass -> changes / alert incarnations / lineage
    # ------------------------------------------------------------------
    def reevaluate(self, reason: str = "manual", ref: Optional[str] = None,
                   now: Optional[float] = None) -> Optional[Dict[str, Any]]:
        now = now or tu.now_epoch()
        with self.store.transaction(immediate=True):
            return self._reevaluate_locked(reason=reason, ref=ref, now=now)

    def _reevaluate_locked(self, reason: str, ref: Optional[str],
                           now: float) -> Optional[Dict[str, Any]]:
        eligible = self._eligible_items()
        components = cluster_items(eligible)

        desired: List[Dict[str, Any]] = []
        for comp in components:
            device_ids = sorted({it["device_id"] for it in comp})
            if len(device_ids) < 2:
                continue  # a single-device component never raises an alert
            snap_items = [self._snapshot_item(it) for it in comp]
            item_ids = [it["item_id"] for it in snap_items]
            desired.append({
                "item_ids": item_ids,
                "device_ids": device_ids,
                "snap_items": snap_items,
                "basis_hash": self._basis_hash(snap_items),
            })

        active_rows = self.store.query(
            "SELECT * FROM tr_alerts WHERE status='active' ORDER BY change_seq, alert_id")
        active_by_basis = {r["basis_hash"]: r for r in active_rows}
        kept_ids = {r["alert_id"] for d in desired
                    for r in [active_by_basis.get(d["basis_hash"])] if r}
        new_specs = [d for d in desired if d["basis_hash"] not in active_by_basis]
        ended_rows = [r for r in active_rows if r["alert_id"] not in kept_ids]

        if not new_specs and not ended_rows:
            return None

        seq_row = self.store.query_one(
            "SELECT COALESCE(MAX(seq),0)+1 AS s FROM tr_changes")
        seq = int(seq_row["s"])
        self.store.execute(
            "INSERT INTO tr_changes(seq,at,reason,ref,summary_json) VALUES(?,?,?,?,?)",
            (seq, now, reason, ref,
             json.dumps({"created": len(new_specs), "ended": len(ended_rows)},
                        ensure_ascii=False)))

        created_views: List[Dict[str, Any]] = []
        for d in new_specs:
            aid = new_id("al")
            snapshot = {
                "alert_id": aid,
                "created_change_seq": seq,
                "item_ids": d["item_ids"],
                "device_ids": d["device_ids"],
                "items": d["snap_items"],
                "recognition": {
                    "match_max_separation_arcsec": MATCH_ARCSEC,
                    "match_max_time_gap_sec": MATCH_TIME_SEC,
                    "cluster_rule": "connected_components_transitive",
                    "min_distinct_devices": 2,
                },
            }
            self.store.execute(
                """INSERT INTO tr_alerts(alert_id,change_seq,status,basis_hash,alert_key,
                       item_ids_json,device_ids_json,snapshot_json,created_at)
                   VALUES(?,?,'active',?,?,?,?,?,?)""",
                (aid, seq, d["basis_hash"], "|".join(d["item_ids"]),
                 json.dumps(d["item_ids"], ensure_ascii=False),
                 json.dumps(d["device_ids"], ensure_ascii=False),
                 json.dumps(snapshot, ensure_ascii=False), now))
            created_views.append(self.alert_view(self._get_alert_row(aid)))  # type: ignore[arg-type]

        # Lineage by shared 测项 between every ending and every newborn alert.
        edges: List[Dict[str, Any]] = []
        succ_map: Dict[str, List[str]] = defaultdict(list)
        pred_map: Dict[str, List[str]] = defaultdict(list)
        for ar in ended_rows:
            a_items = set(json.loads(ar["item_ids_json"] or "[]"))
            for cv in created_views:
                c_items = set(cv["item_ids"])
                shared = sorted(a_items & c_items)
                if not shared:
                    continue
                edges.append({"from_alert_id": ar["alert_id"],
                              "to_alert_id": cv["alert_id"],
                              "shared_item_ids": shared})
                succ_map[ar["alert_id"]].append(cv["alert_id"])
                pred_map[cv["alert_id"]].append(ar["alert_id"])

        for e in edges:
            if len(succ_map[e["from_alert_id"]]) >= 2:
                relation = "split"
            elif len(pred_map[e["to_alert_id"]]) >= 2:
                relation = "merge"
            else:
                relation = "continue"
            e["relation"] = relation
            self.store.execute(
                """INSERT INTO tr_lineage(change_seq,from_alert_id,to_alert_id,
                       relation,shared_item_ids_json) VALUES(?,?,?,?,?)""",
                (seq, e["from_alert_id"], e["to_alert_id"], relation,
                 json.dumps(e["shared_item_ids"], ensure_ascii=False)))

        for ar in ended_rows:
            has_successor = ar["alert_id"] in succ_map
            end_reason = "superseded" if has_successor else "ended_no_successor"
            self.store.execute(
                """UPDATE tr_alerts SET status='ended', ended_at=?,
                       end_change_seq=?, end_reason=? WHERE alert_id=?""",
                (now, seq, end_reason, ar["alert_id"]))

        # Keep every known follow-up disposition current with this change.
        fu_rows = self.store.query("SELECT * FROM tr_followups")
        for fu in fu_rows:
            self._advance_followup_locked(fu, seq, now)

        self.store.log_event("transient_change", None, {
            "seq": seq, "reason": reason, "ref": ref,
            "created": [v["alert_id"] for v in created_views],
            "ended": [r["alert_id"] for r in ended_rows],
            "lineage": [(e["from_alert_id"], e["to_alert_id"], e["relation"])
                        for e in edges],
        })
        return self.change_view(seq)

    # ------------------------------------------------------------------
    # Alert / change queries and serialization
    # ------------------------------------------------------------------
    def _get_alert_row(self, alert_id: str) -> Optional[dict]:
        return self.store.query_one("SELECT * FROM tr_alerts WHERE alert_id=?",
                                    (alert_id,))

    def alert_view(self, row: dict, *, lineage: bool = True) -> Dict[str, Any]:
        snap = json.loads(row.get("snapshot_json") or "{}")
        items = snap.get("items") or []
        device_ids = json.loads(row.get("device_ids_json") or "[]")
        view: Dict[str, Any] = {
            "alert_id": row["alert_id"],
            "id": row["alert_id"],
            "status": row["status"],
            "active": row["status"] == "active",
            "change_seq": row["change_seq"],
            "created_at": tu.isoformat(row["created_at"]),
            "created_epoch": row["created_at"],
            "ended_at": tu.isoformat(row["ended_at"]) if row.get("ended_at") else None,
            "ended_epoch": row.get("ended_at"),
            "end_change_seq": row.get("end_change_seq"),
            "end_reason": row.get("end_reason"),
            "basis_hash": row["basis_hash"],
            "item_ids": json.loads(row["item_ids_json"] or "[]"),
            "device_ids": device_ids,
            "items": items,
            "recognition": snap.get("recognition", {}),
            "item_count": len(items),
            "device_count": len(set(device_ids)),
            "ra_range": self._ra_range(items),
        }
        if lineage:
            view["successors"] = self._successors(row["alert_id"])
            view["predecessors"] = self._predecessors(row["alert_id"])
        return view

    @staticmethod
    def _ra_range(items: List[dict]) -> Optional[Dict[str, Any]]:
        if not items:
            return None
        ras = sorted(float(it["ra"]) for it in items)
        # Report the compact arc spanning the group; detect wrap heuristically
        # by the largest gap.
        gaps = [(ras[(i + 1) % len(ras)] - ras[i]) % 360.0 for i in range(len(ras))]
        k = max(range(len(gaps)), key=lambda i: gaps[i])
        span = 360.0 - gaps[k]
        lo = ras[(k + 1) % len(ras)]
        hi = ras[k]
        if span > 359.9:
            return {"ra_min": min(ras), "ra_max": max(ras), "wrap": False, "span_deg": 0.0}
        wrap = lo > hi
        return {"ra_min": round(lo, 10), "ra_max": round(hi, 10),
                "wrap": wrap, "span_deg": round(span, 10)}

    def _lineage_edge_view(self, e: dict) -> Dict[str, Any]:
        return {
            "change_seq": e["change_seq"],
            "from_alert_id": e["from_alert_id"],
            "to_alert_id": e["to_alert_id"],
            "relation": e["relation"],
            "shared_item_ids": json.loads(e["shared_item_ids_json"] or "[]"),
        }

    def _successors(self, alert_id: str) -> List[Dict[str, Any]]:
        edges = self.store.query(
            "SELECT * FROM tr_lineage WHERE from_alert_id=? ORDER BY change_seq, id",
            (alert_id,))
        out = []
        for e in edges:
            nxt = self._get_alert_row(e["to_alert_id"])
            out.append({
                **self._lineage_edge_view(e),
                "alert_status": nxt["status"] if nxt else None,
                "alert": self.alert_view(nxt, lineage=False) if nxt else None,
            })
        return out

    def _predecessors(self, alert_id: str) -> List[Dict[str, Any]]:
        edges = self.store.query(
            "SELECT * FROM tr_lineage WHERE to_alert_id=? ORDER BY change_seq, id",
            (alert_id,))
        out = []
        for e in edges:
            prv = self._get_alert_row(e["from_alert_id"])
            out.append({
                **self._lineage_edge_view(e),
                "alert_status": prv["status"] if prv else None,
                "alert": self.alert_view(prv, lineage=False) if prv else None,
            })
        return out

    def get_alert(self, alert_id: str) -> Dict[str, Any]:
        row = self._get_alert_row(alert_id)
        if row is None:
            raise TransientError(404, "alert_not_found",
                                 f"unknown transient alert {alert_id}")
        return self.alert_view(row)

    def list_alerts(self, status: Optional[str] = None,
                    site_id: Optional[str] = None,
                    item_id: Optional[str] = None) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM tr_alerts WHERE 1=1"
        params: list = []
        if status in ("active", "ended"):
            sql += " AND status=?"
            params.append(status)
        elif status:
            raise TransientError(400, "invalid_status",
                                 "status must be active|ended|all")
        if item_id:
            sql += " AND item_ids_json LIKE ?"
            params.append(f'%"{item_id}"%')
        sql += " ORDER BY change_seq DESC, alert_id"
        rows = self.store.query(sql, tuple(params))
        views = [self.alert_view(r) for r in rows]
        if site_id:
            site = self.get_site(site_id)
            views = [v for v in views
                     if any(ra_in_interval(it["ra"], site["ra_min"], site["ra_max"])
                            for it in v["items"])]
        return views

    def active_alerts_for_item(self, item_id: str) -> List[Dict[str, Any]]:
        rows = self.store.query(
            "SELECT * FROM tr_alerts WHERE status='active' AND item_ids_json LIKE ? "
            "ORDER BY change_seq DESC", (f'%"{item_id}"%',))
        return [self.alert_view(r) for r in rows]

    def list_changes(self, since: int = 0, limit: int = 200) -> List[Dict[str, Any]]:
        limit = max(1, min(int(limit or 200), 5000))
        rows = self.store.query(
            "SELECT * FROM tr_changes WHERE seq>? ORDER BY seq ASC LIMIT ?",
            (int(since or 0), limit))
        return [self.change_view(r["seq"]) for r in rows]

    def change_view(self, seq: int) -> Dict[str, Any]:
        ch = self.store.query_one("SELECT * FROM tr_changes WHERE seq=?", (seq,))
        if ch is None:
            raise TransientError(404, "change_not_found", f"unknown change seq {seq}")
        ended = [self.alert_view(r) for r in self.store.query(
            "SELECT * FROM tr_alerts WHERE end_change_seq=? ORDER BY alert_id", (seq,))]
        created = [self.alert_view(r) for r in self.store.query(
            "SELECT * FROM tr_alerts WHERE change_seq=? ORDER BY alert_id", (seq,))]
        edges = [self._lineage_edge_view(e) for e in self.store.query(
            "SELECT * FROM tr_lineage WHERE change_seq=? ORDER BY id", (seq,))]
        return {
            "seq": ch["seq"],
            "change_seq": ch["seq"],
            "at": ch["at"],
            "at_iso": tu.isoformat(ch["at"]),
            "reason": ch["reason"],
            "ref": ch["ref"],
            "summary": json.loads(ch["summary_json"] or "{}"),
            "ended": ended,
            "alerts_ended": ended,
            "created": created,
            "alerts_created": created,
            "lineage": edges,
        }

    def latest_seq(self) -> int:
        row = self.store.query_one("SELECT COALESCE(MAX(seq),0) AS s FROM tr_changes")
        return int(row["s"]) if row else 0

    # ------------------------------------------------------------------
    # Items query
    # ------------------------------------------------------------------
    def item_view(self, item_id: str) -> Dict[str, Any]:
        rows = self.store.query(
            "SELECT * FROM tr_item_revisions WHERE item_id=? ORDER BY revision ASC",
            (item_id,))
        if not rows:
            raise TransientError(404, "item_not_found", f"unknown item {item_id}")
        latest_row = rows[-1]
        latest_eligible = False
        latest_reason = None
        if latest_row["action"] == "revoke":
            latest_reason = "revoked"
        else:
            shot = self.store.get_shot(latest_row["shot_id"]) if latest_row.get("shot_id") else None
            if shot is None:
                latest_reason = "shot_missing"
            elif not shot.get("actual_start"):
                latest_reason = "shot_not_exposed"
            else:
                valid, _, _ = self._shot_valid_sec(shot)
                if valid <= 1e-9:
                    latest_reason = "zero_valid_exposure"
                else:
                    latest_eligible = True
        revisions = [{
            "item_id": r["item_id"],
            "revision": int(r["revision"]),
            "action": r["action"],
            "shot_id": r["shot_id"],
            "ra": r["ra"], "dec": r["dec"],
            "ra_deg": r["ra"], "dec_deg": r["dec"],
            "content_hash": r["content_hash"],
            "accepted_at": tu.isoformat(r["accepted_at"]),
            "accepted_epoch": r["accepted_at"],
            "acceptance": json.loads(r["accept_json"] or "{}"),
        } for r in rows]
        return {
            "item_id": item_id,
            "id": item_id,
            "latest_revision": int(latest_row["revision"]),
            "latest_action": latest_row["action"],
            "revoked": latest_row["action"] == "revoke",
            "latest": revisions[-1],
            "revisions": revisions,
            "eligible_for_recognition": latest_eligible,
            "exclusion_reason": latest_reason,
            "current_alerts": self.active_alerts_for_item(item_id),
        }

    def list_items(self, item_id: Optional[str] = None) -> Dict[str, Any]:
        if item_id:
            return {"items": [self.item_view(item_id)]}
        ids = [r["item_id"] for r in self.store.query(
            "SELECT DISTINCT item_id FROM tr_item_revisions ORDER BY item_id")]
        items = [self.item_view(i) for i in ids]
        return {"items": items, "count": len(items)}

    # ------------------------------------------------------------------
    # Stations + site-scoped ordered feed
    # ------------------------------------------------------------------
    def register_site(self, body: dict) -> Dict[str, Any]:
        if not isinstance(body, dict):
            raise TransientError(400, "bad_request", "body must be a JSON object")
        site_id = first_key(body, ["site_id", "siteId", "site", "station_id",
                                   "stationId", "station", "站点编号", "站点"])
        if site_id is None or str(site_id).strip() == "":
            raise TransientError(400, "site_id_required", "site requires site_id")
        site_id = str(site_id).strip()
        name = first_key(body, ["name", "site_name", "station_name", "名称"])
        ra_min_raw = first_key(body, ["ra_min", "ra_min_deg", "ra_low", "min_ra",
                                      "ra_left", "ra_start", "赤经下限", "ra_range_min"])
        ra_max_raw = first_key(body, ["ra_max", "ra_max_deg", "ra_high", "max_ra",
                                      "ra_right", "ra_end", "赤经上限", "ra_range_max"])
        if ra_min_raw is None or ra_max_raw is None:
            # Accept a single [lo, hi] / {"start":..,"end":..} range.
            rng = first_key(body, ["ra_range", "ra_interval", "ra_window",
                                   "ra", "range", "interval"])
            if isinstance(rng, (list, tuple)) and len(rng) >= 2:
                ra_min_raw, ra_max_raw = rng[0], rng[1]
            elif isinstance(rng, dict):
                ra_min_raw = first_key(rng, ["min", "start", "lo", "ra_min"])
                ra_max_raw = first_key(rng, ["max", "end", "hi", "ra_max"])
        if ra_min_raw is None or ra_max_raw is None:
            raise TransientError(400, "ra_interval_required",
                                 "site requires fixed ra_min and ra_max (degrees)")
        try:
            ra_min = normalize_ra_endpoint(ra_min_raw)
            ra_max = normalize_ra_endpoint(ra_max_raw)
        except (TypeError, ValueError) as exc:
            raise TransientError(400, "invalid_ra_interval", str(exc))
        wrap = 1 if ra_min > ra_max + EPS_DEG else 0
        now = tu.now_epoch()

        with self.store.transaction(immediate=True):
            existing = self.store.query_one("SELECT * FROM tr_sites WHERE site_id=?",
                                            (site_id,))
            created = existing is None
            if existing is not None:
                if (abs(float(existing["ra_min"]) - ra_min) > 1e-7
                        or abs(float(existing["ra_max"]) - ra_max) > 1e-7):
                    raise TransientError(
                        409, "site_interval_fixed",
                        f"site {site_id} interval is fixed at "
                        f"[{existing['ra_min']}, {existing['ra_max']}]; "
                        "a different interval cannot re-register",
                        details={"site_id": site_id,
                                 "registered": [existing["ra_min"], existing["ra_max"]],
                                 "submitted": [ra_min, ra_max]})
                self.store.execute(
                    "UPDATE tr_sites SET name=?, payload_json=? WHERE site_id=?",
                    (str(name) if name is not None else existing["name"],
                     json.dumps(body, ensure_ascii=False, default=str), site_id))
            else:
                self.store.execute(
                    """INSERT INTO tr_sites(site_id,name,ra_min,ra_max,wrap,created_at,payload_json)
                       VALUES(?,?,?,?,?,?,?)""",
                    (site_id, str(name) if name is not None else site_id,
                     ra_min, ra_max, wrap, now,
                     json.dumps(body, ensure_ascii=False, default=str)))
                self.store.log_event("transient_site_registered", site_id,
                                     {"ra_min": ra_min, "ra_max": ra_max, "wrap": bool(wrap)})
            site = self.get_site(site_id)
            latest = self.latest_seq()
            alerts = self.site_alerts(site_id)
        return {
            "created": created, "idempotent": not created,
            "site": site,
            "latest_seq": latest,
            "cursor": latest,
            "active_alerts": alerts,
            "alerts": alerts,
            "count": len(alerts),
        }

    def get_site(self, site_id: str) -> Dict[str, Any]:
        row = self.store.query_one("SELECT * FROM tr_sites WHERE site_id=?", (site_id,))
        if row is None:
            raise TransientError(404, "site_not_found", f"unknown station {site_id}")
        return self._site_view(row)

    def _site_view(self, row: dict) -> Dict[str, Any]:
        lo, hi = float(row["ra_min"]), float(row["ra_max"])
        return {
            "site_id": row["site_id"],
            "id": row["site_id"],
            "name": row["name"],
            "ra_min": lo, "ra_max": hi,
            "ra_min_deg": lo, "ra_max_deg": hi,
            "ra_interval": [lo, hi],
            "wrap": bool(row["wrap"]),
            "interval_description": (
                f"[{lo}, 360) ∪ [0, {hi}]" if row["wrap"] else f"[{lo}, {hi}]"),
            "created_at": tu.isoformat(row["created_at"]),
            "created_epoch": row["created_at"],
            "latest_seq": self.latest_seq(),
        }

    def list_sites(self) -> List[Dict[str, Any]]:
        rows = self.store.query("SELECT * FROM tr_sites ORDER BY created_at, site_id")
        return [self._site_view(r) for r in rows]

    def site_alerts(self, site_id: str) -> List[Dict[str, Any]]:
        site = self.get_site(site_id)
        rows = self.store.query(
            "SELECT * FROM tr_alerts WHERE status='active' ORDER BY change_seq DESC, alert_id")
        out = []
        for r in rows:
            view = self.alert_view(r)
            if any(ra_in_interval(it["ra"], site["ra_min"], site["ra_max"])
                   for it in view["items"]):
                out.append(view)
        return out

    def site_feed(self, site_id: str, since: int = 0,
                 limit: int = 2000) -> Dict[str, Any]:
        site = self.get_site(site_id)
        since = max(0, int(since or 0))
        limit = max(1, min(int(limit or 2000), 10000))
        ch_rows = self.store.query(
            "SELECT * FROM tr_changes WHERE seq>? ORDER BY seq ASC LIMIT ?",
            (since, limit))
        changes = [self._project_change_for_site(ch, site) for ch in ch_rows]
        latest = self.latest_seq()
        return {
            "site_id": site_id,
            "since": since,
            "latest_seq": latest,
            "next_since": ch_rows[-1]["seq"] if ch_rows else since,
            "has_more": len(ch_rows) >= limit,
            "changes": changes,
            "items": changes,
            "count": len(changes),
        }

    def _project_change_for_site(self, ch: dict, site: Dict[str, Any]) -> Dict[str, Any]:
        seq = ch["seq"]
        ended_rows = self.store.query(
            "SELECT * FROM tr_alerts WHERE end_change_seq=? ORDER BY alert_id", (seq,))
        created_rows = self.store.query(
            "SELECT * FROM tr_alerts WHERE change_seq=? ORDER BY alert_id", (seq,))
        edge_rows = self.store.query(
            "SELECT * FROM tr_lineage WHERE change_seq=? ORDER BY id", (seq,))

        def relevant(row: dict) -> bool:
            snap = json.loads(row.get("snapshot_json") or "{}")
            return any(ra_in_interval(it["ra"], site["ra_min"], site["ra_max"])
                       for it in snap.get("items", []))

        ended = [self.alert_view(r) for r in ended_rows if relevant(r)]
        created = [self.alert_view(r) for r in created_rows if relevant(r)]
        ended_ids = {v["alert_id"] for v in ended}
        created_ids = {v["alert_id"] for v in created}
        lineage = [self._lineage_edge_view(e) for e in edge_rows
                   if e["from_alert_id"] in ended_ids and e["to_alert_id"] in created_ids]
        return {
            "seq": seq,
            "change_seq": seq,
            "at": ch["at"],
            "at_iso": tu.isoformat(ch["at"]),
            "reason": ch["reason"],
            "ref": ch["ref"],
            "ended": ended,
            "alerts_ended": ended,
            "created": created,
            "alerts_created": created,
            "lineage": lineage,
            "site_scoped": True,
        }

    # ------------------------------------------------------------------
    # Follow-ups (station registration / offline补报 / reconciliation)
    # ------------------------------------------------------------------
    def report_followup(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        if not isinstance(body, dict):
            raise TransientError(400, "bad_request", "body must be a JSON object")
        now = now or tu.now_epoch()
        fid = first_key(body, ["followup_id", "followupId", "fu_id", "fuId",
                               "id", "跟进编号", "跟进ID"])
        fid = str(fid).strip() if fid is not None and str(fid).strip() else new_id("fu")
        site_id = first_key(body, ["site_id", "siteId", "site", "station_id", "站点"])
        alert_id = first_key(body, ["alert_id", "alertId", "alert", "告警编号", "告警ID"])
        item_id = first_key(body, ["item_id", "itemId", "item", "candidate_id", "测项编号", "测项"])
        if not site_id:
            raise TransientError(400, "site_id_required", "follow-up requires site_id")
        if not alert_id:
            raise TransientError(400, "alert_id_required", "follow-up requires origin alert_id")
        if not item_id:
            raise TransientError(400, "item_id_required", "follow-up requires followed item_id")
        site_id, alert_id, item_id = str(site_id), str(alert_id), str(item_id)

        note = first_key(body, ["note", "remark", "notes", "备注"])
        local_at_raw = first_key(body, ["registered_at", "local_registered_at",
                                        "registered_epoch", "local_at",
                                        "registered_time", "登记时间"])
        local_at = tu.parse_time(local_at_raw) if local_at_raw is not None else None
        source = first_key(body, ["source", "origin", "channel"]) or "station"

        with self.store.transaction(immediate=True):
            site = self.store.query_one("SELECT * FROM tr_sites WHERE site_id=?", (site_id,))
            if site is None:
                raise TransientError(404, "site_not_found", f"unknown station {site_id}")
            alert_row = self._get_alert_row(alert_id)
            if alert_row is None:
                raise TransientError(404, "alert_not_found",
                                     f"unknown origin alert {alert_id}; the station must "
                                     "cite an alert from its synced view")
            snap = json.loads(alert_row.get("snapshot_json") or "{}")
            origin_item = next((it for it in snap.get("items", [])
                                if it["item_id"] == item_id), None)
            if origin_item is None:
                raise TransientError(
                    400, "followup_item_not_in_alert",
                    f"alert {alert_id} does not list item {item_id}; a follow-up must "
                    "target an item of the alert it was registered from",
                    details={"alert_id": alert_id, "item_id": item_id,
                             "alert_item_ids": snap.get("item_ids", [])})
            site_view = self._site_view(site)
            if not ra_in_interval(origin_item["ra"], site_view["ra_min"], site_view["ra_max"]):
                raise TransientError(
                    400, "followup_out_of_coverage",
                    f"item {item_id} at RA {origin_item['ra']} is outside site {site_id} "
                    f"interval {site_view['ra_interval']}",
                    details={"site_id": site_id, "item_id": item_id,
                             "ra": origin_item["ra"], "interval": site_view["ra_interval"]})

            existing = self.store.query_one(
                "SELECT * FROM tr_followups WHERE followup_id=?", (fid,))
            if existing is not None:
                core_same = (existing["site_id"] == site_id
                             and existing["item_id"] == item_id
                             and existing["origin_alert_id"] == alert_id)
                if not core_same:
                    raise TransientError(
                        409, "followup_conflict",
                        f"follow-up id {fid} was already registered with a different "
                        "origin; the original record cannot be changed",
                        details={"followup_id": fid,
                                 "existing": {"site_id": existing["site_id"],
                                               "item_id": existing["item_id"],
                                               "origin_alert_id": existing["origin_alert_id"]},
                                 "submitted": {"site_id": site_id, "item_id": item_id,
                                               "origin_alert_id": alert_id}})
                view = self.followup_view(existing)
                return {"created": False, "idempotent": True,
                        "followup": view, "disposition": view["disposition"]}

            self.store.execute(
                """INSERT INTO tr_followups(followup_id,site_id,item_id,origin_alert_id,
                       origin_revision,local_registered_at,note,payload_json,status,
                       current_alert_id,processed_seq,reported_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,'following',?,?,?,?)""",
                (fid, site_id, item_id, alert_id, origin_item.get("revision"),
                 local_at, str(note) if note is not None else None,
                 json.dumps({"source": source, "body": body}, ensure_ascii=False, default=str),
                 alert_id, int(alert_row["change_seq"]), now, now))
            self._add_fu_event(fid, 0, "registered", None, alert_id,
                               f"station registered follow-up on {item_id} "
                               f"from alert {alert_id} (source={source})", now,
                               {"local_registered_at": local_at,
                                "offline": bool(body.get("offline") or body.get("was_offline"))})
            fu = self.store.query_one("SELECT * FROM tr_followups WHERE followup_id=?", (fid,))
            latest = self.latest_seq()
            if latest > int(fu["processed_seq"]):
                fu = self._advance_followup_locked(fu, latest, now)
            view = self.followup_view(fu)
            self.store.log_event("transient_followup_reported", fid, {
                "site_id": site_id, "item_id": item_id, "origin_alert": alert_id,
                "status": view["status"], "current_alert_id": view.get("current_alert_id")})
            return {"created": True, "idempotent": False,
                    "followup": view, "disposition": view["disposition"]}

    def _add_fu_event(self, fid: str, seq: int, kind: str,
                      from_alert: Optional[str], to_alert: Optional[str],
                      reason: Optional[str], at: float,
                      detail: Optional[dict] = None) -> None:
        self.store.execute(
            """INSERT INTO tr_followup_events(followup_id,seq,kind,from_alert_id,
                   to_alert_id,reason,detail_json,at) VALUES(?,?,?,?,?,?,?,?)""",
            (fid, int(seq or 0), kind, from_alert, to_alert, reason,
             json.dumps(detail or {}, ensure_ascii=False), at))

    def _stop_reason_code(self, current: str, item_id: str, seq: int,
                          ended: List[dict], edges: List[dict],
                          site_row: dict) -> str:
        out_edges = [e for e in edges if e["from_alert_id"] == current]
        if not out_edges:
            return "branch_ended_no_successor"
        for e in out_edges:
            to_row = next((r for r in self.store.query(
                "SELECT * FROM tr_alerts WHERE alert_id=?", (e["to_alert_id"],))), None)
            if to_row is None:
                continue
            snap = json.loads(to_row.get("snapshot_json") or "{}")
            it = next((x for x in snap.get("items", []) if x["item_id"] == item_id), None)
            if it is None:
                continue
            if not ra_in_interval(it["ra"], site_row["ra_min"], site_row["ra_max"]):
                return "item_out_of_coverage"
        return "item_not_in_successor_branch"

    def _advance_followup_locked(self, fu: dict, up_to_seq: int,
                                 now: float) -> dict:
        """Replay changes after ``processed_seq`` for one follow-up.

        The first failed continuity step freezes the follow-up as
        ``should_stop``; later recoveries never revive it.
        """
        fid = fu["followup_id"]
        up_to_seq = int(up_to_seq)
        if fu["status"] == "should_stop":
            self.store.execute(
                "UPDATE tr_followups SET processed_seq=?, updated_at=? WHERE followup_id=?",
                (up_to_seq, now, fid))
            return self.store.query_one(
                "SELECT * FROM tr_followups WHERE followup_id=?", (fid,))  # type: ignore[return-value]

        current = fu["current_alert_id"] or fu["origin_alert_id"]
        changes = self.store.query(
            "SELECT * FROM tr_changes WHERE seq>? AND seq<=? ORDER BY seq ASC",
            (int(fu["processed_seq"]), up_to_seq))
        stopped_seq: Optional[int] = None
        stop_reason: Optional[str] = None
        for ch in changes:
            seq = int(ch["seq"])
            ended = self.store.query(
                "SELECT * FROM tr_alerts WHERE end_change_seq=?", (seq,))
            created = self.store.query(
                "SELECT * FROM tr_alerts WHERE change_seq=?", (seq,))
            edges = self.store.query(
                "SELECT * FROM tr_lineage WHERE change_seq=?", (seq,))
            ended_ids = {r["alert_id"] for r in ended}
            if current not in ended_ids:
                continue  # the branch this follow-up is on was untouched

            site_row = self.store.query_one("SELECT * FROM tr_sites WHERE site_id=?",
                                            (fu["site_id"],))
            candidates = []
            for e in edges:
                if e["from_alert_id"] != current:
                    continue
                to_row = next((r for r in created if r["alert_id"] == e["to_alert_id"]), None)
                if to_row is None:
                    continue
                snap = json.loads(to_row.get("snapshot_json") or "{}")
                it = next((x for x in snap.get("items", []) if x["item_id"] == fu["item_id"]), None)
                if it is None:
                    continue
                if site_row is not None and not ra_in_interval(
                        it["ra"], site_row["ra_min"], site_row["ra_max"]):
                    continue
                candidates.append((to_row, e, it))

            if not candidates:
                stopped_seq = seq
                stop_reason = self._stop_reason_code(
                    current, fu["item_id"], seq, ended, edges, site_row or {})
                self._add_fu_event(
                    fid, seq, "stop", current, None,
                    f"continuity broken at change {seq}: {stop_reason}", now,
                    {"reason_code": stop_reason})
                break

            to_row, edge, it = candidates[0]
            relation = edge["relation"]
            self._add_fu_event(
                fid, seq, "continue", current, to_row["alert_id"],
                f"follow-up on {fu['item_id']} continues into {to_row['alert_id']} "
                f"({relation}) at change {seq}", now,
                {"relation": relation,
                 "shared_item_ids": json.loads(edge["shared_item_ids_json"] or "[]"),
                 "revision": it.get("revision")})
            current = to_row["alert_id"]
            self.store.execute(
                "UPDATE tr_followups SET current_alert_id=?, updated_at=? WHERE followup_id=?",
                (current, now, fid))

        if stopped_seq is not None:
            self.store.execute(
                """UPDATE tr_followups SET status='should_stop', current_alert_id=?,
                       stop_change_seq=?, stop_reason=?, processed_seq=?, updated_at=?
                   WHERE followup_id=?""",
                (current, stopped_seq, stop_reason, up_to_seq, now, fid))
        else:
            self.store.execute(
                "UPDATE tr_followups SET processed_seq=?, updated_at=? WHERE followup_id=?",
                (up_to_seq, now, fid))
        return self.store.query_one(
            "SELECT * FROM tr_followups WHERE followup_id=?", (fid,))  # type: ignore[return-value]

    def _advance_all_followups_locked(self, seq: int, now: float) -> None:
        for fu in self.store.query("SELECT * FROM tr_followups"):
            self._advance_followup_locked(fu, seq, now)

    def followup_view(self, row: dict) -> Dict[str, Any]:
        events = self.store.query(
            "SELECT * FROM tr_followup_events WHERE followup_id=? ORDER BY event_id",
            (row["followup_id"],))
        history = [{
            "event_id": e["event_id"],
            "seq": e["seq"],
            "change_seq": e["seq"],
            "kind": e["kind"],
            "from_alert_id": e["from_alert_id"],
            "to_alert_id": e["to_alert_id"],
            "reason": e["reason"],
            "detail": json.loads(e["detail_json"] or "{}"),
            "at": e["at"],
            "at_iso": tu.isoformat(e["at"]),
        } for e in events]
        origin = self._get_alert_row(row["origin_alert_id"])
        current = self._get_alert_row(row["current_alert_id"]) if row.get("current_alert_id") else None
        status = row["status"]
        disposition = {
            "state": status,
            "status": status,
            "active": status == "following",
            "current_alert_id": row.get("current_alert_id") if status == "following" else None,
            "should_stop": status == "should_stop",
            "stop_change_seq": row.get("stop_change_seq"),
            "stop_reason": row.get("stop_reason"),
        }
        return {
            "followup_id": row["followup_id"],
            "id": row["followup_id"],
            "site_id": row["site_id"],
            "item_id": row["item_id"],
            "note": row.get("note"),
            "status": status,
            "state": status,
            "disposition": disposition,
            "origin": {
                "alert_id": row["origin_alert_id"],
                "origin_revision": row.get("origin_revision"),
                "alert_status": origin["status"] if origin else None,
                "alert": self.alert_view(origin, lineage=False) if origin else None,
                "local_registered_at": tu.isoformat(row["local_registered_at"])
                if row.get("local_registered_at") else None,
                "local_registered_epoch": row.get("local_registered_at"),
            },
            "registration": {
                "local_registered_at": tu.isoformat(row["local_registered_at"])
                if row.get("local_registered_at") else None,
                "local_registered_epoch": row.get("local_registered_at"),
                "reported_at": tu.isoformat(row["reported_at"]),
                "reported_epoch": row["reported_at"],
                "payload": json.loads(row.get("payload_json") or "{}"),
            },
            "current_alert_id": row.get("current_alert_id"),
            "current_alert": self.alert_view(current, lineage=False) if current else None,
            "stop": ({"change_seq": row.get("stop_change_seq"),
                      "reason": row.get("stop_reason")}
                     if status == "should_stop" else None),
            "history": history,
            "processed_seq": row["processed_seq"],
            "reported_at": tu.isoformat(row["reported_at"]),
            "reported_epoch": row["reported_at"],
            "updated_at": tu.isoformat(row["updated_at"]),
        }

    def get_followup(self, fid: str) -> Dict[str, Any]:
        row = self.store.query_one("SELECT * FROM tr_followups WHERE followup_id=?", (fid,))
        if row is None:
            raise TransientError(404, "followup_not_found", f"unknown follow-up {fid}")
        # Lazy catch-up so direct GETs always show the current disposition even
        # if a change arrived through a path that did not advance it.
        latest = self.latest_seq()
        if int(row["processed_seq"]) < latest and row["status"] == "following":
            with self.store.transaction(immediate=True):
                row = self._advance_followup_locked(row, latest, tu.now_epoch())
        return self.followup_view(row)  # type: ignore[arg-type]

    def list_followups(self, site_id: Optional[str] = None,
                       status: Optional[str] = None,
                       item_id: Optional[str] = None) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM tr_followups WHERE 1=1"
        params: list = []
        if site_id:
            sql += " AND site_id=?"
            params.append(site_id)
        if status in ("following", "should_stop"):
            sql += " AND status=?"
            params.append(status)
        elif status:
            raise TransientError(400, "invalid_status",
                                 "follow-up status must be following|should_stop")
        if item_id:
            sql += " AND item_id=?"
            params.append(item_id)
        sql += " ORDER BY reported_at, followup_id"
        return [self.followup_view(r) for r in self.store.query(sql, tuple(params))]

    # ------------------------------------------------------------------
    # Overview
    # ------------------------------------------------------------------
    def overview(self) -> Dict[str, Any]:
        return {
            "service": "transient-alert-handoff",
            "match": {"max_separation_arcsec": MATCH_ARCSEC,
                      "max_time_gap_sec": MATCH_TIME_SEC,
                      "min_distinct_devices": 2},
            "item_count": self.store.query_one(
                "SELECT COUNT(DISTINCT item_id) AS c FROM tr_item_revisions")["c"],
            "revision_count": self.store.query_one(
                "SELECT COUNT(*) AS c FROM tr_item_revisions")["c"],
            "change_count": self.latest_seq(),
            "alert_total": self.store.query_one("SELECT COUNT(*) AS c FROM tr_alerts")["c"],
            "alert_active": self.store.query_one(
                "SELECT COUNT(*) AS c FROM tr_alerts WHERE status='active'")["c"],
            "alert_ended": self.store.query_one(
                "SELECT COUNT(*) AS c FROM tr_alerts WHERE status='ended'")["c"],
            "site_count": self.store.query_one("SELECT COUNT(*) AS c FROM tr_sites")["c"],
            "followup_total": self.store.query_one("SELECT COUNT(*) AS c FROM tr_followups")["c"],
            "followup_following": self.store.query_one(
                "SELECT COUNT(*) AS c FROM tr_followups WHERE status='following'")["c"],
            "followup_should_stop": self.store.query_one(
                "SELECT COUNT(*) AS c FROM tr_followups WHERE status='should_stop'")["c"],
        }
