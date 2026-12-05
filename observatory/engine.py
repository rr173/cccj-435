"""Core observatory domain service and scheduling engine.

Scheduling objective (lexicographic, per the task statement):

1. Maximise the number of plans whose every requirement reaches its minimum
   cumulative *valid* exposure (qualified actual time + already-running
   committed shots + the newly produced commitments).
2. Among all optimal-in-the-first-sense arrangements, minimise the total
   exposure duration of the not-yet-started commitments.  Ties are resolved
   deterministically (any optimal arrangement is acceptable to the spec).

The planner is a small backtracking packer over continuous time with boundary
candidates, shareable attribution bundles (cliques of requirements linked by
active group share agreements), device calendars (availability, downtime,
anchored started/completed shots) and per-device filter-change setup.
"""
from __future__ import annotations

import json
import time
from collections import defaultdict
from itertools import combinations
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from . import model as M
from . import timeutil as tu
from .archive import ArchiveService
from .calibration import CalibrationService
from .storage import Store, new_id
from .transient import TransientService

EPS = 1e-6
FAR = tu.FAR_FUTURE

Interval = Tuple[float, float]


class ServiceError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


# ---------------------------------------------------------------------------
# State assembly
# ---------------------------------------------------------------------------

def _loads(raw: Optional[str], default):
    if not raw:
        return default
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return default


def gather_state(store: Store, now: float) -> Dict[str, Any]:
    devices_rows = store.list_devices()
    devices = {d["device_id"]: d for d in devices_rows}
    intervals = store.list_intervals()
    req_rows = store.get_requirements()
    plan_rows = store.list_plans()
    plans = {p["plan_id"]: p for p in plan_rows}
    grants = store.list_grants(active_only=True)
    shots = store.list_shots()
    contributions = store.all_contributions()

    qualified_map: Dict[str, float] = defaultdict(float)
    for c in contributions:
        qualified_map[c["req_id"]] += float(c["sec"])

    inflight_map: Dict[str, float] = defaultdict(float)
    for s in shots:
        if s["status"] != "started":
            continue
        attr = _loads(s.get("start_attribution_json") or s.get("attribution_json"), [])
        for a in attr:
            rid = a.get("req_id")
            if rid:
                inflight_map[rid] += float(a.get("sec") or s["duration_sec"] or 0.0)

    # Device calendars.
    cals: Dict[str, Dict[str, Any]] = {}
    for did, d in devices.items():
        ivs = [i for i in intervals if i["device_id"] == did]
        avail = tu.merge_intervals([(i["start"], i["end"]) for i in ivs if i["kind"] == "available"])
        has_avail = any(i["kind"] == "available" for i in ivs)
        if not has_avail:
            # No availability windows declared -> device is treated as usable
            # at any future time (downtime still applies).
            avail = [(now, now + FAR)]
        down = tu.merge_intervals([(i["start"], i["end"]) for i in ivs if i["kind"] == "downtime"])
        blocks: List[List[Any]] = []
        for s in shots:
            if s["device_id"] != did or s["status"] not in ("started", "completed"):
                continue
            if s["status"] == "completed":
                bs = s.get("actual_start") or s["planned_start"]
                be = s.get("actual_end") or s["planned_end"]
                flt = s.get("actual_filter") or s.get("filter")
            else:
                bs = s.get("actual_start") or s["planned_start"]
                be = s.get("actual_end")
                if not be:
                    be = float(bs) + float(s["duration_sec"])
                flt = s.get("actual_filter") or s.get("filter")
            if be and float(be) > float(bs):
                blocks.append([float(bs), float(be), flt or d.get("initial_filter")])
        blocks.sort(key=lambda b: (b[0], b[1]))
        cals[did] = {"avail": avail, "down": down, "blocks": blocks,
                     "device": d}

    # Outstanding schedulable requirements.
    work: List[Dict[str, Any]] = []
    for r in req_rows:
        q = qualified_map.get(r["req_id"], 0.0)
        inf = inflight_map.get(r["req_id"], 0.0)
        rem = max(0.0, float(r["need_sec"]) - q - inf)
        stored_wins = _loads(r.get("windows_json"), [])
        parsed: List[Interval] = []
        for w in stored_wins:
            try:
                parsed.append((float(w[0]), float(w[1])))
            except (TypeError, IndexError, ValueError):
                continue
        future = tu.clamp_windows_to_now(parsed, now)
        if parsed:
            windows = future  # may be empty -> genuinely unschedulable now
            constrained = True
        else:
            windows = [(now, now + FAR)]
            constrained = False
        work.append({
            "req_id": r["req_id"],
            "plan_id": r["plan_id"],
            "group_id": r["group_id"],
            "grid_id": r["grid_id"],
            "filter": r["filter"],
            "need_sec": float(r["need_sec"]),
            "qualified": q,
            "inflight": inf,
            "rem": rem,
            "windows": windows,
            "constrained": constrained,
            "seq": r["seq"],
        })

    return {
        "now": now,
        "devices": devices,
        "cals": cals,
        "req_rows": req_rows,
        "plans": plans,
        "plan_rows": plan_rows,
        "grants": grants,
        "shots": shots,
        "qualified_map": dict(qualified_map),
        "inflight_map": dict(inflight_map),
        "work": work,
    }


# ---------------------------------------------------------------------------
# Share compatibility
# ---------------------------------------------------------------------------

def active_grant_for(state: Dict[str, Any], ga: str, gb: str, grid: str,
                     filt: str, req_ids: Sequence[str]) -> Optional[dict]:
    if ga == gb:
        return {"grant_id": "same-group"}
    for g in state["grants"]:
        pair = {g["group_a"], g["group_b"]}
        if ga not in pair or gb not in pair:
            continue
        if g.get("grid_id") and g["grid_id"] != grid:
            continue
        if g.get("filter") and g["filter"] != filt:
            continue
        payload = _loads(g.get("payload"), {})
        scoped = payload.get("req_ids") or []
        if scoped and not all(rid in scoped for rid in req_ids):
            continue
        return g
    return None


def compatible(state: Dict[str, Any], a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    if a["grid_id"] != b["grid_id"] or a["filter"] != b["filter"]:
        return False
    return active_grant_for(state, a["group_id"], b["group_id"], a["grid_id"],
                            a["filter"], [a["req_id"], b["req_id"]]) is not None


# ---------------------------------------------------------------------------
# Backtracking packer
# ---------------------------------------------------------------------------

class Packer:
    def __init__(self, state: Dict[str, Any], now: float,
                 node_budget: int = 4000, time_budget: float = 2.0):
        self.state = state
        self.now = now
        self.node_budget = node_budget
        self.deadline = time.monotonic() + time_budget
        self.nodes = 0
        self.blocks: Dict[str, List[List[Any]]] = {
            did: [list(b) for b in cal["blocks"]] for did, cal in state["cals"].items()
        }
        self.best: Optional[List[Dict[str, Any]]] = None
        self.best_cost = float("inf")
        self.timed_out = False

    # -- slot geometry --------------------------------------------------
    def _device_supports(self, dev_row: dict, filt: str) -> bool:
        filters = _loads(dev_row.get("filters_json"), [])
        return (not filters) or (filt in filters)

    def _evaluate(self, dev_id: str, B: List[Dict[str, Any]], L: float,
                   s: float, d1: List[Interval]) -> Optional[tuple]:
        f = B[0]["filter"]
        dev_row = self.state["devices"][dev_id]
        e = s + L
        if not tu.contains_interval(d1, s, e):
            return None
        prev = None
        for blk in self.blocks[dev_id]:
            if blk[1] <= s + 1e-7 and (prev is None or blk[1] > prev[1]):
                prev = blk
        mounted = prev[2] if prev is not None else dev_row.get("initial_filter")
        c = float(dev_row.get("change_sec") or 0.0)
        if (mounted is not None and mounted == f) or c <= EPS:
            return (dev_id, s, e, s, 0.0)
        cs = s - c
        if cs < 0:
            return None
        if not tu.contains_interval(d1, cs, s):
            return None
        return (dev_id, s, e, cs, c)

    def placements(self, B: List[Dict[str, Any]], L: float,
                   limit_per_segment: int = 2) -> List[tuple]:
        if L <= EPS:
            return []
        f = B[0]["filter"]
        gw = tu.intersect_many([r["windows"] for r in B])
        if not gw:
            return []
        out: List[tuple] = []
        seen: Set[Tuple[str, float]] = set()
        for dev_id, cal in self.state["cals"].items():
            if not self._device_supports(cal["device"], f):
                continue
            d0 = tu.subtract_intervals(cal["avail"], cal["down"])
            block_ivs = [(b[0], b[1]) for b in self.blocks[dev_id]]
            d1 = tu.subtract_intervals(d0, block_ivs)
            segs = tu.intersect_intervals(d1, gw)
            for a, b in segs:
                if b - a < L - 1e-6:
                    continue
                comp = next((d for d in d1 if d[0] <= a + 1e-7 and d[1] >= b - 1e-7), (a, b))
                c = float(cal["device"].get("change_sec") or 0.0)
                candidates_s = [a, b - L, comp[0] + c, comp[0]]
                if b - L < a - 1e-9:
                    continue
                positions: List[float] = []
                for s in candidates_s:
                    if s < a - 1e-7 or s > b - L + 1e-7:
                        continue
                    s = max(a, min(s, b - L))
                    if not any(abs(s - x) < 1e-6 for x in positions):
                        positions.append(s)
                # Earliest first; keep at most limit positions per segment.
                positions.sort()
                for s in positions[:limit_per_segment * 2]:
                    res = self._evaluate(dev_id, B, L, s, d1)
                    if res is None:
                        continue
                    key = (res[0], round(res[1], 6))
                    if key in seen:
                        continue
                    seen.add(key)
                    out.append(res)
        out.sort(key=lambda r: (r[1], r[0]))
        return out

    def max_fit_length(self, B: List[Dict[str, Any]], upper: float) -> float:
        lo, hi = 0.0, upper
        if not self.placements(B, upper, limit_per_segment=1):
            # Binary search for the largest feasible chunk.
            for _ in range(16):
                mid = (lo + hi) / 2.0
                if mid <= EPS:
                    break
                if self.placements(B, mid, limit_per_segment=1):
                    lo = mid
                else:
                    hi = mid
            return lo
        return upper

    # -- search ----------------------------------------------------------
    def pick_driver(self, rem: Dict[str, float], reqs_by_id: Dict[str, dict]) -> Dict[str, Any]:
        candidates = [r for r in self.state["work"]
                      if r["req_id"] in rem and rem[r["req_id"]] > EPS]
        if not candidates:
            return None
        def score(r):
            span = tu.total_length(r["windows"]) if r["windows"] else FAR
            return (span, -r["rem"], r["req_id"])
        return min(candidates, key=score)

    def bundle_choices(self, driver: Dict[str, Any], rem: Dict[str, float]) -> List[List[Dict[str, Any]]]:
        same = [r for r in self.state["work"]
                if r["req_id"] != driver["req_id"]
                and r["grid_id"] == driver["grid_id"]
                and r["filter"] == driver["filter"]
                and rem.get(r["req_id"], 0.0) > EPS
                and compatible(self.state, driver, r)]
        # Keep the search bounded; prefer tightly constrained partners.
        same.sort(key=lambda r: (tu.total_length(r["windows"]), r["req_id"]))
        same = same[:8]
        bundles: List[List[Dict[str, Any]]] = []
        k = len(same)
        for mask in range(1 << k):
            members = [same[i] for i in range(k) if mask & (1 << i)]
            B = [driver] + members
            if len(B) > 1:
                ok = True
                for i in range(len(B)):
                    for j in range(i + 1, len(B)):
                        if not compatible(self.state, B[i], B[j]):
                            ok = False
                            break
                    if not ok:
                        break
                if not ok:
                    continue
            bundles.append(B)
        # Largest sharing bundles first; deterministic tie on member ids.
        bundles.sort(key=lambda B: (-len(B), [r["req_id"] for r in B]))
        # Limit number of branches per driver.
        return bundles[:24]

    def dfs(self, rem: Dict[str, float], placed: List[Dict[str, Any]]) -> None:
        self.nodes += 1
        if self.nodes > self.node_budget or time.monotonic() > self.deadline:
            self.timed_out = True
            return
        if all(v <= EPS for v in rem.values()):
            cost = sum(p["duration"] for p in placed)
            if self.best is None or cost < self.best_cost - 1e-9:
                self.best_cost = cost
                self.best = [dict(p) for p in placed]
            return
        driver = self.pick_driver(rem, {})
        if driver is None:
            return
        for B in self.bundle_choices(driver, rem):
            full = rem[driver["req_id"]]
            cands = self.placements(B, full)
            length = full
            if not cands:
                length = self.max_fit_length(B, full)
                if length <= EPS:
                    continue
                cands = self.placements(B, length)
            for (dev_id, s, e, cs, setup) in cands[:6]:
                block_start = cs if setup > EPS else s
                self.blocks[dev_id].append([block_start, e, B[0]["filter"]])
                shot = {
                    "device_id": dev_id,
                    "grid_id": B[0]["grid_id"],
                    "filter": B[0]["filter"],
                    "start": s,
                    "end": e,
                    "setup_start": cs if setup > EPS else None,
                    "setup_sec": setup,
                    "duration": e - s,
                    "bundle_req_ids": [r["req_id"] for r in B],
                }
                placed.append(shot)
                new_rem = dict(rem)
                for r in B:
                    new_rem[r["req_id"]] = max(0.0, rem[r["req_id"]] - length)
                self.dfs(new_rem, placed)
                placed.pop()
                self.blocks[dev_id].pop()
                if self.best is not None and self.nodes > self.node_budget:
                    return

    def pack(self, plan_ids: Set[str]) -> Optional[List[Dict[str, Any]]]:
        rem: Dict[str, float] = {}
        for w in self.state["work"]:
            if w["plan_id"] in plan_ids and w["rem"] > EPS:
                rem[w["req_id"]] = w["rem"]
        if not rem:
            return []
        self.dfs(rem, [])
        return self.best


# ---------------------------------------------------------------------------
# Global optimisation over plan subsets
# ---------------------------------------------------------------------------

def optimize_schedule(state: Dict[str, Any], now: float) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    work = state["work"]
    out_plans = [p for p in state["plan_rows"]
                 if any(w["plan_id"] == p["plan_id"] and w["rem"] > EPS for w in work)]
    already = [p["plan_id"] for p in state["plan_rows"]
               if not any(w["plan_id"] == p["plan_id"] and w["rem"] > EPS for w in work)]

    # Common case: every outstanding plan can be completed together.
    full = Packer(state, now, node_budget=6000, time_budget=2.5)
    specs = full.pack({p["plan_id"] for p in out_plans})
    if specs is not None:
        return specs, {"chosen_plan_ids": [p["plan_id"] for p in out_plans],
                       "already_complete_plan_ids": already, "search": "all"}

    n = len(out_plans)
    if n == 0:
        return [], {"chosen_plan_ids": [], "already_complete_plan_ids": already, "search": "empty"}

    overall_deadline = time.monotonic() + 4.0
    best_specs: Optional[List[Dict[str, Any]]] = None
    best_key = None
    chosen: List[str] = []
    for size in range(n - 1, 0, -1):
        if time.monotonic() > overall_deadline:
            break
        feasible_any = False
        combos = list(combinations([p["plan_id"] for p in out_plans], size))
        # Deterministic order.
        combos.sort()
        for combo in combos:
            if time.monotonic() > overall_deadline:
                break
            pkr = Packer(state, now, node_budget=1800, time_budget=0.8)
            sp = pkr.pack(set(combo))
            if sp is None:
                continue
            feasible_any = True
            cost = sum(x["duration"] for x in sp)
            key = (round(cost, 6), combo)
            if best_key is None or key < best_key:
                best_key = key
                best_specs = sp
                chosen = list(combo)
        if feasible_any:
            break
    if best_specs is None:
        return [], {"chosen_plan_ids": [], "already_complete_plan_ids": already, "search": "none"}
    return best_specs, {"chosen_plan_ids": chosen,
                        "already_complete_plan_ids": already, "search": "subset"}


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------

class ObservatoryService:
    def __init__(self, db_path: Optional[str] = None,
                 archive_root: Optional[str] = None):
        self.store = Store(db_path)
        self.archives = ArchiveService(self.store, archive_root)
        # Transient candidate/alert/follow-up layer shares the same SQLite
        # database and the same process lock; QC result补报 flows through
        # report_result and then re-runs transient recognition.
        self.transients = TransientService(self.store)
        # Reproducible calibrated data-product layer (v1.3): calibration
        # frames, versioned recipes, frozen product requests and the
        # independently-restartable worker's claim/commit API.  Product bytes
        # live under <archive-root>/products and are content-addressed.
        self.calibration = CalibrationService(
            self.store, self.archives)
        self._last_objective: Dict[str, Any] = {}

    def close(self) -> None:
        self.store.close()

    # -- setup operations ------------------------------------------------
    def create_group(self, body: dict) -> dict:
        gid = M.first_key(body, ["group_id", "groupId", "id"])
        if not gid:
            gid = new_id("grp")
        gid = str(gid)
        name = M.first_key(body, ["name", "title", "group_name"])
        row = self.store.upsert_group(gid, str(name) if name else gid, body)
        self.store.log_event("group_created", gid, {"name": row["name"]})
        return M.group_dict(row)

    def create_plan(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        norm = M.normalize_plan(body, now)
        gid = norm["group_id"]
        if not self.store.get_group(gid):
            self.store.upsert_group(gid, gid, {"auto": True})
        plan_id = norm["plan_id"] or new_id("pln")
        title = norm["title"]
        existing = self.store.get_plan(plan_id)
        ts = time.time()
        if existing:
            self.store.execute(
                "UPDATE plans SET group_id=?, title=?, payload=? WHERE plan_id=?",
                (gid, title, json.dumps(body, ensure_ascii=False), plan_id),
            )
        else:
            self.store.execute(
                "INSERT INTO plans(plan_id,group_id,title,created_at,payload) VALUES(?,?,?,?,?)",
                (plan_id, gid, title, ts, json.dumps(body, ensure_ascii=False)),
            )
        new_req_ids: Set[str] = set()
        for r in norm["requirements"]:
            rid = r["req_id"]
            new_req_ids.add(rid)
            wins_json = json.dumps([list(w) for w in r["windows"]])
            self.store.execute(
                """INSERT INTO requirements(req_id,plan_id,group_id,grid_id,filter,
                       need_sec,windows_json,seq,payload)
                   VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(req_id) DO UPDATE SET
                     plan_id=excluded.plan_id, group_id=excluded.group_id,
                     grid_id=excluded.grid_id, filter=excluded.filter,
                     need_sec=excluded.need_sec, windows_json=excluded.windows_json,
                     seq=excluded.seq, payload=excluded.payload""",
                (rid, plan_id, gid, r["grid_id"], r["filter"], r["need_sec"],
                 wins_json, r["seq"], json.dumps(r["payload"], ensure_ascii=False)),
            )
        # Remove requirements that disappeared in an update.
        old_reqs = self.store.get_requirements(plan_id)
        for old in old_reqs:
            if old["req_id"] not in new_req_ids:
                self.store.execute("DELETE FROM requirements WHERE req_id=?", (old["req_id"],))
        self.store.log_event("plan_created", plan_id,
                             {"group_id": gid, "requirements": len(norm["requirements"])})
        view = self.replan(now=now)
        return self.plan_detail(plan_id, now=now, schedule_view=view)

    def register_device(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        d = M.normalize_device(body)
        ts = time.time()
        existing = self.store.get_device(d["device_id"])
        self.store.execute(
            """INSERT INTO devices(device_id,name,filters_json,change_sec,initial_filter,
                   created_at,payload) VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(device_id) DO UPDATE SET name=excluded.name,
                 filters_json=excluded.filters_json, change_sec=excluded.change_sec,
                 initial_filter=excluded.initial_filter, payload=excluded.payload""",
            (d["device_id"], d["name"], json.dumps(d["filters"]), d["change_sec"],
             d["initial_filter"], existing["created_at"] if existing else ts,
             json.dumps(body, ensure_ascii=False)),
        )
        if d["availability"]:
            self.store.execute("DELETE FROM device_intervals WHERE device_id=? AND kind='available'",
                               (d["device_id"],))
            for a, b in d["availability"]:
                self.store.execute(
                    """INSERT INTO device_intervals(interval_id,device_id,kind,start,end,note,created_at,payload)
                       VALUES(?,?, 'available',?,?,?,?,?)""",
                    (new_id("ivl"), d["device_id"], a, b, None, ts, "{}"),
                )
        if d["downtime"]:
            self.store.execute("DELETE FROM device_intervals WHERE device_id=? AND kind='downtime'",
                               (d["device_id"],))
            for a, b in d["downtime"]:
                self.store.execute(
                    """INSERT INTO device_intervals(interval_id,device_id,kind,start,end,note,created_at,payload)
                       VALUES(?,?, 'downtime',?,?,?,?,?)""",
                    (new_id("ivl"), d["device_id"], a, b, "initial", ts, "{}"),
                )
        self.store.log_event("device_registered", d["device_id"],
                             {"filters": d["filters"], "change_sec": d["change_sec"]})
        self.replan(now=now)
        return self.device_detail(d["device_id"])

    def add_intervals(self, body: dict, force_kind: Optional[str] = None,
                      now: Optional[float] = None) -> List[dict]:
        now = now or tu.now_epoch()
        device_id, kind, windows, note = M.normalize_interval_body(body)
        if force_kind:
            kind = force_kind
        if not self.store.get_device(device_id):
            raise ServiceError(404, "device_not_found", f"unknown device {device_id}")
        ts = time.time()
        rows = []
        for a, b in windows:
            iid = new_id("ivl")
            self.store.execute(
                """INSERT INTO device_intervals(interval_id,device_id,kind,start,end,note,created_at,payload)
                   VALUES(?,?,?,?,?,?,?,?)""",
                (iid, device_id, kind, a, b, note, ts,
                 json.dumps({"source": "api"}, ensure_ascii=False)),
            )
            rows.append({"interval_id": iid, "device_id": device_id, "kind": kind,
                         "start": tu.isoformat(a), "end": tu.isoformat(b),
                         "start_epoch": a, "end_epoch": b, "note": note})
        self.store.log_event(f"interval_{kind}", device_id, {"windows": len(windows), "note": note})
        self.replan(now=now)
        return rows

    def add_downtime(self, body: dict, now: Optional[float] = None) -> List[dict]:
        return self.add_intervals(body, force_kind="downtime", now=now)

    def create_grant(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        g = M.normalize_grant(body)
        a, b = sorted([g["group_a"], g["group_b"]])
        # Idempotent dedupe of an identical active agreement.
        for row in self.store.list_grants(active_only=True):
            pair = sorted([row["group_a"], row["group_b"]])
            if (pair == [a, b] and (row.get("grid_id") == g["grid_id"])
                    and (row.get("filter") == g["filter"])):
                payload = _loads(row.get("payload"), {})
                if payload.get("req_ids") == g["req_ids"]:
                    self.replan(now=now)
                    return M.grant_dict(row)
        gid = g["grant_id"] or new_id("grt")
        self.store.execute(
            """INSERT INTO share_grants(grant_id,group_a,group_b,grid_id,filter,created_at,payload)
               VALUES(?,?,?,?,?,?,?)""",
            (gid, a, b, g["grid_id"], g["filter"], time.time(),
             json.dumps({"req_ids": g["req_ids"], "raw": g["raw"]}, ensure_ascii=False)),
        )
        self.store.log_event("share_grant_created", gid, {"groups": [a, b]})
        self.replan(now=now)
        return M.grant_dict(self.store.get_grant(gid))  # type: ignore[arg-type]

    def withdraw_grant(self, grant_id: Optional[str] = None,
                       body: Optional[dict] = None, now: Optional[float] = None) -> List[dict]:
        now = now or tu.now_epoch()
        body = body or {}
        targets: List[dict] = []
        if grant_id:
            row = self.store.get_grant(grant_id)
            if not row:
                raise ServiceError(404, "grant_not_found", f"unknown grant {grant_id}")
            targets.append(row)
        else:
            gid = M.first_key(body, ["grant_id", "grantId", "id"])
            if gid:
                row = self.store.get_grant(str(gid))
                if not row:
                    raise ServiceError(404, "grant_not_found", f"unknown grant {gid}")
                targets.append(row)
            else:
                g = M.normalize_grant(body)
                a, b = sorted([g["group_a"], g["group_b"]])
                for row in self.store.list_grants(active_only=True):
                    if sorted([row["group_a"], row["group_b"]]) == [a, b]:
                        if g["grid_id"] is None or row.get("grid_id") == g["grid_id"]:
                            if g["filter"] is None or row.get("filter") == g["filter"]:
                                targets.append(row)
        if not targets:
            raise ServiceError(404, "grant_not_found", "no active share grant matched")
        revoked = []
        for row in targets:
            if row["revoked_at"] is None:
                self.store.execute("UPDATE share_grants SET revoked_at=? WHERE grant_id=?",
                                   (time.time(), row["grant_id"]))
                self.store.log_event("share_grant_withdrawn", row["grant_id"])
            revoked.append(M.grant_dict(self.store.get_grant(row["grant_id"])))  # type: ignore[arg-type]
        self.replan(now=now)
        return revoked

    # -- scheduling -------------------------------------------------------
    def replan(self, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        with self.store.lock:
            state = gather_state(self.store, now)
            specs, info = optimize_schedule(state, now)
            gen_row = self.store.query_one("SELECT COALESCE(MAX(generation),0)+1 AS g FROM shots")
            generation = int(gen_row["g"]) if gen_row else 1
            ts = time.time()
            # Unstarted commitments are replaceable; keep started/completed
            # shots and all history untouched.
            self.store.execute(
                "UPDATE shots SET status='cancelled', cancel_reason='replan', updated_at=? "
                "WHERE status='planned'",
                (ts,),
            )
            req_by_id = {w["req_id"]: w for w in state["work"]}
            for sp in specs:
                sid = new_id("sh")
                attribution = []
                for rid in sp["bundle_req_ids"]:
                    w = req_by_id.get(rid)
                    if not w:
                        continue
                    attribution.append({
                        "plan_id": w["plan_id"],
                        "group_id": w["group_id"],
                        "req_id": rid,
                        "grid_id": w["grid_id"],
                        "filter": w["filter"],
                        "sec": round(sp["duration"], 6),
                    })
                self.store.execute(
                    """INSERT INTO shots(shot_id,generation,device_id,grid_id,filter,
                           planned_start,planned_end,duration_sec,setup_start,setup_sec,
                           status,attribution_json,created_at,updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,'planned',?,?,?)""",
                    (sid, generation, sp["device_id"], sp["grid_id"], sp["filter"],
                     sp["start"], sp["end"], sp["duration"], sp["setup_start"],
                     sp["setup_sec"], json.dumps(attribution, ensure_ascii=False), ts, ts),
                )
            self.store.log_event("replan", None, {
                "generation": generation, "shots": len(specs),
                "chosen": info["chosen_plan_ids"], "search": info["search"],
            })
            self._last_objective = info
        return self.schedule_view(now=now)

    def schedule_view(self, now: Optional[float] = None, *, auto_reconcile: bool = True) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        planned_rows = self.store.list_shots(status="planned")
        if auto_reconcile and planned_rows and any(
                (s["planned_end"] or 0) < now - 1.0 for s in planned_rows):
            return self.replan(now=now)
        state = gather_state(self.store, now)
        planned = [M.shot_dict(s) for s in self.store.list_shots(status="planned")]
        active = [M.shot_dict(s) for s in self.store.list_shots(status="started")]
        # Real progress (qualified results + running committed shots).
        plans_progress = [self.plan_progress(p["plan_id"], now=now)
                          for p in state["plan_rows"]]
        # Forecast coverage if every returned planned shot delivers fully and
        # every already-running shot delivers its committed duration.
        forecast_cov: Dict[str, float] = dict(state["qualified_map"])
        for rid, sec in state["inflight_map"].items():
            forecast_cov[rid] = forecast_cov.get(rid, 0.0) + sec
        for s in planned_rows:
            for a in _loads(s.get("attribution_json"), []):
                rid = a.get("req_id")
                if rid:
                    forecast_cov[rid] = forecast_cov.get(rid, 0.0) + float(a.get("sec") or 0.0)
        forecast_complete = [
            p["plan_id"] for p in state["plan_rows"]
            if all(forecast_cov.get(r["req_id"], 0.0) >= float(r["need_sec"]) - 1e-6
                   for r in state["req_rows"] if r["plan_id"] == p["plan_id"])
        ]
        complete_now = [p["plan_id"] for p in state["plan_rows"]
                        if all(state["qualified_map"].get(r["req_id"], 0.0)
                               >= float(r["need_sec"]) - 1e-6
                               for r in state["req_rows"]
                               if r["plan_id"] == p["plan_id"])]
        total_pending = round(sum(float(s["duration_sec"]) for s in planned_rows), 6)
        shared = sum(1 for s in planned_rows
                     if len({a.get("plan_id") for a in _loads(s.get("attribution_json"), [])
                              if a.get("plan_id")}) > 1)
        view = {
            "now": now,
            "now_iso": tu.isoformat(now),
            "schedule": planned,
            "commitments": planned,
            "shots": planned,
            "planned_shots": planned,
            "active_shots": active,
            "running_shots": active,
            "objective": {
                "max_completed_plans": len(forecast_complete),
                "forecast_completed_plan_ids": forecast_complete,
                "completed_now_plan_ids": complete_now,
                "completed_plan_count_now": len(complete_now),
                "total_unstarted_exposure_sec": total_pending,
                "total_pending_exposure_sec": total_pending,
                "planned_shot_count": len(planned),
                "shared_shot_count": shared,
                "tie_break": "deterministic",
            },
            "plans": plans_progress,
        }
        return view

    # -- receipts / results ----------------------------------------------
    def _find_shot_for_receipt(self, body: dict) -> Optional[dict]:
        ref = M.first_key(body, ["shot_id", "commitment_id", "shotId", "commitmentId", "id"])
        if ref:
            row = self.store.get_shot(str(ref))
            if row:
                return row
        device_id = M.first_key(body, ["device_id", "deviceId", "device"])
        grid = M.first_key(body, ["grid_id", "gridId", "grid", "actual_grid"])
        filt = M.first_key(body, ["filter", "filter_id", "filterId", "actual_filter"])
        if device_id:
            for status in ("started", "planned"):
                rows = self.store.list_shots(status=status, device_id=str(device_id))
                if grid or filt:
                    matched = [s for s in rows
                               if (not grid or s["grid_id"] == str(grid))
                               and (not filt or s["filter"] == str(filt))]
                    if matched:
                        return matched[0]
                if rows and status == "started":
                    return rows[0]
                if rows:
                    return rows[0]
        return None

    def start_receipt(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        if not isinstance(body, dict):
            raise ServiceError(400, "bad_request", "body must be a JSON object")
        with self.store.transaction(immediate=True) as conn:
            shot = self._find_shot_for_receipt(body)
            if shot is None:
                # Ad-hoc start for a device with no prior commitment.
                device_id = M.first_key(body, ["device_id", "deviceId", "device"])
                if not device_id or not self.store.get_device(str(device_id)):
                    raise ServiceError(404, "shot_not_found",
                                       "no matching commitment and no known device")
                active = self.store.active_shot_on_device(str(device_id))
                if active:
                    raise ServiceError(409, "device_busy",
                                       f"device {device_id} already has an active shutter "
                                       f"{active['shot_id']}")
                sid = new_id("sh")
                actual_start = tu.parse_time(M.first_key(
                    body, ["actual_start", "start_time", "start_at", "start",
                           "timestamp", "time", "at"])) or now
                grid = str(M.first_key(body, ["grid_id", "grid", "actual_grid"], default=""))
                filt = str(M.first_key(body, ["filter", "filter_id", "actual_filter"], default=""))
                dur = float(M.first_key(body, ["duration_sec", "exposure_sec"], default=0) or 0)
                attr = body.get("attribution") or []
                self.store.execute(
                    """INSERT INTO shots(shot_id,generation,device_id,grid_id,filter,
                           planned_start,planned_end,duration_sec,status,attribution_json,
                           start_attribution_json,actual_start,actual_grid,actual_filter,
                           start_receipt_json,started_at,created_at,updated_at)
                       VALUES(?,?,?,?,?,?,?,?,'started',?,?,?,?,?,?,?,?)""",
                    (sid, 0, str(device_id), grid or "UNKNOWN", filt or "UNKNOWN",
                     actual_start, actual_start + dur, dur,
                     json.dumps(attr, ensure_ascii=False),
                     json.dumps(attr, ensure_ascii=False),
                     actual_start, grid or None, filt or None,
                     json.dumps(body, ensure_ascii=False), now, now, now),
                )
                self.store.log_event("start_receipt", sid, {"device_id": device_id, "adhoc": True})
                shot = self.store.get_shot(sid)  # type: ignore[assignment]
            else:
                sid = shot["shot_id"]
                device_id = shot["device_id"]
                recv_device = M.first_key(body, ["device_id", "deviceId", "device"])
                if recv_device is not None and str(recv_device) != device_id:
                    raise ServiceError(400, "device_mismatch",
                                       f"receipt device {recv_device} != commitment device {device_id}")
                if shot["status"] == "cancelled":
                    raise ServiceError(409, "commitment_superseded",
                                       f"commitment {sid} was cancelled by a later replan; "
                                       f"fetch the current schedule")
                if shot["status"] == "completed":
                    raise ServiceError(409, "shot_already_completed",
                                       f"shot {sid} already has a result report")
                active = self.store.active_shot_on_device(device_id, exclude_shot_id=sid)
                if active is not None:
                    raise ServiceError(409, "device_busy",
                                       f"device {device_id} already accepts only one active "
                                       f"shutter ({active['shot_id']}); close it with a result "
                                       f"report first")
                if shot["status"] == "started":
                    # Idempotent duplicate receipt for the same shutter.
                    self.store.log_event("start_receipt_duplicate", sid)
                    return {"shot": M.shot_dict(self.store.get_shot(sid)), "accepted": True,
                            "idempotent": True}
                actual_start = tu.parse_time(M.first_key(
                    body, ["actual_start", "start_time", "start_at", "start",
                           "timestamp", "time", "at", "receipt_time", "recorded_at"]))
                if actual_start is None:
                    actual_start = now
                actual_grid = M.first_key(body, ["actual_grid", "grid_id", "grid"])
                actual_filter = M.first_key(body, ["actual_filter", "filter_id", "filter"])
                # Freeze the attribution as committed at start time.
                self.store.execute(
                    """UPDATE shots SET status='started', actual_start=?,
                           actual_grid=COALESCE(?, actual_grid),
                           actual_filter=COALESCE(?, actual_filter),
                           start_attribution_json=attribution_json,
                           start_receipt_json=?, started_at=?, updated_at=?
                       WHERE shot_id=?""",
                    (actual_start,
                     str(actual_grid) if actual_grid is not None else None,
                     str(actual_filter) if actual_filter is not None else None,
                     json.dumps(body, ensure_ascii=False), now, now, sid),
                )
                self.store.log_event("start_receipt", sid, {"device_id": device_id})
            return {"shot": M.shot_dict(self.store.get_shot(sid)), "accepted": True,
                    "idempotent": False}

    def report_result(self, body: dict, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        if not isinstance(body, dict):
            raise ServiceError(400, "bad_request", "body must be a JSON object")
        shot = self._find_shot_for_receipt(body)
        created_ad_hoc = False
        if shot is None:
            # A result for an exposure the service never planned: record it and
            # attribute explicitly if the caller supplied attribution/plan ids.
            device_id = M.first_key(body, ["device_id", "deviceId", "device"])
            if not device_id or not self.store.get_device(str(device_id)):
                raise ServiceError(404, "shot_not_found",
                                   "no matching shot; supply shot_id or a known device_id")
            sid = new_id("sh")
            shot = {
                "shot_id": sid, "device_id": str(device_id),
                "grid_id": M.first_key(body, ["grid_id", "grid"], default="UNKNOWN"),
                "filter": M.first_key(body, ["filter", "filter_id"], default="UNKNOWN"),
                "planned_start": now, "planned_end": now, "duration_sec": 0,
                "attribution_json": json.dumps(body.get("attribution") or []),
                "start_attribution_json": None,
            }
            created_ad_hoc = True
        sid = shot["shot_id"]
        if not created_ad_hoc and shot.get("status") == "cancelled":
            # A result for a superseded commitment still records the actual
            # exposure (device time was consumed) but it carries no commitment
            # attribution beyond the frozen one if any.
            pass
        actual_start, actual_end, ag, af = M.resolve_actual_interval(body, shot, now)
        qinfo = M.quality_from_report(body, max(0.0, actual_end - actual_start))
        qsec = qinfo["qualified_sec"]

        attr_source = shot.get("start_attribution_json") or shot.get("attribution_json") or "[]"
        attr = _loads(attr_source, [])
        # Explicit attribution in the report overrides for ad-hoc / late reports.
        if body.get("attribution") is not None:
            attr = body["attribution"]

        with self.store.transaction() as conn:
            if created_ad_hoc:
                self.store.execute(
                    """INSERT INTO shots(shot_id,generation,device_id,grid_id,filter,
                           planned_start,planned_end,duration_sec,status,attribution_json,
                           actual_start,actual_end,actual_grid,actual_filter,qc_passed,
                           quality,quality_score,qualified_sec,report_json,reported_at,
                           created_at,updated_at)
                       VALUES(?,0,?,?,?,?,?,?,'completed',?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (sid, shot["device_id"], str(shot["grid_id"]), str(shot["filter"]),
                     actual_start, actual_end, actual_end - actual_start,
                     json.dumps(attr, ensure_ascii=False),
                     actual_start, actual_end, ag, af,
                     1 if qinfo["qc_passed"] else (0 if qinfo["qc_passed"] is False else None),
                     qinfo["quality_label"], qinfo["quality_score"], qsec,
                     json.dumps(body, ensure_ascii=False), now, now, now),
                )
            else:
                self.store.execute(
                    """UPDATE shots SET status='completed', actual_start=?, actual_end=?,
                           actual_grid=?, actual_filter=?, qc_passed=?, quality=?,
                           quality_score=?, qualified_sec=?, report_json=?, reported_at=?,
                           updated_at=?
                       WHERE shot_id=?""",
                    (actual_start, actual_end, ag, af,
                     None if qinfo["qc_passed"] is None else (1 if qinfo["qc_passed"] else 0),
                     qinfo["quality_label"], qinfo["quality_score"], qsec,
                     json.dumps(body, ensure_ascii=False), now, now, sid),
                )
            # Rebuild contribution rows for this shot (late corrections replace).
            self.store.execute("DELETE FROM contributions WHERE shot_id=?", (sid,))
            for a in attr:
                rid = a.get("req_id")
                plan_id = a.get("plan_id")
                group_id = a.get("group_id")
                cgrid = a.get("grid_id")
                cfilt = a.get("filter")
                target_req = None
                if cgrid == ag and cfilt == af and rid:
                    target_req = self.store.get_req(str(rid))
                if target_req is None and plan_id:
                    # Actual key may differ from the committed key: route the
                    # qualified time to the requirement matching what was
                    # actually imaged ("which grid is still missing").
                    for r in self.store.get_requirements(str(plan_id)):
                        if r["grid_id"] == ag and r["filter"] == af:
                            target_req = r
                            break
                if target_req is not None:
                    self.store.execute(
                        """INSERT INTO contributions(shot_id,req_id,plan_id,group_id,
                               grid_id,filter,sec,created_at)
                           VALUES(?,?,?,?,?,?,?,?)
                           ON CONFLICT(shot_id,req_id) DO UPDATE SET sec=excluded.sec""",
                        (sid, target_req["req_id"], target_req["plan_id"],
                         target_req["group_id"], target_req["grid_id"],
                         target_req["filter"], qsec, now),
                    )
                elif rid and plan_id:
                    # Keep an audit contribution against the committed req even
                    # if the actual key mismatches; the progress view keys off
                    # requirement rows, so only matching rows count above.
                    pass
            self.store.log_event("result_reported", sid, {
                "qualified_sec": qsec, "actual_grid": ag, "actual_filter": af,
                "attributed": len(attr), "ad_hoc": created_ad_hoc,
            })

        view = self.replan(now=now)
        # Night QC supplements arrive through this same result entry and
        # rewrite the shot's current qualified duration; re-run transient
        # recognition so an exclusion, merge or split is emitted as a new
        # ordered alert change.
        transient_change = self.transients.reevaluate(
            reason="qc_result", ref=sid, now=now)
        updated = self.store.get_shot(sid)
        affected = []
        for a in attr:
            pid = a.get("plan_id")
            if pid and pid not in affected:
                affected.append(pid)
        progress = [self.plan_progress(pid, now=now) for pid in affected]
        return {
            "shot": M.shot_dict(updated),  # type: ignore[arg-type]
            "qualified_sec": qsec,
            "progress": progress,
            "schedule": view["schedule"],
            "objective": view["objective"],
            "view": view,
            "transient_change": transient_change,
        }

    # -- views ------------------------------------------------------------
    def plan_progress(self, plan_id: str, now: Optional[float] = None,
                      qualified_override: Optional[Dict[str, float]] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        plan = self.store.get_plan(plan_id)
        if not plan:
            raise ServiceError(404, "plan_not_found", f"unknown plan {plan_id}")
        req_rows = self.store.get_requirements(plan_id)
        if qualified_override is not None:
            qmap = qualified_override
            imap: Dict[str, float] = {}
        else:
            state = gather_state(self.store, now)
            qmap = state["qualified_map"]
            imap = state["inflight_map"]
        return M.plan_progress_dict(plan, req_rows, qmap, imap)

    def plan_detail(self, plan_id: str, now: Optional[float] = None,
                    schedule_view: Optional[dict] = None) -> Dict[str, Any]:
        prog = self.plan_progress(plan_id, now=now)
        out = {"plan": prog}
        if schedule_view is not None:
            out["schedule"] = [s for s in schedule_view["schedule"]
                               if any(a.get("plan_id") == plan_id for a in s.get("attribution", []))]
        return out

    def device_detail(self, device_id: str) -> Dict[str, Any]:
        row = self.store.get_device(device_id)
        if not row:
            raise ServiceError(404, "device_not_found", f"unknown device {device_id}")
        ivs = self.store.list_intervals(device_id)
        d = M.device_dict(row, ivs)
        d["active_shot"] = next((M.shot_dict(s) for s in self.store.list_shots(status="started",
                                                                               device_id=device_id)), None)
        d["planned_shots"] = [M.shot_dict(s) for s in self.store.list_shots(status="planned",
                                                                             device_id=device_id)]
        return d

    def full_state(self, now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        view = self.schedule_view(now=now)
        return {
            "service": "shared-observatory",
            "now": now,
            "now_iso": tu.isoformat(now),
            "groups": [M.group_dict(g) for g in self.store.list_groups()],
            "plans": view["plans"],
            "devices": [self.device_detail(d["device_id"]) for d in self.store.list_devices()],
            "share_grants": [M.grant_dict(g) for g in self.store.list_grants()],
            "schedule": view["schedule"],
            "active_shots": view["active_shots"],
            "objective": view["objective"],
            "archive": self.archives.summary(),
            "calibration": self.calibration.overview(),
        }

    def startup_reconcile(self) -> Dict[str, Any]:
        """Continue from persisted station state after a process restart."""
        return self.replan()
