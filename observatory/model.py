"""Normalization of request payloads and serialization of domain rows.

The HTTP contract is canonical snake_case, but the ingest layer accepts the
common alternative spellings a client/test harness might use.  Output objects
also carry short aliases (``id``, ISO ``start``/``end``) for convenience.
"""
from __future__ import annotations

import json
import uuid
from typing import Any, Dict, List, Optional, Tuple

from . import timeutil as tu


def _default_req_id() -> str:
    return "req_" + uuid.uuid4().hex[:12]

PASS_WORDS = {
    "good", "pass", "passed", "ok", "okay", "success", "successful",
    "qualified", "valid", "fine", "yes", "true", "excellent", "a", "accept",
    "accepted", "nominal", "正常", "合格", "通过", "优", "良",
}
FAIL_WORDS = {
    "bad", "fail", "failed", "failure", "reject", "rejected", "poor",
    "invalid", "unqualified", "no", "false", "error", "abort", "aborted",
    "qc_fail", "不合格", "失败", "差", "废弃",
}
PARTIAL_WORDS = {"partial", "part", "incomplete", "部分", "残缺"}


def first_key(d: dict, keys: List[str], default: Any = None) -> Any:
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return default


def as_str_list(v: Any) -> List[str]:
    if v is None:
        return []
    if isinstance(v, str):
        return [x.strip() for x in v.replace(",", " ").split() if x.strip()]
    if isinstance(v, (list, tuple)):
        return [str(x).strip() for x in v if str(x).strip()]
    return [str(v)]


# ---------------------------------------------------------------------------
# Plans / requirements
# ---------------------------------------------------------------------------

def _normalize_need(body: dict, item: dict) -> float:
    raw = first_key(
        item,
        [
            "min_exposure_sec", "minimum_exposure_sec", "required_exposure_sec",
            "required_sec", "required_seconds", "need_sec", "need_seconds",
            "min_exposure", "exposure_sec", "exposure_seconds", "duration_sec",
            "duration_seconds", "target_sec", "required_duration_sec",
            "min_duration_sec", "minimum_duration_sec", "need", "required",
            "exposure", "exposure_time", "exposure_duration", "duration",
            "seconds", "total_exposure_sec", "accumulated_exposure_sec",
            "min_valid_exposure_sec", "valid_exposure_sec", "need_duration_sec",
            "target_duration_sec", "min_exposure_seconds",
        ],
    )
    if raw is None:
        raw = first_key(
            body,
            [
                "min_exposure_sec", "minimum_exposure_sec", "required_sec",
                "need_sec", "min_exposure", "exposure_sec", "duration_sec",
                "min_duration_sec", "exposure_time", "exposure_duration",
            ],
        )
    if raw is None:
        raise ValueError("requirement is missing minimum cumulative exposure "
                         "(e.g. min_exposure_sec)")
    val = float(raw)
    if val <= 0:
        raise ValueError("required exposure must be positive")
    return val


def normalize_plan(body: dict, now: float) -> Dict[str, Any]:
    if not isinstance(body, dict):
        raise ValueError("request body must be a JSON object")
    group_id = first_key(body, ["group_id", "groupId", "group", "owner_group_id",
                                "ownerGroupId", "owner", "group_name"])
    if group_id is None or str(group_id).strip() == "":
        raise ValueError("plan requires group_id")
    group_id = str(group_id)

    plan_id = first_key(body, ["plan_id", "planId", "id"])
    plan_id = str(plan_id) if plan_id else None
    title = first_key(body, ["title", "name", "label", "plan_name"])
    title = str(title) if title is not None else None

    plan_windows_raw = first_key(body, [
        "windows", "time_windows", "timeWindows", "window", "allowed_windows",
        "observation_windows", "obs_windows",
    ])
    if plan_windows_raw is None:
        p_start = first_key(body, ["start", "start_time", "start_at", "begin",
                                   "window_start"])
        p_end = first_key(body, ["end", "end_time", "end_at", "finish", "window_end"])
        if p_start is not None and p_end is not None:
            plan_windows_raw = [[p_start, p_end]]
    try:
        plan_windows = tu.parse_windows(plan_windows_raw, field_name="plan windows")
    except ValueError:
        plan_windows = []

    grid_windows_raw = first_key(body, [
        "grid_windows", "gridWindows", "windows_by_grid", "grid_time_windows",
        "grid_windows_map", "grids_windows",
    ])
    grid_windows: Dict[str, List[Tuple[float, float]]] = {}
    if isinstance(grid_windows_raw, dict):
        for gid, wins in grid_windows_raw.items():
            grid_windows[str(gid)] = tu.parse_windows(wins, field_name=f"grid {gid} windows")

    raw_reqs = first_key(body, [
        "requirements", "reqs", "items", "grids", "cells", "targets",
        "observations", "grid_list",
    ], default=[])
    if isinstance(raw_reqs, dict):
        # Maybe a mapping grid -> requirement spec.
        raw_reqs = [dict(v, grid_id=k) if isinstance(v, dict) else {"grid_id": k, "windows": v}
                    for k, v in raw_reqs.items()]
    if not isinstance(raw_reqs, list) or not raw_reqs:
        raise ValueError("plan requires at least one requirement/grid "
                         "(requirements/grids list)")

    default_filter = first_key(body, ["filter", "filter_id", "filterId", "band"])
    default_need = None
    for k in ("min_exposure_sec", "minimum_exposure_sec", "required_sec", "need_sec",
              "min_exposure", "exposure_sec", "duration_sec", "min_duration_sec"):
        if body.get(k) is not None:
            default_need = float(body[k])
            break

    requirements: List[Dict[str, Any]] = []
    seen_keys = set()
    seq = 0
    for idx, item in enumerate(raw_reqs):
        if not isinstance(item, dict):
            raise ValueError(f"requirement #{idx+1} must be an object")
        # Expand {"filters": ["R","V"], ...} into one requirement per filter.
        filters = item.get("filters") or item.get("filter_list")
        single_filter = first_key(item, ["filter", "filter_id", "filterId", "band",
                                         "filter_name"])
        if filters and not single_filter:
            filter_values = as_str_list(filters)
        elif single_filter is not None:
            filter_values = as_str_list(single_filter)
        elif default_filter is not None:
            filter_values = as_str_list(default_filter)
        else:
            raise ValueError(f"requirement #{idx+1} is missing filter")

        grid_id = first_key(item, ["grid_id", "gridId", "grid", "cell_id", "cellId",
                                   "cell", "grid_name", "sky_grid", "field_id",
                                   "field", "tile", "tile_id"])
        if grid_id is None or str(grid_id).strip() == "":
            raise ValueError(f"requirement #{idx+1} is missing grid_id")
        grid_id = str(grid_id)

        need = _normalize_need(body, item)
        # Windows: requirement-level -> grid_windows map -> plan-level.
        wins_raw = first_key(item, [
            "windows", "time_windows", "timeWindows", "window", "allowed_windows",
            "observation_windows", "obs_windows", "time_window",
        ])
        if wins_raw is None:
            # Flat per-grid window: {"start": ..., "end": ...} or aliases.
            f_start = first_key(item, ["start", "start_time", "start_at", "begin",
                                      "begin_time", "window_start", "obs_start"])
            f_end = first_key(item, ["end", "end_time", "end_at", "finish",
                                    "finish_time", "window_end", "obs_end"])
            if f_start is not None and f_end is not None:
                wins_raw = [[f_start, f_end]]
        if wins_raw is not None:
            windows = tu.parse_windows(wins_raw, field_name=f"requirement {idx+1} windows")
        elif grid_id in grid_windows:
            windows = list(grid_windows[grid_id])
        else:
            windows = list(plan_windows)
        windows = tu.clamp_windows_to_now(windows, now)

        req_id = first_key(item, ["req_id", "requirement_id", "requirementId", "id", "reqId"])
        req_id = str(req_id) if req_id else None

        per_filter_need = item.get("filter_needs") or item.get("needs_by_filter")
        for f in filter_values:
            fneed = need
            if isinstance(per_filter_need, dict) and f in per_filter_need:
                fneed = float(per_filter_need[f])
            key = (grid_id, f)
            if key in seen_keys:
                # Merge duplicate (grid, filter) requirements by summing need.
                for r in requirements:
                    if r["grid_id"] == grid_id and r["filter"] == f:
                        r["need_sec"] += fneed
                        r["windows"] = tu.merge_intervals(r["windows"] + windows)
                        break
                continue
            seen_keys.add(key)
            requirements.append({
                "req_id": req_id or _default_req_id(),
                "grid_id": grid_id,
                "filter": f,
                "need_sec": fneed,
                "windows": windows,
                "seq": seq,
                "payload": item,
            })
            seq += 1

    return {
        "plan_id": plan_id,
        "group_id": group_id,
        "title": title,
        "requirements": requirements,
        "raw": body,
    }


# ---------------------------------------------------------------------------
# Devices
# ---------------------------------------------------------------------------

def normalize_device(body: dict) -> Dict[str, Any]:
    if not isinstance(body, dict):
        raise ValueError("request body must be a JSON object")
    device_id = first_key(body, ["device_id", "deviceId", "id"])
    if device_id is None or str(device_id).strip() == "":
        raise ValueError("device requires device_id")
    device_id = str(device_id)
    name = first_key(body, ["name", "title", "device_name", "label"])
    filters = as_str_list(first_key(body, ["filters", "filter_list", "supported_filters",
                                           "filter_ids", "bands"], default=[]))
    change_raw = first_key(body, [
        "filter_change_sec", "filter_change_seconds", "filter_change_time_sec",
        "change_sec", "change_seconds", "change_time_sec", "filter_change_time",
        "change_time", "filter_change_duration_sec", "filter_change_duration",
        "change_duration_sec", "change_duration",
    ])
    change_sec = float(change_raw) if change_raw is not None else 0.0
    minutes = first_key(body, ["filter_change_minutes", "change_minutes",
                              "filter_change_min", "change_min"])
    if minutes is not None:
        change_sec += float(minutes) * 60.0
    if change_sec < 0:
        raise ValueError("filter change time must be non-negative")
    initial_filter = first_key(body, ["initial_filter", "current_filter", "mounted_filter",
                                      "initial_filter_id", "filter"])
    if initial_filter is not None:
        initial_filter = str(initial_filter)

    avail_raw = first_key(body, [
        "availability_windows", "available_windows", "availability", "windows",
        "time_windows", "usable_windows", "available", "availability_intervals",
    ])
    availability = tu.parse_windows(avail_raw, field_name="device availability windows")
    down_raw = first_key(body, [
        "downtime_windows", "downtimes", "outages", "down_windows",
        "downtime_intervals", "maintenance_windows",
    ])
    downtime = tu.parse_windows(down_raw, field_name="device downtime windows")
    return {
        "device_id": device_id,
        "name": str(name) if name is not None else device_id,
        "filters": filters,
        "change_sec": change_sec,
        "initial_filter": initial_filter,
        "availability": availability,
        "downtime": downtime,
        "raw": body,
    }


def normalize_interval_body(body: dict) -> Tuple[str, str, List[Tuple[float, float]], Optional[str]]:
    """Return (device_id, kind, windows, note) for interval endpoints."""
    device_id = first_key(body, ["device_id", "deviceId", "device"])
    if not device_id:
        raise ValueError("interval requires device_id")
    kind = str(first_key(body, ["kind", "type", "interval_kind"], default="downtime")).lower()
    if kind in ("available", "availability", "free", "up", "online"):
        kind = "available"
    elif kind in ("downtime", "down", "outage", "maintenance", "unavailable", "offline", "stop"):
        kind = "downtime"
    else:
        raise ValueError(f"unknown interval kind: {kind}")
    note = first_key(body, ["note", "reason", "description", "message"])
    note = str(note) if note is not None else None
    wins_raw = first_key(body, ["windows", "intervals", "time_windows", "ranges"])
    if wins_raw is not None:
        windows = tu.parse_windows(wins_raw, field_name="intervals")
    elif body.get("start") is not None or body.get("start_time") is not None:
        windows = [tu.parse_window_pair(body, field_name="interval")]
    elif body.get("duration_sec") is not None and first_key(body, ["start", "start_time", "start_at"]):
        start = tu.parse_time(first_key(body, ["start", "start_time", "start_at"]))
        windows = [(start, start + float(body["duration_sec"]))]
    else:
        raise ValueError("interval requires windows or start/end")
    return str(device_id), kind, windows, note


# ---------------------------------------------------------------------------
# Share grants
# ---------------------------------------------------------------------------

def normalize_grant(body: dict) -> Dict[str, Any]:
    if not isinstance(body, dict):
        raise ValueError("request body must be a JSON object")
    grant_id = first_key(body, ["grant_id", "grantId", "id"])
    a = first_key(body, ["group_a", "groupA", "group_a_id", "from_group_id",
                         "grantor_group_id", "grantor", "from_group", "from",
                         "owner_group_id", "group1", "group_one", "g1"])
    b = first_key(body, ["group_b", "groupB", "group_b_id", "to_group_id",
                         "grantee_group_id", "grantee", "to_group", "to",
                         "group2", "group_two", "g2"])
    pair = first_key(body, ["group_ids", "groupIds", "groups", "group_pair",
                            "pair", "group_pair_ids"])
    if (a is None or b is None) and isinstance(pair, (list, tuple)) and len(pair) >= 2:
        a, b = pair[0], pair[1]
    if a is None or b is None:
        raise ValueError("share grant requires the two groups (group_a/group_b or group_ids)")
    a, b = str(a), str(b)
    if a == b:
        raise ValueError("share grant must be between two different groups")
    grid = first_key(body, ["grid_id", "gridId", "grid", "cell_id"])
    filt = first_key(body, ["filter", "filter_id", "filterId", "band"])
    req_ids = first_key(body, ["requirement_ids", "requirementIds", "req_ids",
                               "requirements", "scoped_req_ids"])
    if isinstance(req_ids, str):
        req_ids = as_str_list(req_ids)
    elif isinstance(req_ids, list):
        req_ids = [str(x) for x in req_ids]
    else:
        req_ids = []
    return {
        "grant_id": str(grant_id) if grant_id else None,
        "group_a": a,
        "group_b": b,
        "grid_id": str(grid) if grid is not None else None,
        "filter": str(filt) if filt is not None else None,
        "req_ids": req_ids,
        "raw": body,
    }


# ---------------------------------------------------------------------------
# Start receipts / result reports
# ---------------------------------------------------------------------------

def resolve_actual_interval(report: dict, shot: Optional[dict], now: float) -> Tuple[float, float, str, str]:
    """Determine (actual_start, actual_end, actual_grid, actual_filter)."""
    start_raw = first_key(report, ["actual_start", "start_time", "start_at", "start",
                                   "exposure_start", "began_at", "timestamp",
                                   "recorded_at", "receipt_time", "time", "at"])
    end_raw = first_key(report, ["actual_end", "end_time", "end_at", "end",
                                 "exposure_end", "finished_at", "ended_at",
                                 "finish_time"])

    duration_raw = first_key(report, ["actual_duration_sec", "actual_duration",
                                     "exposed_sec", "elapsed_sec", "captured_sec",
                                     "exposure_duration_sec", "actual_exposure_sec",
                                     "duration_sec", "exposure_sec", "duration"])
    duration = float(duration_raw) if duration_raw is not None else None
    actual_start = tu.parse_time(start_raw) if start_raw is not None else None
    actual_end = tu.parse_time(end_raw) if end_raw is not None else None

    if actual_start is None and shot is not None:
        actual_start = shot.get("actual_start") or shot.get("planned_start")
    if actual_end is None:
        if duration is not None and actual_start is not None:
            actual_end = actual_start + duration
        elif shot is not None:
            actual_end = shot.get("actual_end") or shot.get("planned_end")
    if actual_start is None:
        actual_start = now
    if actual_end is None:
        actual_end = actual_start + (shot.get("duration_sec") if shot else 0.0)
    if actual_end < actual_start:
        raise ValueError("actual end is before actual start")

    grid = first_key(report, ["actual_grid", "actual_grid_id", "grid_id", "grid",
                              "actual_cell", "cell_id"])
    filt = first_key(report, ["actual_filter", "actual_filter_id", "filter_id",
                              "filter", "actual_band", "band"])
    if grid is None and shot is not None:
        grid = shot.get("actual_grid") or shot.get("grid_id")
    if filt is None and shot is not None:
        filt = shot.get("actual_filter") or shot.get("filter")
    return float(actual_start), float(actual_end), str(grid), str(filt)


def quality_from_report(report: dict, actual_duration: float) -> Dict[str, Any]:
    """Compute the qualified (countable) seconds from a result report.

    Returns dict with keys: qualified_sec, qc_passed (Optional[bool]),
    quality_score (Optional[float]), quality_label (Optional[str]).
    """
    explicit = first_key(report, [
        "qualified_sec", "qualified_duration_sec", "qualified_seconds",
        "qualified_duration", "valid_exposure_sec", "valid_sec", "valid_seconds",
        "valid_duration_sec", "good_sec", "good_duration_sec", "good_seconds",
        "good_duration", "quality_duration_sec", "usable_sec", "usable_duration_sec",
        "effective_sec", "countable_sec",
    ])
    if explicit is not None:
        q = max(0.0, min(float(explicit), actual_duration))
        return {"qualified_sec": q, "qc_passed": None, "quality_score": None,
                "quality_label": str(first_key(report, ["quality", "qc", "quality_label"], default="")) or None}

    qc_passed = first_key(report, ["qc_passed", "qc_pass", "passed", "pass", "ok",
                                  "success", "accepted", "quality_ok", "qc",
                                  "quality_status", "qc_status"])
    score_raw = first_key(report, ["quality_score", "qc_score", "score", "quality_value",
                                   "quality"])
    label = None
    score = None

    # Nested quality object: {"passed": ..., "score": ..., "qualified_sec": ...}
    if isinstance(score_raw, dict):
        qobj = score_raw
        nested_q = first_key(qobj, ["qualified_sec", "qualified_duration_sec", "good_sec"])
        if nested_q is not None:
            return {"qualified_sec": max(0.0, min(float(nested_q), actual_duration)),
                    "qc_passed": _as_bool(qobj.get("passed", qobj.get("qc_passed"))),
                    "quality_score": _as_score(qobj.get("score") or qobj.get("quality_score")),
                    "quality_label": str(qobj.get("label") or qobj.get("grade") or "") or None}
        qc_passed = qc_passed if qc_passed is not None else qobj.get("passed", qobj.get("qc_passed"))
        score_raw = qobj.get("score") or qobj.get("quality_score") or qobj.get("value")
        label = qobj.get("label") or qobj.get("grade")
    elif isinstance(score_raw, (int, float)) and not isinstance(score_raw, bool):
        score = _as_score(score_raw)
        if score is not None:
            return {"qualified_sec": actual_duration * score,
                    "qc_passed": qc_passed if isinstance(qc_passed, bool) else (score >= 0.5),
                    "quality_score": score, "quality_label": label}
    elif isinstance(score_raw, str):
        label = score_raw
        low = score_raw.strip().lower()
        if low in PASS_WORDS:
            return {"qualified_sec": actual_duration, "qc_passed": True,
                    "quality_score": 1.0, "quality_label": score_raw}
        if low in FAIL_WORDS:
            return {"qualified_sec": 0.0, "qc_passed": False,
                    "quality_score": 0.0, "quality_label": score_raw}
        if low in PARTIAL_WORDS:
            # Captured part is assumed good; actual duration already reflects it.
            return {"qualified_sec": actual_duration, "qc_passed": True,
                    "quality_score": None, "quality_label": score_raw}
        # Maybe a numeric string.
        try:
            n = float(low)
            score = _as_score(n)
            if score is not None:
                return {"qualified_sec": actual_duration * score,
                        "qc_passed": score >= 0.5, "quality_score": score,
                        "quality_label": score_raw}
        except ValueError:
            pass

    if isinstance(qc_passed, bool):
        return {"qualified_sec": actual_duration if qc_passed else 0.0,
                "qc_passed": qc_passed, "quality_score": score, "quality_label": label}
    if isinstance(qc_passed, str):
        low = qc_passed.strip().lower()
        if low in FAIL_WORDS or low in ("0", "false", "no"):
            return {"qualified_sec": 0.0, "qc_passed": False, "quality_score": 0.0,
                    "quality_label": str(qc_passed)}
        if low in PASS_WORDS or low in ("1", "true", "yes"):
            return {"qualified_sec": actual_duration, "qc_passed": True,
                    "quality_score": 1.0, "quality_label": str(qc_passed)}
    if score is not None:
        return {"qualified_sec": actual_duration * score, "qc_passed": score >= 0.5,
                "quality_score": score, "quality_label": label}
    # No quality information: the record is treated as fully qualified.
    return {"qualified_sec": actual_duration, "qc_passed": True,
            "quality_score": None, "quality_label": label or "unknown"}


def _as_bool(v: Any) -> Optional[bool]:
    if isinstance(v, bool):
        return v
    if v is None:
        return None
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return v != 0
    s = str(v).strip().lower()
    if s in ("true", "1", "yes", "pass", "passed", "good", "ok"):
        return True
    if s in ("false", "0", "no", "fail", "failed", "bad"):
        return False
    return None


def _as_score(n: float) -> Optional[float]:
    n = float(n)
    if n < 0:
        return None
    if n <= 1.0:
        return max(0.0, min(1.0, n))
    if n <= 100.0:
        return n / 100.0
    return None


# ---------------------------------------------------------------------------
# Serialization
# ---------------------------------------------------------------------------

def windows_to_json(ivs: List[Tuple[float, float]]) -> List[Dict[str, Any]]:
    return [{"start": tu.isoformat(a), "end": tu.isoformat(b),
             "start_epoch": a, "end_epoch": b, "duration_sec": b - a} for a, b in ivs]


def shot_dict(row: dict) -> Dict[str, Any]:
    attr = json.loads(row.get("attribution_json") or "[]")
    start_attr = None
    if row.get("start_attribution_json"):
        start_attr = json.loads(row["start_attribution_json"])
    out = {
        "shot_id": row["shot_id"],
        "id": row["shot_id"],
        "commitment_id": row["shot_id"],
        "generation": row["generation"],
        "device_id": row["device_id"],
        "device": row["device_id"],
        "grid_id": row["grid_id"],
        "grid": row["grid_id"],
        "filter": row["filter"],
        "filter_id": row["filter"],
        "planned_start": row["planned_start"],
        "planned_end": row["planned_end"],
        "start_epoch": row["planned_start"],
        "end_epoch": row["planned_end"],
        "start": tu.isoformat(row["planned_start"]),
        "end": tu.isoformat(row["planned_end"]),
        "duration_sec": row["duration_sec"],
        "exposure_sec": row["duration_sec"],
        "setup_start": row.get("setup_start"),
        "setup_sec": row.get("setup_sec") or 0.0,
        "change_start": tu.isoformat(row["setup_start"]) if row.get("setup_start") else None,
        "change_start_epoch": row.get("setup_start"),
        "status": row["status"],
        "attribution": attr,
        "attribution_at_start": start_attr,
        "attributed_plan_ids": sorted({a.get("plan_id") for a in attr if a.get("plan_id")}),
        "shared": len({a.get("plan_id") for a in attr if a.get("plan_id")}) > 1,
        "created_at": tu.isoformat(row["created_at"]),
        "updated_at": tu.isoformat(row["updated_at"]),
        "cancel_reason": row.get("cancel_reason"),
        # Actual / result fields (present once reported).
        "actual_start": row.get("actual_start"),
        "actual_end": row.get("actual_end"),
        "actual_start_iso": tu.isoformat(row.get("actual_start")),
        "actual_end_iso": tu.isoformat(row.get("actual_end")),
        "actual_grid": row.get("actual_grid"),
        "actual_filter": row.get("actual_filter"),
        "qc_passed": bool(row["qc_passed"]) if row.get("qc_passed") is not None else None,
        "quality": row.get("quality"),
        "quality_score": row.get("quality_score"),
        "qualified_sec": row.get("qualified_sec"),
        "started_at": tu.isoformat(row.get("started_at")) if row.get("started_at") else None,
        "reported_at": tu.isoformat(row.get("reported_at")) if row.get("reported_at") else None,
    }
    return out


def grant_dict(row: dict) -> Dict[str, Any]:
    payload = json.loads(row.get("payload") or "{}")
    return {
        "grant_id": row["grant_id"],
        "id": row["grant_id"],
        "group_a": row["group_a"],
        "group_b": row["group_b"],
        "groups": [row["group_a"], row["group_b"]],
        "group_ids": [row["group_a"], row["group_b"]],
        "grid_id": row["grid_id"],
        "filter": row["filter"],
        "requirement_ids": payload.get("req_ids", []),
        "created_at": tu.isoformat(row["created_at"]),
        "created_epoch": row["created_at"],
        "revoked_at": tu.isoformat(row["revoked_at"]) if row.get("revoked_at") else None,
        "revoked_epoch": row.get("revoked_at"),
        "active": row.get("revoked_at") is None,
    }


def device_dict(row: dict, intervals: Optional[List[dict]] = None) -> Dict[str, Any]:
    filters = json.loads(row.get("filters_json") or "[]")
    ivs = intervals if intervals is not None else []
    avail = [i for i in ivs if i["kind"] == "available"]
    down = [i for i in ivs if i["kind"] == "downtime"]
    return {
        "device_id": row["device_id"],
        "id": row["device_id"],
        "name": row["name"],
        "filters": filters,
        "supported_filters": filters,
        "filter_change_sec": row["change_sec"],
        "change_sec": row["change_sec"],
        "initial_filter": row.get("initial_filter"),
        "current_filter": row.get("initial_filter"),
        "availability_windows": windows_to_json([(i["start"], i["end"]) for i in avail]),
        "availability": windows_to_json([(i["start"], i["end"]) for i in avail]),
        "downtime_windows": windows_to_json([(i["start"], i["end"]) for i in down]),
        "downtime": windows_to_json([(i["start"], i["end"]) for i in down]),
        "intervals": [
            {"interval_id": i["interval_id"], "kind": i["kind"],
             "start": tu.isoformat(i["start"]), "end": tu.isoformat(i["end"]),
             "start_epoch": i["start"], "end_epoch": i["end"], "note": i.get("note")}
            for i in ivs
        ],
        "created_at": tu.isoformat(row["created_at"]),
    }


def group_dict(row: dict) -> Dict[str, Any]:
    return {"group_id": row["group_id"], "id": row["group_id"], "name": row["name"],
            "created_at": tu.isoformat(row["created_at"])}


def plan_requirement_dict(req_row: dict, qualified: float, inflight: float) -> Dict[str, Any]:
    windows = json.loads(req_row.get("windows_json") or "[]")
    remaining = max(0.0, req_row["need_sec"] - qualified - inflight)
    complete = qualified + inflight >= req_row["need_sec"] - 1e-6
    return {
        "req_id": req_row["req_id"],
        "requirement_id": req_row["req_id"],
        "plan_id": req_row["plan_id"],
        "group_id": req_row["group_id"],
        "grid_id": req_row["grid_id"],
        "grid": req_row["grid_id"],
        "filter": req_row["filter"],
        "filter_id": req_row["filter"],
        "need_sec": req_row["need_sec"],
        "required_sec": req_row["need_sec"],
        "min_exposure_sec": req_row["need_sec"],
        "qualified_sec": round(qualified, 6),
        "effective_qualified_sec": round(qualified, 6),
        "in_flight_sec": round(inflight, 6),
        "remaining_sec": round(remaining, 6),
        "missing_sec": round(remaining, 6),
        "complete": complete,
        "satisfied": complete,
        "windows": windows_to_json([(w[0], w[1]) for w in windows]),
        "windows_epoch": windows,
    }


def plan_progress_dict(plan_row: dict, req_rows: List[dict],
                       qualified_map: Dict[str, float],
                       inflight_map: Dict[str, float]) -> Dict[str, Any]:
    req_dicts = [plan_requirement_dict(r, qualified_map.get(r["req_id"], 0.0),
                                       inflight_map.get(r["req_id"], 0.0))
                 for r in req_rows]
    need_total = sum(r["need_sec"] for r in req_rows)
    qual_total = sum(qualified_map.get(r["req_id"], 0.0) for r in req_rows)
    inflight_total = sum(inflight_map.get(r["req_id"], 0.0) for r in req_rows)
    missing = [r for r in req_dicts if not r["complete"]]
    missing_grids = sorted({r["grid_id"] for r in missing})
    complete = not missing
    return {
        "plan_id": plan_row["plan_id"],
        "id": plan_row["plan_id"],
        "group_id": plan_row["group_id"],
        "title": plan_row.get("title"),
        "complete": complete,
        "satisfied": complete,
        "fully_covered": complete,
        "requirements": req_dicts,
        "required_total_sec": round(need_total, 6),
        "qualified_total_sec": round(qual_total, 6),
        "in_flight_total_sec": round(inflight_total, 6),
        "remaining_total_sec": round(sum(r["remaining_sec"] for r in req_dicts), 6),
        "missing_grids": missing_grids,
        "missing": [
            {"req_id": r["req_id"], "grid_id": r["grid_id"], "filter": r["filter"],
             "remaining_sec": r["remaining_sec"]}
            for r in missing
        ],
        "missing_grid_count": len(missing_grids),
        "created_at": tu.isoformat(plan_row["created_at"]),
    }
