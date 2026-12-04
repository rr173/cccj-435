"""Time and interval helpers for the observatory backend.

All internal time values are Unix epoch seconds (float, UTC).  The HTTP layer
accepts ISO-8601 strings (with or without timezone; naive strings are treated
as UTC), epoch numbers, and emits ISO-8601 UTC strings plus epoch fields.
"""
from __future__ import annotations

import datetime as _dt
import re
from typing import Iterable, List, Sequence, Tuple

Interval = Tuple[float, float]

# A generous planning horizon used only when a requirement/device declares no
# window at all (everything is "allowed").
FAR_FUTURE = 365.0 * 24.0 * 3600.0


def now_epoch() -> float:
    return _dt.datetime.now(_dt.timezone.utc).timestamp()


def parse_time(value, default: float | None = None) -> float | None:
    """Parse an ISO-8601 string / epoch number into epoch seconds."""
    if value is None:
        return default
    if isinstance(value, bool):
        raise ValueError(f"invalid time value: {value!r}")
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, _dt.datetime):
        dt = value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_dt.timezone.utc)
        return dt.timestamp()
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return default
        # Pure numeric string -> epoch.
        if re.fullmatch(r"-?\d+(\.\d+)?", s):
            return float(s)
        text = s
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        # Python 3.11 fromisoformat handles most offsets and space separators.
        try:
            dt = _dt.datetime.fromisoformat(text)
        except ValueError:
            # Try a couple of common variants.
            for fmt in (
                "%Y-%m-%d %H:%M:%S%z",
                "%Y/%m/%d %H:%M:%S",
                "%Y-%m-%dT%H:%M:%S",
                "%Y-%m-%d",
            ):
                try:
                    dt = _dt.datetime.strptime(s, fmt)
                    break
                except ValueError:
                    dt = None
            if dt is None:
                raise ValueError(f"unparseable time: {value!r}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_dt.timezone.utc)
        return dt.timestamp()
    raise ValueError(f"invalid time value: {value!r}")


def isoformat(epoch: float | None) -> str | None:
    if epoch is None:
        return None
    dt = _dt.datetime.fromtimestamp(float(epoch), _dt.timezone.utc)
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond:06d}".rstrip("0") + "Z"
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_window_pair(pair, *, field_name: str = "window") -> Interval:
    """Parse a window as [start, end], {start,end}, or a dict with aliases."""
    if isinstance(pair, dict):
        start = None
        end = None
        for k in ("start", "start_time", "start_at", "begin", "begin_time", "from", "t0", "startEpoch"):
            if k in pair and pair[k] is not None:
                start = parse_time(pair[k])
                break
        for k in ("end", "end_time", "end_at", "finish", "finish_time", "to", "t1", "endEpoch"):
            if k in pair and pair[k] is not None:
                end = parse_time(pair[k])
                break
        if start is None or end is None:
            raise ValueError(f"{field_name} dict needs start and end: {pair!r}")
    elif isinstance(pair, (list, tuple)) and len(pair) >= 2:
        start = parse_time(pair[0])
        end = parse_time(pair[1])
    else:
        raise ValueError(f"{field_name} must be [start, end] or an object: {pair!r}")
    if start is None or end is None:
        raise ValueError(f"{field_name} has empty bounds")
    if end <= start:
        raise ValueError(f"{field_name} end must be after start: {isoformat(start)} -> {isoformat(end)}")
    return (float(start), float(end))


def parse_windows(raw, *, field_name: str = "windows") -> List[Interval]:
    """Parse a list of windows.  Accepts None / single pair / list of pairs."""
    if raw is None:
        return []
    if isinstance(raw, dict):
        # Could be a single window object.
        if any(k in raw for k in ("start", "start_time", "begin")):
            return [parse_window_pair(raw, field_name=field_name)]
        raise ValueError(f"{field_name} object must be a window or list of windows")
    if isinstance(raw, (list, tuple)):
        if not raw:
            return []
        # A single pair looks like [start_str, end_str].
        if len(raw) == 2 and not isinstance(raw[0], (list, tuple, dict)):
            try:
                return [parse_window_pair(raw, field_name=field_name)]
            except ValueError:
                pass
        out: List[Interval] = []
        for item in raw:
            out.append(parse_window_pair(item, field_name=field_name))
        return merge_intervals(out)
    raise ValueError(f"{field_name} must be a list of [start,end] pairs")


def merge_intervals(ivs: Iterable[Interval]) -> List[Interval]:
    cleaned = [(float(a), float(b)) for a, b in ivs if b > a]
    cleaned.sort(key=lambda x: (x[0], x[1]))
    merged: List[Interval] = []
    for a, b in cleaned:
        if not merged or a > merged[-1][1] + 1e-9:
            merged.append([a, b])  # type: ignore[list-item]
        elif b > merged[-1][1]:
            merged[-1][1] = b  # type: ignore[index]
    return [(a, b) for a, b in merged]


def intersect_intervals(a: Sequence[Interval], b: Sequence[Interval]) -> List[Interval]:
    i = j = 0
    out: List[Interval] = []
    while i < len(a) and j < len(b):
        lo = max(a[i][0], b[j][0])
        hi = min(a[i][1], b[j][1])
        if hi - lo > 1e-9:
            out.append((lo, hi))
        if a[i][1] < b[j][1]:
            i += 1
        else:
            j += 1
    return merge_intervals(out)


def intersect_many(lists: Sequence[Sequence[Interval]]) -> List[Interval]:
    if not lists:
        return []
    cur = list(lists[0])
    for nxt in lists[1:]:
        cur = intersect_intervals(cur, nxt)
        if not cur:
            break
    return cur


def subtract_intervals(base: Sequence[Interval], cuts: Sequence[Interval]) -> List[Interval]:
    """Return base minus every cut interval (cuts may overlap each other)."""
    cuts = merge_intervals(cuts)
    out: List[Interval] = []
    for a, b in base:
        pieces: List[Interval] = [(a, b)]
        for ca, cb in cuts:
            new_pieces: List[Interval] = []
            for pa, pb in pieces:
                if cb <= pa or ca >= pb:
                    new_pieces.append((pa, pb))
                    continue
                if ca > pa:
                    new_pieces.append((pa, min(ca, pb)))
                if cb < pb:
                    new_pieces.append((max(cb, pa), pb))
            pieces = [(x, y) for x, y in new_pieces if y - x > 1e-9]
            if not pieces:
                break
        out.extend(pieces)
    return merge_intervals(out)


def contains_interval(union: Sequence[Interval], lo: float, hi: float) -> bool:
    """True if [lo, hi] is fully covered by the union."""
    if hi <= lo + 1e-9:
        return False
    for a, b in union:
        if a <= lo + 1e-9 and b >= hi - 1e-9:
            return True
    return False


def total_length(ivs: Sequence[Interval]) -> float:
    return sum(b - a for a, b in ivs)


def clamp_windows_to_now(ivs: Sequence[Interval], now: float) -> List[Interval]:
    return merge_intervals([(max(a, now), b) for a, b in ivs if b > max(a, now) + 1e-9])
