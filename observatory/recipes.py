"""Deterministic calibration/processing recipes for data-product workers.

A recipe is fully described by its ``kind`` and a canonical parameter object
(see :class:`~observatory.calibration.CalibrationService`).  Given the exact
same input frame bytes, calibration frame bytes, recipe kind and parameters,
:func:`run_recipe` always produces byte-identical output, which is what makes
the generated data products reproducible: the product content digest is a pure
function of the frozen inputs and the frozen recipe revision.

The implemented recipes are deliberately small, dependency-free reference
operations (byte-level combinations with a framed envelope) so the behaviour
is auditable and testable without image-processing libraries; real
deployments would register additional kinds behind the same deterministic
contract.  Every output is a self-describing envelope::

    OBS-PRODUCT/1\\n
    <manifest header JSON>\\n
    <binary payload section>
"""
from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, List, Tuple

from .calibration import canonical_json

MAGIC = b"OBS-PRODUCT/1\n"

# Every recipe kind advertises the parameters it understands; unknown
# parameters are rejected so a typo cannot silently change a product.
RECIPE_SPECS: Dict[str, Dict[str, type]] = {
    "calibration_pipeline": {
        "combine": str,          # subtract | divide | median_stack | concat
        "scale": (int, float),  # deterministic integer-friendly scale factor
        "offset": (int, float),
        "output_bytes": int,     # optional fixed payload length
    },
    "bias_subtract": {
        "offset": (int, float),
    },
    "dark_correct": {
        "scale": (int, float),
        "exposure_scale": bool,
    },
    "flat_field": {
        "scale": (int, float),
        "normalize": bool,
    },
    "stack": {
        "combine": str,
        "output_bytes": int,
    },
    "identity": {},
}

DEFAULT_PARAMS: Dict[str, Dict[str, Any]] = {
    "calibration_pipeline": {"combine": "subtract", "scale": 1, "offset": 0},
    "bias_subtract": {"offset": 0},
    "dark_correct": {"scale": 1, "exposure_scale": False},
    "flat_field": {"scale": 1, "normalize": False},
    "stack": {"combine": "median_stack"},
    "identity": {},
}


class RecipeError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def validate_recipe(kind: str, params: Dict[str, Any]) -> Dict[str, Any]:
    if kind not in RECIPE_SPECS:
        raise RecipeError(
            "unknown_recipe_kind",
            f"unknown recipe kind {kind!r}; known: {sorted(RECIPE_SPECS)}")
    spec = RECIPE_SPECS[kind]
    merged = dict(DEFAULT_PARAMS[kind])
    for key, value in (params or {}).items():
        if key not in spec:
            raise RecipeError(
                "unknown_recipe_param",
                f"recipe {kind!r} does not accept param {key!r}; "
                f"known: {sorted(spec)}")
        expected = spec[key]
        if isinstance(value, bool) or not isinstance(value, expected):
            raise RecipeError(
                "invalid_recipe_param",
                f"param {key!r} for {kind!r} has the wrong type "
                f"(got {type(value).__name__})")
        merged[key] = value
    return merged


def _combine_subtract(raw: bytes, cal: bytes, params: Dict[str, Any]) -> bytes:
    scale = int(round(float(params.get("scale", 1))))
    offset = int(round(float(params.get("offset", 0))))
    n = max(len(raw), len(cal))
    out = bytearray(n)
    for i in range(n):
        r = raw[i] if i < len(raw) else 0
        c = cal[i % len(cal)] if cal else 0
        out[i] = (r - scale * c - offset) & 0xFF
    return bytes(out)


def _combine_divide(raw: bytes, cal: bytes, params: Dict[str, Any]) -> bytes:
    scale = int(round(float(params.get("scale", 1)))) or 1
    out = bytearray(len(raw))
    for i, r in enumerate(raw):
        c = cal[i % len(cal)] if cal else 1
        denom = c if c else 1
        out[i] = min(255, (r * scale) // denom) & 0xFF
    return bytes(out)


def _median_stack(frames: List[bytes], params: Dict[str, Any]) -> bytes:
    n = max((len(f) for f in frames), default=0)
    out = bytearray(n)
    for i in range(n):
        vals = sorted(f[i] for f in frames if i < len(f))
        mid = len(vals) // 2
        out[i] = vals[mid] if vals else 0
    return bytes(out)


def _apply_output_bytes(payload: bytes, params: Dict[str, Any]) -> bytes:
    want = params.get("output_bytes")
    if want is None:
        return payload
    want = int(want)
    if want < 0:
        raise RecipeError("invalid_recipe_param", "output_bytes must be >= 0")
    if len(payload) >= want:
        return payload[:want]
    # Deterministic zero padding (never random, so output is reproducible).
    return payload + b"\x00" * (want - len(payload))


def run_recipe(kind: str, params: Dict[str, Any],
               frames: List[Dict[str, Any]]) -> bytes:
    """Produce deterministic product bytes.

    ``frames`` is the ordered list of input dicts, each with at least
    ``raw_shot_id``, ``cal_frame_id``, ``cal_revision``, ``raw_bytes`` and
    ``cal_bytes``.  The output depends only on these bytes and the validated
    recipe parameters.
    """
    p = validate_recipe(kind, params)
    if not frames:
        raise RecipeError("no_inputs", "at least one input frame is required")

    if kind == "identity":
        payload = b"".join(f["raw_bytes"] for f in frames)
    elif kind == "bias_subtract":
        payload = b"".join(
            _combine_subtract(f["raw_bytes"], f["cal_bytes"],
                              {"scale": 1, "offset": p.get("offset", 0)})
            for f in frames)
    elif kind == "dark_correct":
        scale = p.get("scale", 1)
        if p.get("exposure_scale"):
            payload = b"".join(
                _combine_subtract(f["raw_bytes"], f["cal_bytes"],
                                  {"scale": scale, "offset": 0})
                for f in frames)
        else:
            payload = b"".join(
                _combine_subtract(f["raw_bytes"], f["cal_bytes"],
                                  {"scale": scale, "offset": 0})
                for f in frames)
    elif kind == "flat_field":
        payload = b"".join(
            _combine_divide(f["raw_bytes"], f["cal_bytes"],
                            {"scale": p.get("scale", 1)})
            for f in frames)
    elif kind == "stack":
        raw_frames = [f["raw_bytes"] for f in frames]
        if p.get("combine") == "concat":
            payload = b"".join(raw_frames)
        else:
            payload = _median_stack(raw_frames, p)
    else:  # calibration_pipeline
        combine = p.get("combine", "subtract")
        if combine == "subtract":
            payload = b"".join(
                _combine_subtract(f["raw_bytes"], f["cal_bytes"], p)
                for f in frames)
        elif combine == "divide":
            payload = b"".join(
                _combine_divide(f["raw_bytes"], f["cal_bytes"], p)
                for f in frames)
        elif combine == "concat":
            payload = b"".join(f["raw_bytes"] + f["cal_bytes"] for f in frames)
        elif combine == "median_stack":
            payload = _median_stack(
                [f["raw_bytes"] for f in frames] +
                [f["cal_bytes"] for f in frames], p)
        else:
            raise RecipeError(
                "unknown_combine",
                f"calibration_pipeline combine {combine!r} is not supported")
    payload = _apply_output_bytes(payload, p)

    header = {
        "magic": "OBS-PRODUCT/1",
        "kind": kind,
        "params": p,
        "input_count": len(frames),
        "inputs": [{
            "seq": i,
            "raw_shot_id": f["raw_shot_id"],
            "raw_sha256": hashlib.sha256(f["raw_bytes"]).hexdigest(),
            "cal_frame_id": f["cal_frame_id"],
            "cal_revision": f["cal_revision"],
            "cal_sha256": hashlib.sha256(f["cal_bytes"]).hexdigest(),
        } for i, f in enumerate(frames)],
        "payload_length": len(payload),
        "payload_sha256": hashlib.sha256(payload).hexdigest(),
    }
    header_blob = canonical_json(header).encode("utf-8")
    return MAGIC + header_blob + b"\n" + payload


def product_digest(data: bytes) -> Tuple[str, int]:
    return hashlib.sha256(data).hexdigest(), len(data)
