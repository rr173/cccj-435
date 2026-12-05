"""Reproducible calibrated data-product service (v1.3).

Researchers combine already-completed, retrievable raw shutters with
registered calibration frames and a versioned processing recipe to produce
downloadable data products.  Every product is content-addressed and carries a
complete provenance record; re-submitting the same request returns the same
product version across restarts and repeated calls.

Design summary
--------------
* **Calibration frames** are registered by an administrator against an
  *already completed* shutter whose raw frame is verifiably retrievable from
  the archive service.  Each registration carries the calibration type,
  filter, device and the inclusive actual-start interval the frame applies to.
  Registrations and revocations are idempotent, revisioned and keep history.
* **Recipes** are named, revisioned processing instructions with a canonical
  parameter fingerprint.  A new parameter set becomes a new revision; old
  revisions stay frozen and usable forever.
* **Product requests** carry a stable researcher-supplied request id, the raw
  shutter list, the recipe id/revision and, for every raw shutter, an explicit
  ``(calibration frame id, revision)`` choice.  When the center accepts a
  request it freezes those exact calibration/recipe revisions: a later
  revocation only blocks new requests and never rewrites an accepted request's
  provenance.  Re-submitting an identical request is idempotent; changing any
  input/calibration/recipe under the same request id is rejected.
* **Processing** is performed by an independently restartable local worker
  (:mod:`observatory.product_worker` / :mod:`observatory.product_cli`).
  Failed processing can be retried and never leaves a half-downloadable
  product: bytes are staged to a temp file, hash-verified and atomically
  committed, and only then does the request become ``succeeded``.
* **Products** store a content digest, size, the input shutters, the actually
  used calibration frames and recipe parameters in an immutable provenance
  manifest.  All historical versions remain queryable; new recipe/calibration
  revisions create new products whose difference from an older product can be
  explained.

The module only uses the Python standard library and the existing
:class:`~observatory.storage.Store` / :class:`~observatory.archive.ArchiveService`,
and shares their process lock and SQLite database.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import time
from typing import Any, Dict, List, Optional

from . import timeutil as tu
from .archive import ArchiveService, _object_path, _hash_file, CHUNK_SIZE
from .model import first_key
from .storage import Store, new_id

CALIBRATION_TYPES = {"bias", "dark", "flat", "arc", "science", "calibration"}
SHA_RE = re.compile(r"^[0-9a-f]{64}$")


class CalibrationError(Exception):
    """Domain error carrying an HTTP status, machine code and details."""

    def __init__(self, status: int, code: str, message: str,
                 details: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


CAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS cal_frames (
    cal_frame_id TEXT PRIMARY KEY,
    current_revision INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS cal_frame_revisions (
    cal_frame_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    shot_id TEXT NOT NULL,
    cal_type TEXT NOT NULL,
    filter_id TEXT,
    device_id TEXT NOT NULL,
    valid_start REAL NOT NULL,
    valid_end REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','revoked')),
    fingerprint TEXT NOT NULL,
    body_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    revoked_at REAL,
    revoke_reason TEXT,
    PRIMARY KEY (cal_frame_id, revision)
);
CREATE INDEX IF NOT EXISTS idx_cal_rev_shot ON cal_frame_revisions(shot_id);
CREATE INDEX IF NOT EXISTS idx_cal_rev_status ON cal_frame_revisions(status);

CREATE TABLE IF NOT EXISTS recipes (
    recipe_id TEXT PRIMARY KEY,
    current_revision INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS recipe_revisions (
    recipe_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    kind TEXT NOT NULL,
    params_json TEXT NOT NULL DEFAULT '{}',
    fingerprint TEXT NOT NULL,
    body_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','revoked')),
    created_at REAL NOT NULL,
    revoked_at REAL,
    revoke_reason TEXT,
    PRIMARY KEY (recipe_id, revision)
);

CREATE TABLE IF NOT EXISTS product_requests (
    request_id TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued','processing','succeeded','failed','cancelled')),
    fingerprint TEXT NOT NULL,
    recipe_id TEXT NOT NULL,
    recipe_revision INTEGER NOT NULL,
    input_count INTEGER NOT NULL,
    frozen_json TEXT NOT NULL DEFAULT '{}',
    accepted_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    last_worker_id TEXT,
    lease_owner TEXT,
    lease_expires REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_prod_req_status ON product_requests(status);

CREATE TABLE IF NOT EXISTS product_inputs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    raw_shot_id TEXT NOT NULL,
    cal_frame_id TEXT NOT NULL,
    cal_revision INTEGER NOT NULL,
    UNIQUE(request_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_prod_inputs_req ON product_inputs(request_id);

CREATE TABLE IF NOT EXISTS product_attempts (
    attempt_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    attempt_no INTEGER NOT NULL,
    worker_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('running','succeeded','failed')),
    error_code TEXT,
    error_message TEXT,
    started_at REAL NOT NULL,
    finished_at REAL,
    UNIQUE(request_id, attempt_no)
);
CREATE INDEX IF NOT EXISTS idx_prod_attempts_req ON product_attempts(request_id);

CREATE TABLE IF NOT EXISTS product_versions (
    product_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    product_seq INTEGER NOT NULL,
    version_no INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    storage_path TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'complete' CHECK (status IN ('staging','complete')),
    manifest_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    UNIQUE(request_id, product_seq)
);
CREATE INDEX IF NOT EXISTS idx_prod_versions_req ON product_versions(request_id);
CREATE INDEX IF NOT EXISTS idx_prod_versions_sha ON product_versions(sha256);
"""


def _now() -> float:
    return time.time()


def canonical_json(obj: Any) -> str:
    """Deterministic JSON text used for fingerprints."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def fingerprint_of(obj: Any) -> str:
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()


def _positive_revision(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("revision must be a positive integer, not a boolean")
    if isinstance(value, int):
        rev = value
    elif isinstance(value, float):
        if not value.is_integer():
            raise ValueError("revision must be a positive integer")
        rev = int(value)
    elif isinstance(value, str) and value.strip().isdigit():
        rev = int(value.strip())
    else:
        raise ValueError("revision must be a positive integer")
    if rev < 1:
        raise ValueError("revision must be a positive integer (>= 1)")
    return rev


class CalibrationService:
    """Center-side calibration frame, recipe and data-product orchestration."""

    def __init__(self, store: Store, archives: "ArchiveService",
                 product_root: Optional[str] = None):
        self.store = store
        self.archives = archives
        if product_root:
            self.product_root = os.path.abspath(product_root)
        else:
            self.product_root = os.path.join(
                os.path.abspath(archives.base_dir), "products")
        os.makedirs(self.product_root, exist_ok=True)
        os.makedirs(self._tmp_dir(), exist_ok=True)
        self._lease_seconds = max(
            30.0, float(os.environ.get("OBS_PRODUCT_LEASE_SEC", "300")))
        with store.lock:
            store.conn.executescript(CAL_SCHEMA)
        self.recover()

    # ------------------------------------------------------------------
    # paths / small helpers
    # ------------------------------------------------------------------
    def _tmp_dir(self) -> str:
        return os.path.join(self.product_root, "tmp")

    def _object_path(self, sha: str) -> str:
        return os.path.join(self.product_root, sha)

    def _frame_row(self, cal_frame_id: str, revision: int) -> Optional[dict]:
        return self.store.query_one(
            "SELECT * FROM cal_frame_revisions WHERE cal_frame_id=? AND revision=?",
            (cal_frame_id, revision))

    def _recipe_row(self, recipe_id: str, revision: int) -> Optional[dict]:
        return self.store.query_one(
            "SELECT * FROM recipe_revisions WHERE recipe_id=? AND revision=?",
            (recipe_id, revision))

    # ------------------------------------------------------------------
    # startup recovery
    # ------------------------------------------------------------------
    def recover(self) -> dict:
        """Reconcile half-finished processing after a crash/restart.

        * product version rows left in ``staging`` whose temp file is gone or
          unverified are dropped (the request goes back to a retryable state);
        * a staging row whose final content-addressed file already exists and
          verifies is promoted to ``complete`` and the request is finalised;
        * requests stuck in ``processing`` with an expired (or dead) lease are
          returned to ``queued``/``failed`` so a worker can pick them up;
        * orphan temp files are removed.  Content-addressed complete products
          are never duplicated on disk.
        """
        fixed = {"promoted": 0, "reset_staging": 0, "requeued": 0,
                 "temps_removed": 0}
        with self.store.lock:
            for pv in self.store.query(
                    "SELECT * FROM product_versions WHERE status='staging'"):
                final = self._object_path(pv["sha256"])
                if os.path.isfile(final) and _hash_file(
                        final, int(pv["size_bytes"])) == pv["sha256"]:
                    self._promote_version_locked(pv)
                    fixed["promoted"] += 1
                else:
                    self.store.execute(
                        "DELETE FROM product_versions WHERE product_id=?",
                        (pv["product_id"],))
                    req = self.store.query_one(
                        "SELECT * FROM product_requests WHERE request_id=?",
                        (pv["request_id"],))
                    if req and req["status"] == "processing":
                        self.store.execute(
                            "UPDATE product_requests SET status='queued',"
                            "lease_owner=NULL,lease_expires=NULL,updated_at=? "
                            "WHERE request_id=?",
                            (_now(), pv["request_id"]))
                    fixed["reset_staging"] += 1

            # Expired leases from workers that died mid-processing.
            now = _now()
            for req in self.store.query(
                    "SELECT * FROM product_requests WHERE status='processing'"):
                exp = req["lease_expires"]
                if exp is None or float(exp) <= now:
                    self.store.execute(
                        "UPDATE product_requests SET status='queued',"
                        "lease_owner=NULL,lease_expires=NULL,updated_at=? "
                        "WHERE request_id=?", (now, req["request_id"]))
                    self.store.execute(
                        "UPDATE product_attempts SET state='failed',"
                        "error_code='worker_lost',error_message=?,"
                        "finished_at=? WHERE request_id=? AND state='running'",
                        ("worker lease expired before completion", now,
                         req["request_id"]))
                    fixed["requeued"] += 1

            # Orphan temp files.
            staging = {pv["product_id"] for pv in self.store.query(
                "SELECT product_id FROM product_versions WHERE status='staging'")}
            tmpdir = self._tmp_dir()
            if os.path.isdir(tmpdir):
                for name in os.listdir(tmpdir):
                    if name.endswith(".part") and name[:-5] not in staging:
                        try:
                            os.unlink(os.path.join(tmpdir, name))
                            fixed["temps_removed"] += 1
                        except OSError:
                            pass
        if any(fixed.values()):
            self.store.log_event("product_recovery", None, fixed)
        return fixed

    def _promote_version_locked(self, pv: dict) -> None:
        self.store.execute(
            "UPDATE product_versions SET status='complete', storage_path=? "
            "WHERE product_id=?", (self._object_path(pv["sha256"]),
                                   pv["product_id"]))
        self.store.execute(
            "UPDATE product_requests SET status='succeeded',lease_owner=NULL,"
            "lease_expires=NULL,last_error=NULL,updated_at=? WHERE request_id=?",
            (_now(), pv["request_id"]))
        self.store.execute(
            "UPDATE product_attempts SET state='succeeded',finished_at=? "
            "WHERE request_id=? AND state='running'",
            (_now(), pv["request_id"]))

    # ------------------------------------------------------------------
    # calibration frames
    # ------------------------------------------------------------------
    def register_calibration_frame(self, body: dict,
                                   now: Optional[float] = None) -> Dict[str, Any]:
        """Register (or idempotently re-register) a calibration frame revision.

        The referenced shutter must be ``completed`` and its archived raw frame
        must currently pass verification retrieval (two intact copies are not
        required at use time, but at least one verifiable copy must exist).
        """
        now = now or tu.now_epoch()
        cal_frame_id = str(first_key(
            body, ["cal_frame_id", "calibration_frame_id", "frame_id", "id",
                   "cal_id", "calibration_id", "校准帧编号", "校准帧"]) or "").strip()
        if not cal_frame_id:
            raise CalibrationError(400, "cal_frame_id_required",
                                   "cal_frame_id is required")
        shot_id = str(first_key(
            body, ["shot_id", "shot", "shutter_id", "shutter", "快门"]) or "").strip()
        if not shot_id:
            raise CalibrationError(400, "shot_id_required",
                                   "calibration frame requires a shutter shot_id")
        cal_type = str(first_key(
            body, ["cal_type", "type", "calibration_type", "kind", "类型"]) or "").strip().lower()
        if cal_type not in CALIBRATION_TYPES:
            raise CalibrationError(
                400, "invalid_cal_type",
                f"cal_type must be one of {sorted(CALIBRATION_TYPES)}")
        device_id = str(first_key(
            body, ["device_id", "device", "设备"]) or "").strip()
        if not device_id:
            raise CalibrationError(400, "device_id_required",
                                   "calibration frame requires a device_id")
        flt = first_key(body, ["filter", "filter_id", "band", "滤镜"])
        filter_id = None if flt is None else str(flt)
        try:
            valid_start = tu.parse_time(first_key(
                body, ["valid_start", "start", "applicable_start",
                       "valid_from", "begin", "适用开始"]))
            valid_end = tu.parse_time(first_key(
                body, ["valid_end", "end", "applicable_end",
                       "valid_to", "finish", "适用结束"]))
        except (ValueError, TypeError) as exc:
            raise CalibrationError(400, "invalid_validity_window", str(exc))
        if valid_start is None or valid_end is None:
            raise CalibrationError(
                400, "validity_window_required",
                "valid_start and valid_end (the applicable actual-start window) "
                "are required")
        if valid_end <= valid_start:
            raise CalibrationError(
                400, "invalid_validity_window",
                "valid_end must be after valid_start")

        rev_raw = first_key(body, ["revision", "rev", "revision_no", "修订号"])
        explicit_rev = _positive_revision(rev_raw) if rev_raw is not None else None

        # The shutter must be completed and verifiably retrievable.
        shot = self.store.get_shot(shot_id)
        if shot is None:
            raise CalibrationError(404, "shot_not_found",
                                   f"unknown shutter {shot_id}")
        if shot["status"] != "completed":
            raise CalibrationError(
                409, "shot_not_completed",
                f"shutter {shot_id} is {shot['status']}; a calibration frame "
                "must reference a completed shutter")
        arch = self.archives._archive_by_shot(shot_id)
        if arch is None or arch["status"] != "active":
            raise CalibrationError(
                409, "shot_not_archived",
                f"shutter {shot_id} has no active archived raw frame; archive "
                "and verify it before registering a calibration frame")
        verified = self._verified_archive_sources(arch)
        if not verified:
            raise CalibrationError(
                410, "calibration_frame_unverifiable",
                f"shutter {shot_id} archived frame currently fails verification "
                "on every copy; cannot register/use it as a calibration frame",
                details={"shot_id": shot_id, "archive_id": arch["archive_id"]})

        core = {
            "shot_id": shot_id, "cal_type": cal_type,
            "filter_id": filter_id, "device_id": device_id,
            "valid_start": valid_start, "valid_end": valid_end,
        }
        fp = fingerprint_of(core)

        with self.store.transaction(immediate=True):
            frame = self.store.query_one(
                "SELECT * FROM cal_frames WHERE cal_frame_id=?", (cal_frame_id,))
            latest_rev = int(frame["current_revision"]) if frame else 0
            # Idempotent re-submission: an identical fingerprint on ANY
            # existing revision returns that revision (no new revision is made).
            identical = self.store.query_one(
                "SELECT * FROM cal_frame_revisions WHERE cal_frame_id=? "
                "AND fingerprint=? ORDER BY revision LIMIT 1",
                (cal_frame_id, fp))
            if identical is not None:
                return {
                    "created": False, "idempotent": True,
                    "calibration_frame": self.cal_frame_view(
                        cal_frame_id, identical["revision"])}

            # Idempotent re-submission of an existing identical revision.
            if explicit_rev is not None:
                existing = self._frame_row(cal_frame_id, explicit_rev)
                if existing is not None:
                    raise CalibrationError(
                        409, "revision_content_conflict",
                        f"calibration frame {cal_frame_id} revision "
                        f"{explicit_rev} already exists with different content",
                        details={"cal_frame_id": cal_frame_id,
                                 "revision": explicit_rev,
                                 "existing_fingerprint": existing["fingerprint"],
                                 "submitted_fingerprint": fp})
                if explicit_rev != latest_rev + 1:
                    raise CalibrationError(
                        409, "non_monotonic_revision",
                        f"next revision for {cal_frame_id} must be "
                        f"{latest_rev + 1}, got {explicit_rev}")
                revision = explicit_rev
            else:
                revision = latest_rev + 1
            ts = _now()
            if frame is None:
                self.store.execute(
                    "INSERT INTO cal_frames(cal_frame_id,current_revision,"
                    "created_at,updated_at) VALUES(?,?,?,?)",
                    (cal_frame_id, revision, ts, ts))
            else:
                self.store.execute(
                    "UPDATE cal_frames SET current_revision=?,updated_at=? "
                    "WHERE cal_frame_id=?", (revision, ts, cal_frame_id))
            self.store.execute(
                "INSERT INTO cal_frame_revisions(cal_frame_id,revision,shot_id,"
                "cal_type,filter_id,device_id,valid_start,valid_end,status,"
                "fingerprint,body_json,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,'active',?,?,?)",
                (cal_frame_id, revision, shot_id, cal_type, filter_id,
                 device_id, valid_start, valid_end, fp,
                 json.dumps(body, ensure_ascii=False, default=str), ts))
        self.store.log_event("cal_frame_registered", cal_frame_id,
                             {"revision": revision, "shot_id": shot_id,
                              "cal_type": cal_type})
        return {"created": True, "idempotent": False,
                "calibration_frame": self.cal_frame_view(cal_frame_id, revision)}

    def revoke_calibration_frame(self, cal_frame_id: str, body: Optional[dict] = None,
                                 now: Optional[float] = None) -> Dict[str, Any]:
        """Idempotently revoke a calibration frame revision (or the whole frame).

        Revocation only blocks *new* requests; requests already accepted keep
        their frozen revision and remain fully processable.
        """
        now = now or tu.now_epoch()
        body = body or {}
        frame = self.store.query_one(
            "SELECT * FROM cal_frames WHERE cal_frame_id=?", (cal_frame_id,))
        if frame is None:
            raise CalibrationError(404, "cal_frame_not_found",
                                   f"unknown calibration frame {cal_frame_id}")
        rev_raw = first_key(body, ["revision", "rev", "revision_no", "修订号"])
        reason = first_key(body, ["reason", "note", "revoke_reason"])
        if rev_raw is not None:
            try:
                revision = _positive_revision(rev_raw)
            except ValueError as exc:
                raise CalibrationError(400, "invalid_revision", str(exc))
            row = self._frame_row(cal_frame_id, revision)
            if row is None:
                raise CalibrationError(
                    404, "revision_not_found",
                    f"calibration frame {cal_frame_id} has no revision {revision}")
            targets = [row]
        else:
            targets = self.store.query(
                "SELECT * FROM cal_frame_revisions WHERE cal_frame_id=? AND status='active'",
                (cal_frame_id,))
        if not targets:
            # Idempotent: already revoked.
            return {"created": False, "idempotent": True,
                    "calibration_frame": self.cal_frame_view(cal_frame_id)}
        ts = _now()
        with self.store.transaction(immediate=True):
            for row in targets:
                self.store.execute(
                    "UPDATE cal_frame_revisions SET status='revoked',"
                    "revoked_at=?,revoke_reason=? WHERE cal_frame_id=? AND revision=?",
                    (ts, reason, cal_frame_id, row["revision"]))
            self.store.execute(
                "UPDATE cal_frames SET updated_at=? WHERE cal_frame_id=?",
                (ts, cal_frame_id))
        self.store.log_event("cal_frame_revoked", cal_frame_id,
                             {"revisions": [r["revision"] for r in targets],
                              "reason": reason})
        return {"created": True, "idempotent": False,
                "calibration_frame": self.cal_frame_view(cal_frame_id)}

    def cal_frame_view(self, cal_frame_id: str,
                       revision: Optional[int] = None) -> Dict[str, Any]:
        frame = self.store.query_one(
            "SELECT * FROM cal_frames WHERE cal_frame_id=?", (cal_frame_id,))
        if frame is None:
            raise CalibrationError(404, "cal_frame_not_found",
                                   f"unknown calibration frame {cal_frame_id}")
        if revision is None:
            revision = int(frame["current_revision"])
        rows = self.store.query(
            "SELECT * FROM cal_frame_revisions WHERE cal_frame_id=? "
            "ORDER BY revision", (cal_frame_id,))
        revisions = [self._revision_view(r) for r in rows]
        current = next((r for r in revisions if r["revision"] == revision), None)
        out = {
            "cal_frame_id": cal_frame_id,
            "id": cal_frame_id,
            "current_revision": int(frame["current_revision"]),
            "revision": revision,
            "active": any(r["status"] == "active" for r in revisions),
            "created_at": tu.isoformat(frame["created_at"]),
            "updated_at": tu.isoformat(frame["updated_at"]),
            "revisions": revisions,
            "revision_history": revisions,
        }
        if current:
            out.update(current)
        return out

    def _revision_view(self, row: dict) -> Dict[str, Any]:
        return {
            "cal_frame_id": row["cal_frame_id"],
            "revision": int(row["revision"]),
            "shot_id": row["shot_id"],
            "archive_id": (self.archives._archive_by_shot(row["shot_id"]) or {}).get(
                "archive_id"),
            "cal_type": row["cal_type"],
            "type": row["cal_type"],
            "filter": row["filter_id"],
            "filter_id": row["filter_id"],
            "device_id": row["device_id"],
            "valid_start": tu.isoformat(row["valid_start"]),
            "valid_end": tu.isoformat(row["valid_end"]),
            "valid_start_epoch": row["valid_start"],
            "valid_end_epoch": row["valid_end"],
            "status": row["status"],
            "active": row["status"] == "active",
            "fingerprint": row["fingerprint"],
            "revoked_at": tu.isoformat(row["revoked_at"]),
            "revoke_reason": row["revoke_reason"],
            "created_at": tu.isoformat(row["created_at"]),
        }

    def list_cal_frames(self) -> List[dict]:
        return [self.cal_frame_view(r["cal_frame_id"])
                for r in self.store.query(
                    "SELECT cal_frame_id FROM cal_frames ORDER BY created_at, cal_frame_id")]

    # ------------------------------------------------------------------
    # recipes
    # ------------------------------------------------------------------
    def register_recipe(self, body: dict,
                        now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        recipe_id = str(first_key(
            body, ["recipe_id", "id", "recipe", "name", "配方标识", "配方"]) or "").strip()
        if not recipe_id:
            raise CalibrationError(400, "recipe_id_required",
                                   "recipe_id is required")
        kind = str(first_key(
            body, ["kind", "recipe_kind", "type", "processor", "配方类型"])
            or "calibration_pipeline").strip()
        params = first_key(body, ["params", "parameters", "settings",
                                  "options", "参数"], default={})
        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise CalibrationError(400, "invalid_params",
                                   "recipe params must be a JSON object")
        # Validate against the deterministic recipe contract so a typo cannot
        # silently register a product that no worker can reproduce.
        from .recipes import RECIPE_SPECS, validate_recipe, RecipeError
        if kind not in RECIPE_SPECS:
            raise CalibrationError(
                400, "unknown_recipe_kind",
                f"unknown recipe kind {kind!r}; known: {sorted(RECIPE_SPECS)}")
        try:
            validate_recipe(kind, params)
        except RecipeError as exc:
            raise CalibrationError(400, exc.code, exc.message)
        try:
            canonical_params = json.loads(canonical_json(params))
        except (TypeError, ValueError) as exc:
            raise CalibrationError(400, "invalid_params", str(exc))
        fp = fingerprint_of({"kind": kind, "params": canonical_params})
        rev_raw = first_key(body, ["revision", "rev", "revision_no", "修订号"])
        explicit_rev = _positive_revision(rev_raw) if rev_raw is not None else None

        with self.store.transaction(immediate=True):
            recipe = self.store.query_one(
                "SELECT * FROM recipes WHERE recipe_id=?", (recipe_id,))
            latest_rev = int(recipe["current_revision"]) if recipe else 0

            # An identical (kind, params) fingerprint always maps to the same
            # revision: re-registering is idempotent and returns that revision.
            identical = self.store.query_one(
                "SELECT * FROM recipe_revisions WHERE recipe_id=? AND fingerprint=?",
                (recipe_id, fp))
            if identical is not None:
                return {"created": False, "idempotent": True,
                        "recipe": self.recipe_view(recipe_id, identical["revision"])}

            if explicit_rev is not None:
                if self._recipe_row(recipe_id, explicit_rev) is not None:
                    raise CalibrationError(
                        409, "revision_content_conflict",
                        f"recipe {recipe_id} revision {explicit_rev} already "
                        "exists with different content")
                if explicit_rev != latest_rev + 1:
                    raise CalibrationError(
                        409, "non_monotonic_revision",
                        f"next recipe revision for {recipe_id} must be "
                        f"{latest_rev + 1}, got {explicit_rev}")
                revision = explicit_rev
            else:
                revision = latest_rev + 1
            ts = _now()
            if recipe is None:
                self.store.execute(
                    "INSERT INTO recipes(recipe_id,current_revision,created_at,"
                    "updated_at) VALUES(?,?,?,?)",
                    (recipe_id, revision, ts, ts))
            else:
                self.store.execute(
                    "UPDATE recipes SET current_revision=?,updated_at=? "
                    "WHERE recipe_id=?", (revision, ts, recipe_id))
            self.store.execute(
                "INSERT INTO recipe_revisions(recipe_id,revision,kind,"
                "params_json,fingerprint,body_json,status,created_at) "
                "VALUES(?,?,?,?,?,?,'active',?)",
                (recipe_id, revision, kind, canonical_json(canonical_params),
                 fp, json.dumps(body, ensure_ascii=False, default=str), ts))
        self.store.log_event("recipe_registered", recipe_id,
                             {"revision": revision, "kind": kind})
        return {"created": True, "idempotent": False,
                "recipe": self.recipe_view(recipe_id, revision)}

    def revoke_recipe(self, recipe_id: str, body: Optional[dict] = None,
                      now: Optional[float] = None) -> Dict[str, Any]:
        now = now or tu.now_epoch()
        body = body or {}
        recipe = self.store.query_one(
            "SELECT * FROM recipes WHERE recipe_id=?", (recipe_id,))
        if recipe is None:
            raise CalibrationError(404, "recipe_not_found",
                                   f"unknown recipe {recipe_id}")
        rev_raw = first_key(body, ["revision", "rev", "revision_no"])
        reason = first_key(body, ["reason", "note", "revoke_reason"])
        if rev_raw is not None:
            try:
                revision = _positive_revision(rev_raw)
            except ValueError as exc:
                raise CalibrationError(400, "invalid_revision", str(exc))
            row = self._recipe_row(recipe_id, revision)
            if row is None:
                raise CalibrationError(
                    404, "revision_not_found",
                    f"recipe {recipe_id} has no revision {revision}")
            targets = [row]
        else:
            targets = self.store.query(
                "SELECT * FROM recipe_revisions WHERE recipe_id=? AND status='active'",
                (recipe_id,))
        if not targets:
            return {"created": False, "idempotent": True,
                    "recipe": self.recipe_view(recipe_id)}
        ts = _now()
        with self.store.transaction(immediate=True):
            for row in targets:
                self.store.execute(
                    "UPDATE recipe_revisions SET status='revoked',revoked_at=?,"
                    "revoke_reason=? WHERE recipe_id=? AND revision=?",
                    (ts, reason, recipe_id, row["revision"]))
            self.store.execute(
                "UPDATE recipes SET updated_at=? WHERE recipe_id=?",
                (ts, recipe_id))
        self.store.log_event("recipe_revoked", recipe_id,
                             {"revisions": [r["revision"] for r in targets]})
        return {"created": True, "idempotent": False,
                "recipe": self.recipe_view(recipe_id)}

    def recipe_view(self, recipe_id: str,
                    revision: Optional[int] = None) -> Dict[str, Any]:
        recipe = self.store.query_one(
            "SELECT * FROM recipes WHERE recipe_id=?", (recipe_id,))
        if recipe is None:
            raise CalibrationError(404, "recipe_not_found",
                                   f"unknown recipe {recipe_id}")
        if revision is None:
            revision = int(recipe["current_revision"])
        rows = self.store.query(
            "SELECT * FROM recipe_revisions WHERE recipe_id=? ORDER BY revision",
            (recipe_id,))
        revisions = [self._recipe_revision_view(r) for r in rows]
        current = next((r for r in revisions if r["revision"] == revision), None)
        out = {
            "recipe_id": recipe_id,
            "id": recipe_id,
            "current_revision": int(recipe["current_revision"]),
            "revision": revision,
            "active": any(r["status"] == "active" for r in revisions),
            "created_at": tu.isoformat(recipe["created_at"]),
            "updated_at": tu.isoformat(recipe["updated_at"]),
            "revisions": revisions,
            "revision_history": revisions,
        }
        if current:
            out.update(current)
        return out

    def _recipe_revision_view(self, row: dict) -> Dict[str, Any]:
        return {
            "recipe_id": row["recipe_id"],
            "revision": int(row["revision"]),
            "kind": row["kind"],
            "params": json.loads(row["params_json"] or "{}"),
            "parameters": json.loads(row["params_json"] or "{}"),
            "fingerprint": row["fingerprint"],
            "status": row["status"],
            "active": row["status"] == "active",
            "revoked_at": tu.isoformat(row["revoked_at"]),
            "revoke_reason": row["revoke_reason"],
            "created_at": tu.isoformat(row["created_at"]),
        }

    def list_recipes(self) -> List[dict]:
        return [self.recipe_view(r["recipe_id"])
                for r in self.store.query(
                    "SELECT recipe_id FROM recipes ORDER BY created_at, recipe_id")]

    # ------------------------------------------------------------------
    # coverage / verification helpers
    # ------------------------------------------------------------------
    def _verified_archive_sources(self, arch: dict) -> List[dict]:
        """Return archive copies whose on-disk content currently verifies."""
        sites = {s["site_id"]: s for s in self.archives._sites()}
        out: List[dict] = []
        for c in self.archives._copies_of(arch["archive_id"]):
            if c["state"] != "verified":
                continue
            site = sites.get(c["site_id"])
            if not site or not os.path.isdir(site["root_dir"]):
                continue
            path = _object_path(site["root_dir"], arch["sha256"])
            if os.path.isfile(path) and _hash_file(
                    path, int(arch["size_bytes"])) == arch["sha256"]:
                out.append({"site_id": c["site_id"], "path": path,
                            "sha256": arch["sha256"],
                            "size_bytes": int(arch["size_bytes"])})
        return out

    def _check_coverage(self, cal_rev: dict, raw_shot: dict) -> None:
        """Validate a calibration revision covers a raw shutter (type/filter/
        device/actual-start window)."""
        actual_start = raw_shot.get("actual_start")
        if actual_start is None:
            raise CalibrationError(
                409, "raw_shot_not_exposed",
                f"raw shutter {raw_shot['shot_id']} has no actual start")
        actual_start = float(actual_start)
        if not (float(cal_rev["valid_start"]) - 1e-9 <= actual_start
                <= float(cal_rev["valid_end"]) + 1e-9):
            raise CalibrationError(
                409, "calibration_window_mismatch",
                f"calibration frame {cal_rev['cal_frame_id']}#"
                f"{cal_rev['revision']} window "
                f"[{tu.isoformat(cal_rev['valid_start'])}, "
                f"{tu.isoformat(cal_rev['valid_end'])}] does not cover raw "
                f"shutter actual start {tu.isoformat(actual_start)}",
                details={"actual_start_epoch": actual_start,
                         "valid_start_epoch": cal_rev["valid_start"],
                         "valid_end_epoch": cal_rev["valid_end"]})
        if cal_rev["device_id"] != raw_shot["device_id"]:
            raise CalibrationError(
                409, "calibration_device_mismatch",
                f"calibration device {cal_rev['device_id']} != raw shutter "
                f"device {raw_shot['device_id']}")
        raw_filter = raw_shot.get("actual_filter") or raw_shot.get("filter")
        if cal_rev["filter_id"] is not None and cal_rev["filter_id"] != raw_filter:
            raise CalibrationError(
                409, "calibration_filter_mismatch",
                f"calibration filter {cal_rev['filter_id']} != raw shutter "
                f"filter {raw_filter}")
        # Calibration type is recorded for provenance; it does not need to
        # equal the raw shutter's own grid/filter role.

    # ------------------------------------------------------------------
    # product requests
    # ------------------------------------------------------------------
    def submit_request(self, body: dict,
                       now: Optional[float] = None) -> Dict[str, Any]:
        """Accept (or idempotently re-submit) a data-product request.

        On acceptance the exact calibration-frame and recipe revisions are
        frozen into the request; later revocations do not affect it.
        """
        now = now or tu.now_epoch()
        request_id = str(first_key(
            body, ["request_id", "id", "request", "stable_id",
                   "请求编号"]) or "").strip()
        if not request_id:
            raise CalibrationError(400, "request_id_required",
                                   "a stable request_id is required")
        recipe_id = str(first_key(
            body, ["recipe_id", "recipe", "配方标识"]) or "").strip()

        # Idempotent re-delivery short-circuit.  An identical re-submission of
        # an already-accepted request must return the original result even if
        # a referenced calibration/recipe revision has since been revoked or
        # an archive copy is temporarily damaged: the accepted request's
        # frozen provenance is authoritative and never re-validated.
        early = self.store.query_one(
            "SELECT fingerprint FROM product_requests WHERE request_id=?",
            (request_id,))
        if early is not None:
            early_inputs = self._normalize_inputs(body)
            try:
                early_recipe_rev = _positive_revision(first_key(
                    body, ["recipe_revision", "recipe_rev", "配方修订号",
                           "recipe_version"], default=1))
                early_core = [{
                    "seq": idx,
                    "raw_shot_id": str(first_key(
                        it, ["shot_id", "raw_shot_id", "shot", "shutter_id",
                             "shutter", "raw_shutter"]) or "").strip(),
                    "cal_frame_id": str(first_key(
                        it, ["cal_frame_id", "calibration_frame_id", "cal_id",
                             "frame_id", "calibration_id", "校准帧编号"]) or "").strip(),
                    "cal_revision": _positive_revision(first_key(
                        it, ["cal_revision", "calibration_revision", "cal_rev",
                             "revision", "校准帧修订号"])),
                } for idx, it in enumerate(early_inputs)]
                early_fp = fingerprint_of({
                    "request_id": request_id, "recipe_id": recipe_id,
                    "recipe_revision": early_recipe_rev,
                    "inputs": early_core})
            except (ValueError, TypeError):
                early_fp = None
            if early_fp is not None and early["fingerprint"] == early_fp:
                return {"created": False, "idempotent": True,
                        "request": self.request_view(request_id)}

        if not recipe_id:
            raise CalibrationError(400, "recipe_id_required",
                                   "recipe_id is required")
        try:
            recipe_revision = _positive_revision(first_key(
                body, ["recipe_revision", "recipe_rev", "配方修订号",
                       "recipe_version"], default=1))
        except ValueError as exc:
            raise CalibrationError(400, "invalid_recipe_revision", str(exc))
        recipe_row = self._recipe_row(recipe_id, recipe_revision)
        if recipe_row is None:
            raise CalibrationError(
                404, "recipe_revision_not_found",
                f"recipe {recipe_id} revision {recipe_revision} does not exist")
        if recipe_row["status"] != "active":
            raise CalibrationError(
                409, "recipe_revision_revoked",
                f"recipe {recipe_id} revision {recipe_revision} is revoked and "
                "cannot start new requests")

        raw_inputs = self._normalize_inputs(body)
        if not raw_inputs:
            raise CalibrationError(400, "inputs_required",
                                   "at least one raw shutter input is required")

        # Resolve and validate every input against the frozen revisions.
        resolved: List[Dict[str, Any]] = []
        for idx, item in enumerate(raw_inputs):
            raw_shot_id = str(first_key(
                item, ["shot_id", "raw_shot_id", "shot", "shutter_id",
                       "shutter", "raw_shutter"]) or "").strip()
            if not raw_shot_id:
                raise CalibrationError(
                    400, "raw_shot_id_required",
                    f"input #{idx} requires a raw shot_id")
            cal_frame_id = str(first_key(
                item, ["cal_frame_id", "calibration_frame_id", "cal_id",
                       "frame_id", "calibration_id", "校准帧编号"]) or "").strip()
            if not cal_frame_id:
                raise CalibrationError(
                    400, "cal_frame_id_required",
                    f"input #{idx} (shot {raw_shot_id}) requires a cal_frame_id")
            try:
                cal_revision = _positive_revision(first_key(
                    item, ["cal_revision", "calibration_revision", "cal_rev",
                           "revision", "校准帧修订号"]))
            except ValueError as exc:
                raise CalibrationError(400, "invalid_cal_revision",
                                       f"input #{idx}: {exc}")
            raw_shot = self.store.get_shot(raw_shot_id)
            if raw_shot is None:
                raise CalibrationError(404, "raw_shot_not_found",
                                       f"unknown raw shutter {raw_shot_id}")
            if raw_shot["status"] != "completed":
                raise CalibrationError(
                    409, "raw_shot_not_completed",
                    f"raw shutter {raw_shot_id} is {raw_shot['status']}; only "
                    "completed shutters can be turned into data products")
            cal_rev = self._frame_row(cal_frame_id, cal_revision)
            if cal_rev is None:
                raise CalibrationError(
                    404, "cal_revision_not_found",
                    f"calibration frame {cal_frame_id} revision {cal_revision} "
                    "does not exist")
            if cal_rev["status"] != "active":
                raise CalibrationError(
                    409, "calibration_revoked",
                    f"calibration frame {cal_frame_id} revision {cal_revision} "
                    "is revoked and cannot start new requests")
            # The calibration shutter must still be verifiably retrievable.
            cal_arch = self.archives._archive_by_shot(cal_rev["shot_id"])
            if cal_arch is None or cal_arch["status"] != "active" or not \
                    self._verified_archive_sources(cal_arch):
                raise CalibrationError(
                    410, "calibration_frame_unverifiable",
                    f"calibration frame {cal_frame_id}#{cal_revision} raw frame "
                    "is not currently verifiable from the archive")
            raw_arch = self.archives._archive_by_shot(raw_shot_id)
            if raw_arch is None or raw_arch["status"] != "active" or not \
                    self._verified_archive_sources(raw_arch):
                raise CalibrationError(
                    410, "raw_frame_unverifiable",
                    f"raw shutter {raw_shot_id} frame is not currently "
                    "verifiable from the archive")
            self._check_coverage(cal_rev, raw_shot)
            resolved.append({
                "seq": idx, "raw_shot_id": raw_shot_id,
                "cal_frame_id": cal_frame_id, "cal_revision": cal_revision,
                "cal_shot_id": cal_rev["shot_id"], "cal_type": cal_rev["cal_type"],
            })

        input_core = [{
            "seq": r["seq"], "raw_shot_id": r["raw_shot_id"],
            "cal_frame_id": r["cal_frame_id"], "cal_revision": r["cal_revision"],
        } for r in resolved]
        fp = fingerprint_of({
            "request_id": request_id, "recipe_id": recipe_id,
            "recipe_revision": recipe_revision, "inputs": input_core,
        })

        with self.store.transaction(immediate=True):
            existing = self.store.query_one(
                "SELECT * FROM product_requests WHERE request_id=?",
                (request_id,))
            if existing is not None:
                if existing["fingerprint"] == fp:
                    return {
                        "created": False, "idempotent": True,
                        "request": self.request_view(request_id)}
                raise CalibrationError(
                    409, "request_conflict",
                    f"request {request_id} already exists with different inputs, "
                    "calibration frames or recipe; changing an accepted request "
                    "is rejected (submit a new request id)",
                    details={"request_id": request_id,
                             "existing_fingerprint": existing["fingerprint"],
                             "submitted_fingerprint": fp})
            ts = _now()
            self.store.execute(
                "INSERT INTO product_requests(request_id,status,fingerprint,"
                "recipe_id,recipe_revision,input_count,frozen_json,accepted_at,"
                "created_at,updated_at) VALUES(?, 'queued', ?,?,?,?,?,?,?,?)",
                (request_id, fp, recipe_id, recipe_revision, len(resolved),
                 json.dumps({"recipe": self._recipe_revision_view(recipe_row),
                             "inputs": resolved}, ensure_ascii=False, default=str),
                 ts, ts, ts))
            for r in resolved:
                self.store.execute(
                    "INSERT INTO product_inputs(request_id,seq,raw_shot_id,"
                    "cal_frame_id,cal_revision) VALUES(?,?,?,?,?)",
                    (request_id, r["seq"], r["raw_shot_id"],
                     r["cal_frame_id"], r["cal_revision"]))
        self.store.log_event("product_request_accepted", request_id,
                             {"recipe": f"{recipe_id}#{recipe_revision}",
                              "inputs": len(resolved), "fingerprint": fp})
        return {"created": True, "idempotent": False,
                "request": self.request_view(request_id)}

    @staticmethod
    def _normalize_inputs(body: dict) -> List[dict]:
        raw = first_key(body, ["inputs", "raw_shots", "shutter_inputs",
                               "shutters", "raw_inputs", "items", "输入"])
        if raw is None:
            # Single-input convenience form.
            if first_key(body, ["shot_id", "raw_shot_id"]):
                return [body]
            return []
        if isinstance(raw, dict):
            raw = [raw]
        if not isinstance(raw, (list, tuple)):
            raise CalibrationError(400, "invalid_inputs",
                                   "inputs must be a list of input objects")
        return list(raw)

    def request_view(self, request_id: str) -> Dict[str, Any]:
        req = self.store.query_one(
            "SELECT * FROM product_requests WHERE request_id=?", (request_id,))
        if req is None:
            raise CalibrationError(404, "request_not_found",
                                   f"unknown product request {request_id}")
        inputs = []
        for row in self.store.query(
                "SELECT * FROM product_inputs WHERE request_id=? ORDER BY seq",
                (request_id,)):
            cal_rev = self._frame_row(row["cal_frame_id"], row["cal_revision"])
            inputs.append({
                "seq": row["seq"], "raw_shot_id": row["raw_shot_id"],
                "cal_frame_id": row["cal_frame_id"],
                "cal_revision": row["cal_revision"],
                "cal_shot_id": cal_rev["shot_id"] if cal_rev else None,
                "cal_type": cal_rev["cal_type"] if cal_rev else None,
                "cal_status": cal_rev["status"] if cal_rev else None,
            })
        attempts = self.store.query(
            "SELECT * FROM product_attempts WHERE request_id=? ORDER BY attempt_no",
            (request_id,))
        versions = [self._version_view(pv) for pv in self.store.query(
            "SELECT * FROM product_versions WHERE request_id=? ORDER BY product_seq",
            (request_id,))]
        frozen = json.loads(req["frozen_json"] or "{}")
        out = {
            "request_id": request_id,
            "id": request_id,
            "status": req["status"],
            "fingerprint": req["fingerprint"],
            "recipe_id": req["recipe_id"],
            "recipe_revision": int(req["recipe_revision"]),
            "input_count": int(req["input_count"]),
            "inputs": inputs,
            "frozen": frozen,
            "provenance": frozen,
            "attempts": int(req["attempts"]),
            "last_error": req["last_error"],
            "last_worker_id": req["last_worker_id"],
            "cancel_requested": bool(req["cancel_requested"]),
            "accepted_at": tu.isoformat(req["accepted_at"]),
            "accepted_epoch": req["accepted_at"],
            "created_at": tu.isoformat(req["created_at"]),
            "updated_at": tu.isoformat(req["updated_at"]),
            "attempt_history": [{
                "attempt_id": a["attempt_id"], "attempt_no": a["attempt_no"],
                "worker_id": a["worker_id"], "state": a["state"],
                "error_code": a["error_code"], "error_message": a["error_message"],
                "started_at": tu.isoformat(a["started_at"]),
                "finished_at": tu.isoformat(a["finished_at"]),
            } for a in attempts],
            "products": versions,
            "versions": versions,
            "latest_product": versions[-1] if versions else None,
        }
        return out

    def list_requests(self, status: Optional[str] = None) -> List[dict]:
        if status:
            rows = self.store.query(
                "SELECT request_id FROM product_requests WHERE status=? "
                "ORDER BY created_at, request_id", (status,))
        else:
            rows = self.store.query(
                "SELECT request_id FROM product_requests "
                "ORDER BY created_at, request_id")
        return [self.request_view(r["request_id"]) for r in rows]

    def cancel_request(self, request_id: str,
                       body: Optional[dict] = None) -> Dict[str, Any]:
        """Administratively cancel a request that has not started processing.

        Processing or already-succeeded requests stay queryable and cannot be
        cancelled.
        """
        req = self.store.query_one(
            "SELECT * FROM product_requests WHERE request_id=?", (request_id,))
        if req is None:
            raise CalibrationError(404, "request_not_found",
                                   f"unknown product request {request_id}")
        if req["status"] in ("succeeded", "processing"):
            raise CalibrationError(
                409, "request_not_cancellable",
                f"request {request_id} is {req['status']}; only queued or "
                "failed requests that have not produced a product can be "
                "cancelled; the record stays queryable")
        if req["status"] == "cancelled":
            return {"created": False, "idempotent": True,
                    "request": self.request_view(request_id)}
        reason = (body or {}).get("reason")
        with self.store.transaction(immediate=True):
            self.store.execute(
                "UPDATE product_requests SET status='cancelled',"
                "cancel_requested=1,updated_at=? WHERE request_id=?",
                (_now(), request_id))
        self.store.log_event("product_request_cancelled", request_id,
                             {"reason": reason})
        return {"created": True, "idempotent": False,
                "request": self.request_view(request_id)}

    def retry_request(self, request_id: str) -> Dict[str, Any]:
        """Return a failed (or cancelled-on-failure) request to the queue.

        Only a request that has not produced a downloadable product can be
        retried.  Its frozen inputs/provenance never change; a new attempt row
        is recorded when a worker claims it again.
        """
        req = self.store.query_one(
            "SELECT * FROM product_requests WHERE request_id=?", (request_id,))
        if req is None:
            raise CalibrationError(404, "request_not_found",
                                   f"unknown product request {request_id}")
        if req["status"] == "succeeded":
            raise CalibrationError(
                409, "request_not_retryable",
                f"request {request_id} already has a product; create a new "
                "request id to reprocess with different inputs")
        if req["status"] in ("queued", "processing"):
            return self.request_view(request_id)
        with self.store.transaction(immediate=True):
            self.store.execute(
                "UPDATE product_requests SET status='queued',lease_owner=NULL,"
                "lease_expires=NULL,cancel_requested=0,updated_at=? "
                "WHERE request_id=?", (_now(), request_id))
        self.store.log_event("product_request_retried", request_id, {})
        return self.request_view(request_id)

    # ------------------------------------------------------------------
    # worker-facing claim / complete / fail
    # ------------------------------------------------------------------
    def claim_next_request(self, worker_id: str,
                           now: Optional[float] = None) -> Optional[dict]:
        """Atomically claim one queued request for a worker.

        Uses an immediate transaction so two workers never claim the same
        request.  A cancelled request is never claimed.
        """
        now = now or tu.now_epoch()
        with self.store.transaction(immediate=True):
            req = self.store.query_one(
                "SELECT * FROM product_requests WHERE status='queued' "
                "AND cancel_requested=0 ORDER BY accepted_at, request_id LIMIT 1")
            if req is None:
                return None
            attempt_no = int(req["attempts"]) + 1
            attempt_id = new_id("att")
            lease_exp = now + self._lease_seconds
            self.store.execute(
                "UPDATE product_requests SET status='processing',"
                "attempts=attempts+1,lease_owner=?,lease_expires=?,"
                "last_worker_id=?,updated_at=? WHERE request_id=?",
                (worker_id, lease_exp, worker_id, now, req["request_id"]))
            self.store.execute(
                "INSERT INTO product_attempts(attempt_id,request_id,attempt_no,"
                "worker_id,state,started_at) VALUES(?,?,?,?,'running',?)",
                (attempt_id, req["request_id"], attempt_no, worker_id, now))
        self.store.log_event("product_claimed", req["request_id"],
                             {"worker_id": worker_id, "attempt_no": attempt_no})
        return self.request_view(req["request_id"])

    def heartbeat(self, request_id: str, worker_id: str) -> dict:
        """Extend a worker's lease while it is still processing."""
        req = self.store.query_one(
            "SELECT * FROM product_requests WHERE request_id=?", (request_id,))
        if req is None:
            raise CalibrationError(404, "request_not_found",
                                   f"unknown product request {request_id}")
        if req["lease_owner"] != worker_id:
            raise CalibrationError(
                409, "not_lease_owner",
                f"request is leased by {req['lease_owner']}, not {worker_id}")
        exp = _now() + self._lease_seconds
        self.store.execute(
            "UPDATE product_requests SET lease_expires=?,updated_at=? "
            "WHERE request_id=?", (exp, _now(), request_id))
        return {"request_id": request_id, "worker_id": worker_id,
                "lease_expires": exp,
                "lease_expires_iso": tu.isoformat(exp)}

    def fail_request(self, request_id: str, worker_id: str,
                     error_code: str, message: str) -> dict:
        """Record a processing failure; the request becomes retryable.

        No product row is left in a downloadable state.
        """
        req = self.store.query_one(
            "SELECT * FROM product_requests WHERE request_id=?", (request_id,))
        if req is None:
            raise CalibrationError(404, "request_not_found",
                                   f"unknown product request {request_id}")
        if req["status"] not in ("processing",):
            # Idempotent late failure after a retry already succeeded.
            return self.request_view(request_id)
        ts = _now()
        with self.store.transaction(immediate=True):
            self.store.execute(
                "UPDATE product_requests SET status='failed',lease_owner=NULL,"
                "lease_expires=NULL,last_error=?,updated_at=? WHERE request_id=?",
                (f"{error_code}: {message}", ts, request_id))
            self.store.execute(
                "UPDATE product_attempts SET state='failed',error_code=?,"
                "error_message=?,finished_at=? WHERE request_id=? AND state='running'",
                (error_code, message, ts, request_id))
        self.store.log_event("product_failed", request_id,
                             {"worker_id": worker_id, "error_code": error_code})
        return self.request_view(request_id)

    def complete_request(self, request_id: str, worker_id: str,
                         reader, declared_size: int,
                         declared_sha256: Optional[str] = None) -> dict:
        """Atomically commit a worker-produced product.

        Bytes are streamed to a temp file, hash/size verified, then moved into
        a content-addressed final path (deduped by digest) and only then is
        the request marked ``succeeded``.  A crash at any point leaves no
        downloadable product and the request stays retryable.
        """
        req = self.store.query_one(
            "SELECT * FROM product_requests WHERE request_id=?", (request_id,))
        if req is None:
            raise CalibrationError(404, "request_not_found",
                                   f"unknown product request {request_id}")
        if req["lease_owner"] != worker_id:
            raise CalibrationError(
                409, "not_lease_owner",
                f"request is leased by {req['lease_owner']}; worker {worker_id} "
                "cannot complete it")
        if req["status"] != "processing":
            raise CalibrationError(
                409, "request_not_processing",
                f"request {request_id} is {req['status']}, not processing")
        if declared_size is None or int(declared_size) < 0:
            raise CalibrationError(411, "length_required",
                                   "product size is required")
        size = int(declared_size)

        tmp_name = f"{new_id('stg')}.part"
        tmp_path = os.path.join(self._tmp_dir(), tmp_name)
        h = hashlib.sha256()
        total = 0
        try:
            with open(tmp_path, "wb") as fh:
                remaining = size
                while remaining > 0:
                    chunk = reader.read(min(CHUNK_SIZE, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    total += len(chunk)
                    h.update(chunk)
                    fh.write(chunk)
                fh.flush()
                os.fsync(fh.fileno())
        except OSError as exc:
            self._safe_unlink(tmp_path)
            raise CalibrationError(500, "product_write_failed", str(exc))
        if total != size:
            self._safe_unlink(tmp_path)
            raise CalibrationError(
                422, "incomplete_product",
                f"product stream ended after {total} of {size} declared bytes")
        digest = h.hexdigest()
        if declared_sha256:
            declared_sha256 = declared_sha256.strip().lower()
            if declared_sha256.startswith("sha256:"):
                declared_sha256 = declared_sha256.split(":", 1)[1]
            if not SHA_RE.match(declared_sha256):
                self._safe_unlink(tmp_path)
                raise CalibrationError(400, "invalid_sha256",
                                      "declared sha256 must be 64 hex characters")
            if digest != declared_sha256:
                self._safe_unlink(tmp_path)
                raise CalibrationError(
                    422, "checksum_mismatch",
                    f"product bytes hash to {digest}, expected {declared_sha256}")

        final_path = self._object_path(digest)
        # Build the immutable provenance manifest before committing.
        manifest = self._build_manifest(req, digest, size)
        manifest_blob = canonical_json(manifest)
        manifest_sha = hashlib.sha256(manifest_blob.encode("utf-8")).hexdigest()
        manifest["manifest_digest"] = manifest_sha

        with self.store.transaction(immediate=True):
            # Idempotent re-complete: if an identical product already exists
            # for this request, keep exactly one version/record.
            existing_complete = self.store.query_one(
                "SELECT * FROM product_versions WHERE request_id=? AND status='complete'",
                (request_id,))
            if existing_complete is not None:
                self._safe_unlink(tmp_path)
                if existing_complete["sha256"] != digest:
                    raise CalibrationError(
                        409, "product_immutable",
                        "a succeeded product cannot be replaced with different content")
                return self.request_view(request_id)

            seq_row = self.store.query_one(
                "SELECT COALESCE(MAX(product_seq),0)+1 AS next FROM product_versions "
                "WHERE request_id=?", (request_id,))
            product_seq = int(seq_row["next"])
            product_id = new_id("prd")
            version_no = product_seq
            # Atomically place the content-addressed file (dedup).
            if os.path.isfile(final_path):
                if _hash_file(final_path, size) != digest:
                    self._safe_unlink(tmp_path)
                    raise CalibrationError(
                        500, "product_storage_conflict",
                        "content-addressed path exists with mismatching content")
                self._safe_unlink(tmp_path)
            else:
                os.replace(tmp_path, final_path)
            self.store.execute(
                "INSERT INTO product_versions(product_id,request_id,product_seq,"
                "version_no,sha256,size_bytes,storage_path,status,manifest_json,"
                "created_at) VALUES(?,?,?,?,?,?,?,'complete',?,?)",
                (product_id, request_id, product_seq, version_no, digest, size,
                 final_path, canonical_json(manifest), _now()))
            self.store.execute(
                "UPDATE product_requests SET status='succeeded',lease_owner=NULL,"
                "lease_expires=NULL,last_error=NULL,updated_at=? WHERE request_id=?",
                (_now(), request_id))
            self.store.execute(
                "UPDATE product_attempts SET state='succeeded',finished_at=? "
                "WHERE request_id=? AND state='running'",
                (_now(), request_id))
        self.store.log_event("product_succeeded", request_id,
                             {"product_id": product_id, "sha256": digest,
                              "size_bytes": size, "version_no": version_no})
        return self.request_view(request_id)

    def _build_manifest(self, req: dict, digest: str, size: int) -> dict:
        frozen = json.loads(req["frozen_json"] or "{}")
        recipe = frozen.get("recipe", {})
        inputs = []
        for row in self.store.query(
                "SELECT * FROM product_inputs WHERE request_id=? ORDER BY seq",
                (req["request_id"],)):
            cal_rev = self._frame_row(row["cal_frame_id"], row["cal_revision"])
            raw_shot = self.store.get_shot(row["raw_shot_id"])
            raw_arch = self.archives._archive_by_shot(row["raw_shot_id"])
            cal_arch = self.archives._archive_by_shot(cal_rev["shot_id"])
            inputs.append({
                "seq": row["seq"],
                "raw_shot_id": row["raw_shot_id"],
                "raw_archive_id": raw_arch["archive_id"] if raw_arch else None,
                "raw_frame_sha256": raw_arch["sha256"] if raw_arch else None,
                "raw_actual_start": tu.isoformat(
                    raw_shot["actual_start"]) if raw_shot else None,
                "cal_frame_id": row["cal_frame_id"],
                "cal_revision": row["cal_revision"],
                "cal_shot_id": cal_rev["shot_id"],
                "cal_archive_id": cal_arch["archive_id"] if cal_arch else None,
                "cal_frame_sha256": cal_arch["sha256"] if cal_arch else None,
                "cal_type": cal_rev["cal_type"],
                "cal_filter": cal_rev["filter_id"],
                "cal_device_id": cal_rev["device_id"],
                "cal_valid_window": [
                    tu.isoformat(cal_rev["valid_start"]),
                    tu.isoformat(cal_rev["valid_end"])],
            })
        return {
            "manifest_version": 1,
            "request_id": req["request_id"],
            "request_fingerprint": req["fingerprint"],
            "product": {"sha256": digest, "size_bytes": size},
            "recipe": {
                "recipe_id": req["recipe_id"],
                "revision": int(req["recipe_revision"]),
                "kind": recipe.get("kind"),
                "params": recipe.get("params", {}),
                "fingerprint": recipe.get("fingerprint"),
            },
            "inputs": inputs,
            "generated_by": "observatory-calibration-service/1.3",
            "accepted_at": tu.isoformat(req["accepted_at"]),
        }

    @staticmethod
    def _safe_unlink(path: str) -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    # ------------------------------------------------------------------
    # product views / download / diff
    # ------------------------------------------------------------------
    def _version_view(self, pv: dict) -> Dict[str, Any]:
        manifest = json.loads(pv["manifest_json"] or "{}")
        return {
            "product_id": pv["product_id"],
            "id": pv["product_id"],
            "request_id": pv["request_id"],
            "product_seq": int(pv["product_seq"]),
            "version_no": int(pv["version_no"]),
            "sha256": pv["sha256"],
            "size_bytes": int(pv["size_bytes"]),
            "status": pv["status"],
            "complete": pv["status"] == "complete",
            "manifest": manifest,
            "manifest_digest": manifest.get("manifest_digest"),
            "created_at": tu.isoformat(pv["created_at"]),
            "created_epoch": pv["created_at"],
        }

    def get_product(self, product_id: str) -> dict:
        pv = self.store.query_one(
            "SELECT * FROM product_versions WHERE product_id=?", (product_id,))
        if pv is None:
            # Also allow lookup by request id (latest product).
            req = self.store.query_one(
                "SELECT * FROM product_requests WHERE request_id=?", (product_id,))
            if req is not None:
                rows = self.store.query(
                    "SELECT * FROM product_versions WHERE request_id=? "
                    "ORDER BY product_seq DESC LIMIT 1", (product_id,))
                if rows:
                    pv = rows[0]
        if pv is None:
            raise CalibrationError(404, "product_not_found",
                                   f"unknown product {product_id}")
        return self._version_view(pv)

    def list_products(self, request_id: Optional[str] = None) -> List[dict]:
        if request_id:
            rows = self.store.query(
                "SELECT * FROM product_versions WHERE request_id=? "
                "ORDER BY product_seq", (request_id,))
        else:
            rows = self.store.query(
                "SELECT * FROM product_versions ORDER BY created_at, product_id")
        return [self._version_view(r) for r in rows]

    def open_product_content(self, product_id: str) -> dict:
        """Verify then stream a committed product; never serves staging files."""
        view = self.get_product(product_id)
        if view["status"] != "complete":
            raise CalibrationError(409, "product_not_ready",
                                   "product is still staging; not downloadable")
        path = self._object_path(view["sha256"])
        if not os.path.isfile(path) or _hash_file(
                path, view["size_bytes"]) != view["sha256"]:
            raise CalibrationError(
                410, "product_unverifiable",
                "stored product fails verification; re-run the request")
        headers = {
            "Content-Type": "application/octet-stream",
            "Content-Length": str(view["size_bytes"]),
            "X-Content-Sha256": view["sha256"],
            "Digest": "sha-256=" + base64.b64encode(
                bytes.fromhex(view["sha256"])).decode(),
            "X-Product-Id": view["product_id"],
            "X-Request-Id": view["request_id"],
            "Content-Disposition":
                f'attachment; filename="{view["request_id"]}-v{view["version_no"]}.product"',
        }
        return {"headers": headers,
                "chunks": ArchiveService._read_chunks(path),
                "product": view}

    def diff_products(self, product_id_a: str, product_id_b: str) -> dict:
        """Explain the difference between two product versions."""
        a = self.get_product(product_id_a)
        b = self.get_product(product_id_b)
        ma, mb = a["manifest"], b["manifest"]
        recipe_changed = (ma.get("recipe", {}).get("fingerprint")
                          != mb.get("recipe", {}).get("fingerprint"))
        inputs_a = {(i["raw_shot_id"], i["cal_frame_id"], i["cal_revision"])
                    for i in ma.get("inputs", [])}
        inputs_b = {(i["raw_shot_id"], i["cal_frame_id"], i["cal_revision"])
                    for i in mb.get("inputs", [])}
        cal_changed = sorted(
            {(i["raw_shot_id"], i["cal_frame_id"], i["cal_revision"])
             for i in mb.get("inputs", [])} - inputs_a)
        raw_changed = ({i["raw_shot_id"] for i in ma.get("inputs", [])}
                       ^ {i["raw_shot_id"] for i in mb.get("inputs", [])})
        return {
            "product_a": a["product_id"], "product_b": b["product_id"],
            "identical": a["sha256"] == b["sha256"],
            "content_changed": a["sha256"] != b["sha256"],
            "recipe_changed": recipe_changed,
            "recipe_a": ma.get("recipe"), "recipe_b": mb.get("recipe"),
            "raw_shutters_changed": sorted(raw_changed),
            "calibration_changed": [
                {"raw_shot_id": x[0], "cal_frame_id": x[1], "cal_revision": x[2]}
                for x in cal_changed],
            "input_count_a": len(ma.get("inputs", [])),
            "input_count_b": len(mb.get("inputs", [])),
            "size_a": a["size_bytes"], "size_b": b["size_bytes"],
        }

    # ------------------------------------------------------------------
    # overview
    # ------------------------------------------------------------------
    def overview(self) -> dict:
        req_rows = self.store.query(
            "SELECT status, COUNT(*) AS n FROM product_requests GROUP BY status")
        req_counts = {r["status"]: int(r["n"]) for r in req_rows}
        return {
            "calibration_frame_count": int(self.store.query_one(
                "SELECT COUNT(*) AS n FROM cal_frames")["n"]),
            "calibration_revision_count": int(self.store.query_one(
                "SELECT COUNT(*) AS n FROM cal_frame_revisions")["n"]),
            "active_calibration_revisions": int(self.store.query_one(
                "SELECT COUNT(*) AS n FROM cal_frame_revisions WHERE status='active'"
            )["n"]),
            "recipe_count": int(self.store.query_one(
                "SELECT COUNT(*) AS n FROM recipes")["n"]),
            "recipe_revision_count": int(self.store.query_one(
                "SELECT COUNT(*) AS n FROM recipe_revisions")["n"]),
            "requests": req_counts,
            "request_count": sum(req_counts.values()),
            "product_count": int(self.store.query_one(
                "SELECT COUNT(*) AS n FROM product_versions WHERE status='complete'"
            )["n"]),
            "product_root": self.product_root,
        }
