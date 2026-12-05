"""Raw-frame archival, retrieval and site decommissioning.

A school that leaves the collaboration hands its observation raw frames to
the remaining schools before its storage station is unplugged.  This module
adds that capability to the observatory backend:

* **archive** -- one raw frame per *completed* shutter.  A successful
  archive lands one complete, digest-matching copy on **two different**
  receiving sites chosen from the caller-supplied allow list.
* **sites** -- independent local directories, each with a byte quota.  The
  quota covers both committed bytes and in-progress storage reservations.
  Identical content is stored (and billed) only once per site, while
  different shutters with identical content keep independent logical copies
  and independent allow lists.
* **retrieval** -- by shutter (or archive id); copies are hash-verified and
  missing/corrupt copies are skipped until one verifies.
* **decommission** -- drains one site at a time.  A global backtracking
  placement planner (not per-frame greedy) re-homes affected frames so every
  archive keeps two copies on the remaining sites, honouring per-archive
  allow lists and per-site remaining quota.  The archivist advances the
  operation step by step and polls its status; when the current quotas make
  it impossible, the operation stays *blocked* with actionable diagnostics
  and useless reservations are released.  Raising a quota or restoring site
  access lets it continue.

All large payloads move in fixed-size chunks, so memory usage stays
proportional to the chunk size rather than the frame size (frames may be up
to 512 MiB).  Every write/confirm/relocation step is restart-safe: rows are
reserved before bytes move, files are committed with fsync + atomic rename,
and a recovery sweep on startup reconciles half-finished operations so a
retry of the same operation is billed exactly once.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from . import timeutil as tu
from .model import first_key
from .storage import Store, new_id

CHUNK_SIZE = max(64 * 1024, int(os.environ.get("OBS_ARCHIVE_CHUNK", str(1024 * 1024))))
MAX_FRAME_BYTES = 512 * 1024 * 1024  # 512 MiB per raw frame
SHA_RE = re.compile(r"^[0-9a-f]{64}$")

ARCHIVE_SCHEMA = """
CREATE TABLE IF NOT EXISTS archive_sites (
    site_id TEXT PRIMARY KEY,
    root_dir TEXT NOT NULL,
    quota_bytes INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','draining','decommissioned')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS archives (
    archive_id TEXT PRIMARY KEY,
    shot_id TEXT NOT NULL UNIQUE,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    allowed_sites_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'storing' CHECK (status IN ('storing','active')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS archive_copies (
    archive_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'writing' CHECK (state IN ('writing','verified')),
    origin TEXT NOT NULL DEFAULT 'upload' CHECK (origin IN ('upload','migration')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (archive_id, site_id)
);
CREATE INDEX IF NOT EXISTS idx_archive_copies_site ON archive_copies(site_id);
CREATE TABLE IF NOT EXISTS site_objects (
    site_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'writing' CHECK (state IN ('writing','present')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (site_id, sha256)
);
CREATE TABLE IF NOT EXISTS decommission (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    site_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('migrating','blocked','done')),
    units_done INTEGER NOT NULL DEFAULT 0,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
"""


class ArchiveError(Exception):
    """Domain error carrying an HTTP status, machine code and details."""

    def __init__(self, status: int, code: str, message: str,
                 details: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


class _Blocked(Exception):
    """Internal: the decommission cannot currently proceed."""

    def __init__(self, diag: dict):
        super().__init__(diag.get("message", "decommission blocked"))
        self.diag = diag


class _NotReady(Exception):
    """Internal: finalisation found an archive that lost redundancy."""


def _now() -> float:
    return time.time()


def _isdir(path: str) -> bool:
    try:
        return os.path.isdir(path)
    except OSError:
        return False


def _unlink_quiet(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def _objects_dir(root: str) -> str:
    return os.path.join(root, "objects")


def _tmp_dir(root: str) -> str:
    return os.path.join(root, "tmp")


def _object_path(root: str, sha: str) -> str:
    return os.path.join(root, "objects", sha)


def _hash_file(path: str, expected_size: Optional[int] = None) -> Optional[str]:
    """SHA-256 of a file, read in chunks; None if the size does not match."""
    h = hashlib.sha256()
    total = 0
    try:
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(CHUNK_SIZE)
                if not chunk:
                    break
                total += len(chunk)
                h.update(chunk)
    except OSError:
        return None
    if expected_size is not None and total != expected_size:
        return None
    return h.hexdigest()


def _copy_and_hash(src_path: str, dst_path: str, expected_size: int) -> Optional[str]:
    """Stream src -> dst in chunks while hashing; None on size mismatch."""
    h = hashlib.sha256()
    total = 0
    with open(src_path, "rb") as fin, open(dst_path, "wb") as fout:
        while True:
            chunk = fin.read(CHUNK_SIZE)
            if not chunk:
                break
            total += len(chunk)
            h.update(chunk)
            fout.write(chunk)
        fout.flush()
        os.fsync(fout.fileno())
    if total != expected_size:
        return None
    return h.hexdigest()


def default_archive_root(db_path: Optional[str]) -> str:
    env = os.environ.get("OBS_ARCHIVE_ROOT")
    if env:
        return env
    if db_path and db_path != ":memory:":
        return str(Path(db_path).resolve().parent / "archive-sites")
    return str(Path.cwd() / "archive-sites")


def normalize_sites(raw: Any) -> List[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        parts = re.split(r"[,\s]+", raw.strip())
    elif isinstance(raw, (list, tuple)):
        parts = []
        for item in raw:
            if isinstance(item, str) and ("," in item or " " in item.strip()):
                parts.extend(re.split(r"[,\s]+", item.strip()))
            else:
                parts.append(str(item))
    else:
        parts = [str(raw)]
    out: List[str] = []
    for p in parts:
        p = str(p).strip()
        if p and p not in out:
            out.append(p)
    return out


def normalize_sha256(raw: Any) -> str:
    if raw is None:
        raise ArchiveError(400, "sha256_required", "expected SHA-256 digest is required")
    sha = str(raw).strip().lower()
    if sha.startswith("sha256:"):
        sha = sha.split(":", 1)[1]
    if not SHA_RE.match(sha):
        raise ArchiveError(400, "invalid_sha256",
                           "sha256 must be 64 hexadecimal characters")
    return sha


class ArchiveService:
    """Raw-frame archive / retrieval / decommission service."""

    def __init__(self, store: Store, base_dir: Optional[str] = None):
        self.store = store
        self.base_dir = os.path.abspath(base_dir or default_archive_root(store.db_path))
        os.makedirs(self.base_dir, exist_ok=True)
        self._io_locks: Dict[str, threading.Lock] = {}
        self._io_locks_mu = threading.Lock()
        with store.lock:
            store.conn.executescript(ARCHIVE_SCHEMA)
        self.recover()

    # ------------------------------------------------------------------
    # small helpers
    # ------------------------------------------------------------------
    def _lock_for(self, key: str) -> threading.Lock:
        with self._io_locks_mu:
            lock = self._io_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._io_locks[key] = lock
            return lock

    def _site(self, site_id: str) -> Optional[dict]:
        return self.store.query_one(
            "SELECT * FROM archive_sites WHERE site_id=?", (site_id,))

    def _sites(self) -> List[dict]:
        return self.store.query(
            "SELECT * FROM archive_sites ORDER BY created_at, site_id")

    def _object(self, site_id: str, sha: str) -> Optional[dict]:
        return self.store.query_one(
            "SELECT * FROM site_objects WHERE site_id=? AND sha256=?",
            (site_id, sha))

    def _copies_of(self, archive_id: str) -> List[dict]:
        return self.store.query(
            "SELECT * FROM archive_copies WHERE archive_id=? "
            "ORDER BY created_at, site_id", (archive_id,))

    def _archive_by_shot(self, shot_id: str) -> Optional[dict]:
        return self.store.query_one(
            "SELECT * FROM archives WHERE shot_id=?", (shot_id,))

    def _archive_by_key(self, key: str) -> Optional[dict]:
        row = self.store.query_one(
            "SELECT * FROM archives WHERE archive_id=?", (key,))
        if row is None:
            row = self.store.query_one(
                "SELECT * FROM archives WHERE shot_id=?", (key,))
        return row

    def _usage(self) -> Dict[str, dict]:
        rows = self.store.query(
            "SELECT site_id, "
            "COALESCE(SUM(CASE WHEN state='present' THEN size_bytes ELSE 0 END),0) AS used, "
            "COALESCE(SUM(CASE WHEN state='writing' THEN size_bytes ELSE 0 END),0) AS reserved, "
            "COUNT(*) AS objects FROM site_objects GROUP BY site_id")
        return {r["site_id"]: r for r in rows}

    def _billed(self, site_id: str, usage: Optional[Dict[str, dict]] = None) -> int:
        usage = usage if usage is not None else self._usage()
        u = usage.get(site_id)
        if not u:
            return 0
        return int(u["used"]) + int(u["reserved"])

    # ------------------------------------------------------------------
    # site management
    # ------------------------------------------------------------------
    def site_view(self, row: dict, usage: Optional[Dict[str, dict]] = None) -> dict:
        usage = usage if usage is not None else self._usage()
        u = usage.get(row["site_id"], {})
        used = int(u.get("used") or 0)
        reserved = int(u.get("reserved") or 0)
        billed = used + reserved
        copies = self.store.query_one(
            "SELECT COUNT(*) AS n FROM archive_copies WHERE site_id=?",
            (row["site_id"],))
        return {
            "site_id": row["site_id"],
            "id": row["site_id"],
            "root_dir": row["root_dir"],
            "quota_bytes": int(row["quota_bytes"]),
            "used_bytes": used,
            "reserved_bytes": reserved,
            "billed_bytes": billed,
            "free_bytes": max(0, int(row["quota_bytes"]) - billed),
            "status": row["status"],
            "reachable": _isdir(row["root_dir"]),
            "object_count": int(u.get("objects") or 0),
            "copy_count": int(copies["n"]) if copies else 0,
            "created_at": tu.isoformat(row["created_at"]),
            "created_epoch": row["created_at"],
            "updated_at": tu.isoformat(row["updated_at"]),
        }

    def list_sites(self) -> List[dict]:
        usage = self._usage()
        return [self.site_view(s, usage) for s in self._sites()]

    def site_view_by_id(self, site_id: str) -> dict:
        row = self._site(site_id)
        if not row:
            raise ArchiveError(404, "site_not_found", f"unknown archive site {site_id}")
        return self.site_view(row)

    @staticmethod
    def _valid_site_id(site_id: Any) -> str:
        sid = str(site_id or "").strip()
        if not sid or sid in (".", "..") or "/" in sid or "\\" in sid or "\x00" in sid:
            raise ArchiveError(400, "invalid_site_id",
                               "site_id must be a non-empty name without path separators")
        return sid

    def register_site(self, body: dict) -> Tuple[dict, bool]:
        site_id = self._valid_site_id(first_key(body, ["site_id", "site", "id", "name"]))
        raw_quota = first_key(body, ["quota_bytes", "quota", "capacity_bytes",
                                     "max_bytes", "byte_quota", "quota_b"])
        if raw_quota is None:
            mib = first_key(body, ["quota_mib", "quota_mb", "capacity_mib", "capacity_mb"])
            if mib is not None:
                raw_quota = float(mib) * 1024 * 1024
        if raw_quota is None:
            raise ArchiveError(400, "quota_required",
                               "site requires quota_bytes (byte capacity)")
        try:
            quota = int(float(raw_quota))
        except (TypeError, ValueError):
            raise ArchiveError(400, "invalid_quota", "quota_bytes must be a number")
        if quota < 0:
            raise ArchiveError(400, "invalid_quota", "quota_bytes must be >= 0")
        root_raw = first_key(body, ["root_dir", "directory", "dir", "path", "root"])
        if root_raw:
            root = str(root_raw)
            if not os.path.isabs(root):
                root = os.path.join(self.base_dir, root)
            root = os.path.abspath(root)
        else:
            root = os.path.join(self.base_dir, "sites", site_id)
        ts = _now()
        existing = self._site(site_id)
        try:
            os.makedirs(_objects_dir(root), exist_ok=True)
            os.makedirs(_tmp_dir(root), exist_ok=True)
        except OSError as exc:
            raise ArchiveError(400, "cannot_create_directory",
                               f"cannot create site directory {root}: {exc}")
        with self.store.transaction(immediate=True):
            if existing:
                self.store.execute(
                    "UPDATE archive_sites SET root_dir=?, quota_bytes=?, updated_at=? "
                    "WHERE site_id=?", (root, quota, ts, site_id))
            else:
                self.store.execute(
                    "INSERT INTO archive_sites(site_id,root_dir,quota_bytes,status,"
                    "created_at,updated_at,payload) VALUES(?,?,?,'active',?,?,?)",
                    (site_id, root, quota, ts, ts,
                     json.dumps(body, ensure_ascii=False, default=str)))
        self.store.log_event(
            "site_registered" if not existing else "site_updated",
            site_id, {"quota_bytes": quota, "root_dir": root})
        return self.site_view(self._site(site_id)), not existing  # type: ignore[arg-type]

    def update_site(self, site_id: str, body: dict) -> dict:
        row = self._site(site_id)
        if not row:
            raise ArchiveError(404, "site_not_found", f"unknown archive site {site_id}")
        raw_quota = first_key(body, ["quota_bytes", "quota", "capacity_bytes",
                                     "max_bytes", "byte_quota", "quota_b"])
        if raw_quota is None:
            mib = first_key(body, ["quota_mib", "quota_mb"])
            if mib is not None:
                raw_quota = float(mib) * 1024 * 1024
        if raw_quota is None:
            raise ArchiveError(400, "quota_required", "quota_bytes is required")
        quota = int(float(raw_quota))
        if quota < 0:
            raise ArchiveError(400, "invalid_quota", "quota_bytes must be >= 0")
        ts = _now()
        with self.store.transaction(immediate=True):
            self.store.execute(
                "UPDATE archive_sites SET quota_bytes=?, updated_at=? WHERE site_id=?",
                (quota, ts, site_id))
        self.store.log_event("site_quota_updated", site_id, {"quota_bytes": quota})
        return self.site_view(self._site(site_id))  # type: ignore[arg-type]

    # ------------------------------------------------------------------
    # startup recovery
    # ------------------------------------------------------------------
    def recover(self) -> dict:
        """Reconcile half-finished writes/confirms/relocations after a crash.

        * object row ``writing`` + final file present with the right size ->
          the rename happened before the crash: mark ``present``;
        * object row ``writing`` without a final file -> drop stale temp
          fragments, keep the reservation (a retry continues the operation
          and is still billed exactly once);
        * copy row ``writing`` whose object is already ``present`` -> the
          crash hit between confirms: mark ``verified``;
        * archive ``storing`` with two verified copies -> ``active``;
        * orphan temp files without any object row -> removed.
        """
        fixed = {"objects_committed": 0, "copies_verified": 0,
                 "archives_activated": 0, "temps_removed": 0}
        with self.store.lock:
            for obj in self.store.query("SELECT * FROM site_objects"):
                site = self._site(obj["site_id"])
                if not site:
                    continue
                final = _object_path(site["root_dir"], obj["sha256"])
                if obj["state"] == "writing":
                    if (os.path.isfile(final)
                            and os.path.getsize(final) == int(obj["size_bytes"])):
                        self.store.execute(
                            "UPDATE site_objects SET state='present', updated_at=? "
                            "WHERE site_id=? AND sha256=?",
                            (_now(), obj["site_id"], obj["sha256"]))
                        fixed["objects_committed"] += 1
                    else:
                        tmpdir = _tmp_dir(site["root_dir"])
                        if _isdir(tmpdir):
                            for name in os.listdir(tmpdir):
                                if name.startswith(obj["sha256"] + ".") and name.endswith(".part"):
                                    _unlink_quiet(os.path.join(tmpdir, name))
                                    fixed["temps_removed"] += 1
            for copy in self.store.query(
                    "SELECT * FROM archive_copies WHERE state='writing'"):
                obj = self._object(copy["site_id"], copy["sha256"])
                if obj and obj["state"] == "present":
                    self.store.execute(
                        "UPDATE archive_copies SET state='verified', updated_at=? "
                        "WHERE archive_id=? AND site_id=?",
                        (_now(), copy["archive_id"], copy["site_id"]))
                    fixed["copies_verified"] += 1
            for arch in self.store.query("SELECT * FROM archives WHERE status='storing'"):
                cnt = self.store.query_one(
                    "SELECT COUNT(*) AS n FROM archive_copies "
                    "WHERE archive_id=? AND state='verified'", (arch["archive_id"],))
                if cnt and int(cnt["n"]) >= 2:
                    self.store.execute(
                        "UPDATE archives SET status='active', updated_at=? WHERE archive_id=?",
                        (_now(), arch["archive_id"]))
                    fixed["archives_activated"] += 1
            # Orphan temp files with no object row at all.
            known = {(o["site_id"], o["sha256"])
                     for o in self.store.query("SELECT site_id, sha256 FROM site_objects")}
            for site in self._sites():
                tmpdir = _tmp_dir(site["root_dir"])
                if not _isdir(tmpdir):
                    continue
                for name in os.listdir(tmpdir):
                    if not name.endswith(".part"):
                        continue
                    sha = name.split(".", 1)[0]
                    if (site["site_id"], sha) not in known:
                        _unlink_quiet(os.path.join(tmpdir, name))
                        fixed["temps_removed"] += 1
        if any(fixed.values()):
            self.store.log_event("archive_recovery", None, fixed)
        return fixed

    # ------------------------------------------------------------------
    # archiving (upload)
    # ------------------------------------------------------------------
    def _normalize_upload_meta(self, meta: dict) -> Tuple[str, str, List[str]]:
        shot_id = first_key(meta, ["shot_id", "shot", "shotId", "shutter_id", "shutter"])
        if not shot_id:
            raise ArchiveError(400, "shot_id_required", "shot_id is required")
        sha = normalize_sha256(first_key(meta, ["sha256", "sha", "digest",
                                                "content_sha256", "hash", "checksum"]))
        sites = normalize_sites(first_key(meta, ["sites", "allowed_sites", "site_ids",
                                                 "allowed", "allow_sites", "site_list"]))
        if len(sites) < 2:
            raise ArchiveError(400, "invalid_sites",
                               "allowed site list must name at least two different sites")
        return str(shot_id), sha, sites

    def upload_json(self, body: dict, shot_id: Optional[str] = None) -> Tuple[int, dict]:
        meta = dict(body)
        if shot_id:
            meta["shot_id"] = shot_id
        b64 = first_key(body, ["content_base64", "content_b64", "data_base64",
                               "frame_base64", "bytes_base64", "content", "data"])
        if b64 is None:
            # Metadata-only call: idempotent lookup of an existing archive.
            sid, sha, sites = self._normalize_upload_meta(meta)
            arch = self._archive_by_shot(sid)
            if arch:
                self._check_same_archive(arch, sha, sites)
                return 200, self.archive_view(arch["archive_id"])
            raise ArchiveError(400, "content_required",
                               "provide content_base64 or use an octet-stream upload")
        try:
            data = base64.b64decode(re.sub(r"\s+", "", str(b64)), validate=True)
        except (ValueError, TypeError) as exc:
            raise ArchiveError(400, "invalid_base64", f"content_base64 is not valid base64: {exc}")
        declared = first_key(body, ["size_bytes", "size", "length"])
        if declared is not None and int(declared) != len(data):
            raise ArchiveError(400, "size_mismatch",
                               f"declared size {declared} != decoded {len(data)} bytes")
        import io as _io
        return self._upload(meta, _io.BytesIO(data), len(data))

    def upload_stream(self, meta: dict, reader, length: int) -> Tuple[int, dict]:
        return self._upload(meta, reader, length)

    def _check_same_archive(self, arch: dict, sha: str, sites: List[str]) -> None:
        existing = set(json.loads(arch["allowed_sites_json"] or "[]"))
        if arch["sha256"] != sha:
            raise ArchiveError(
                409, "archive_conflict",
                f"shot {arch['shot_id']} is already archived with content "
                f"{arch['sha256'][:12]}...; changing the content is rejected")
        if existing != set(sites):
            raise ArchiveError(
                409, "archive_conflict",
                f"shot {arch['shot_id']} is already archived with allowed sites "
                f"{sorted(existing)}; changing the site list is rejected")

    def _upload(self, meta: dict, reader, length: int) -> Tuple[int, dict]:
        shot_id, sha, sites = self._normalize_upload_meta(meta)
        if length is None or int(length) < 0:
            raise ArchiveError(411, "length_required",
                               "Content-Length is required for a raw-frame upload")
        size = int(length)
        if size <= 0:
            raise ArchiveError(400, "empty_content", "a raw frame must not be empty")
        if size > MAX_FRAME_BYTES:
            raise ArchiveError(413, "frame_too_large",
                               f"a single raw frame is limited to 512 MiB "
                               f"({MAX_FRAME_BYTES} bytes); got {size}")
        shot = self.store.get_shot(shot_id)
        if not shot:
            raise ArchiveError(404, "shot_not_found", f"unknown shot {shot_id}")
        if shot["status"] != "completed":
            raise ArchiveError(409, "shot_not_completed",
                               f"shot {shot_id} has no captured result yet "
                               f"(status={shot['status']}); only shutters with an "
                               f"actual exposure result can be archived")
        known = {s["site_id"] for s in self._sites()}
        unknown = [s for s in sites if s not in known]
        if unknown:
            raise ArchiveError(400, "unknown_site",
                               f"unknown archive site(s): {', '.join(unknown)}")

        up_lock = self._lock_for(f"upload:{shot_id}")
        with up_lock:
            with self.store.transaction(immediate=True):
                arch = self._archive_by_shot(shot_id)
                if arch:
                    self._check_same_archive(arch, sha, sites)
                    if arch["status"] == "active":
                        self._drain(reader, size)
                        return 200, self.archive_view(arch["archive_id"])
                else:
                    self.store.execute(
                        "INSERT INTO archives(archive_id,shot_id,sha256,size_bytes,"
                        "allowed_sites_json,status,created_at,updated_at) "
                        "VALUES(?,?,?,?,?,'storing',?,?)",
                        (new_id("ar"), shot_id, sha, size,
                         json.dumps(sites, ensure_ascii=False), _now(), _now()))
            arch = self._archive_by_shot(shot_id)
            arch_id = arch["archive_id"]  # type: ignore[index]

            targets = self._reserve_targets(arch_id, sites, sha, size)
            obj_locks = [self._lock_for(f"obj:{sid}:{sha}") for sid in sorted(set(targets))]
            for lock in obj_locks:
                lock.acquire()
            temps: Dict[str, str] = {}
            try:
                temps = self._stream_to_targets(arch_id, targets, reader, size, sha)
                self._commit_upload(arch_id, targets, sha, size, temps)
            except ArchiveError as exc:
                for tpath in temps.values():
                    _unlink_quiet(tpath)
                if exc.code in ("checksum_mismatch", "incomplete_upload", "size_mismatch"):
                    self._rollback_storing_archive(arch_id)
                raise
            finally:
                for lock in obj_locks:
                    lock.release()
            return 201, self.archive_view(arch_id)

    @staticmethod
    def _drain(reader, size: int) -> None:
        remaining = size
        while remaining > 0:
            chunk = reader.read(min(CHUNK_SIZE, remaining))
            if not chunk:
                break
            remaining -= len(chunk)

    def _reserve_targets(self, arch_id: str, allowed: List[str],
                         sha: str, size: int) -> List[str]:
        """Ensure two writing-copy reservations on distinct receivable sites.

        Runs in one immediate transaction so concurrent archives and
        decommission reservations cannot overbook a site's quota.
        """
        with self.store.transaction(immediate=True):
            arch = self.store.query_one(
                "SELECT * FROM archives WHERE archive_id=?", (arch_id,))
            if not arch:
                raise ArchiveError(409, "archive_rolled_back",
                                   "the archive record disappeared; retry the upload")
            copies = self._copies_of(arch_id)
            # Release stale reservations on sites that stopped receiving.
            for c in list(copies):
                if c["state"] != "writing":
                    continue
                site = self._site(c["site_id"])
                if site is None or site["status"] != "active":
                    self.store.execute(
                        "DELETE FROM archive_copies WHERE archive_id=? AND site_id=?",
                        (arch_id, c["site_id"]))
                    self._gc_object_locked(c["site_id"], c["sha256"])
            copies = self._copies_of(arch_id)
            verified = [c for c in copies if c["state"] == "verified"]
            writing = [c for c in copies if c["state"] == "writing"]
            targets = [c["site_id"] for c in writing]
            need = 2 - len(verified) - len(writing)
            if need <= 0:
                return targets
            usage = self._usage()
            held = {c["site_id"] for c in copies}
            diag = []
            cands: List[Tuple[int, int, str]] = []
            for sid in allowed:
                if sid in held:
                    continue
                site = self._site(sid)
                if not site:
                    continue
                obj = self._object(sid, sha)
                cost = 0 if obj else size
                free = int(site["quota_bytes"]) - self._billed(sid, usage)
                receivable = (site["status"] == "active") and _isdir(site["root_dir"])
                diag.append({"site_id": sid, "status": site["status"],
                             "reachable": _isdir(site["root_dir"]),
                             "cost_bytes": cost, "free_bytes": free,
                             "fits": receivable and cost <= free})
                if receivable and cost <= free:
                    cands.append((cost, -free, sid))
            cands.sort()
            picks = [sid for _, _, sid in cands[:need]]
            if len(picks) < need:
                raise ArchiveError(
                    409, "insufficient_sites",
                    "fewer than two receivable sites in the allow list can hold "
                    "the frame right now",
                    details={"needed": need, "size_bytes": size, "candidates": diag})
            ts = _now()
            for sid in picks:
                self.store.execute(
                    "INSERT INTO archive_copies(archive_id,site_id,sha256,size_bytes,"
                    "state,origin,created_at,updated_at) VALUES(?,?,?,?,'writing','upload',?,?)",
                    (arch_id, sid, sha, size, ts, ts))
                self.store.execute(
                    "INSERT OR IGNORE INTO site_objects(site_id,sha256,size_bytes,state,"
                    "created_at,updated_at) VALUES(?,?,?,'writing',?,?)",
                    (sid, sha, size, ts, ts))
                targets.append(sid)
            return targets

    def _stream_to_targets(self, arch_id: str, targets: List[str], reader,
                           size: int, sha: str) -> Dict[str, str]:
        """Read the request body once, fanning out to every site that still
        needs the bytes.  Returns {site_id: temp_path}.  Memory stays O(chunk).
        """
        write_sites: List[str] = []
        for sid in targets:
            site = self._site(sid)
            if not site:
                continue
            obj = self._object(sid, sha)
            final = _object_path(site["root_dir"], sha)
            if obj and obj["state"] == "present" and os.path.isfile(final):
                if _hash_file(final, size) == sha:
                    continue  # identical content already stored here: dedup
                # Corrupt object: rewrite it (this also heals other archives
                # that reference the same content object).
            write_sites.append(sid)
        temps: Dict[str, str] = {}
        handles = {}
        try:
            for sid in write_sites:
                site = self._site(sid)
                os.makedirs(_objects_dir(site["root_dir"]), exist_ok=True)
                os.makedirs(_tmp_dir(site["root_dir"]), exist_ok=True)
                tpath = os.path.join(_tmp_dir(site["root_dir"]),
                                     f"{sha}.{new_id('tmp')[4:]}.part")
                handles[sid] = (open(tpath, "wb"), tpath)
                temps[sid] = tpath
            h = hashlib.sha256()
            total = 0
            remaining = size
            while remaining > 0:
                chunk = reader.read(min(CHUNK_SIZE, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                total += len(chunk)
                h.update(chunk)
                for fh, _ in handles.values():
                    fh.write(chunk)
            if total != size:
                raise ArchiveError(
                    422, "incomplete_upload",
                    f"upload ended after {total} of {size} declared bytes")
            digest = h.hexdigest()
            if digest != sha:
                raise ArchiveError(
                    422, "checksum_mismatch",
                    f"uploaded bytes hash to {digest}, expected {sha}")
            for fh, _ in handles.values():
                fh.flush()
                os.fsync(fh.fileno())
                fh.close()
            handles = {}
            return temps
        except Exception:
            for fh, tpath in handles.values():
                try:
                    fh.close()
                except OSError:
                    pass
                _unlink_quiet(tpath)
            for tpath in temps.values():
                _unlink_quiet(tpath)
            raise

    def _commit_upload(self, arch_id: str, targets: List[str], sha: str,
                       size: int, temps: Dict[str, str]) -> None:
        ts = _now()
        with self.store.transaction(immediate=True):
            for sid in targets:
                site = self._site(sid)
                if not site or site["status"] != "active":
                    raise ArchiveError(
                        409, "site_draining",
                        f"site {sid} stopped receiving archives mid-upload; "
                        f"retry the same submission to re-target")
            for sid, tpath in temps.items():
                site = self._site(sid)
                final = _object_path(site["root_dir"], sha)
                os.makedirs(os.path.dirname(final), exist_ok=True)
                os.replace(tpath, final)
            for sid in targets:
                self.store.execute(
                    "INSERT INTO site_objects(site_id,sha256,size_bytes,state,"
                    "created_at,updated_at) VALUES(?,?,?,'present',?,?) "
                    "ON CONFLICT(site_id,sha256) DO UPDATE SET state='present', "
                    "size_bytes=excluded.size_bytes, updated_at=excluded.updated_at",
                    (sid, sha, size, ts, ts))
                self.store.execute(
                    "UPDATE archive_copies SET state='verified', updated_at=? "
                    "WHERE archive_id=? AND site_id=?", (ts, arch_id, sid))
            cnt = self.store.query_one(
                "SELECT COUNT(*) AS n FROM archive_copies "
                "WHERE archive_id=? AND state='verified'", (arch_id,))
            if cnt and int(cnt["n"]) >= 2:
                self.store.execute(
                    "UPDATE archives SET status='active', updated_at=? WHERE archive_id=?",
                    (ts, arch_id))
        self.store.log_event("archive_stored", arch_id,
                             {"targets": targets, "size_bytes": size})

    def _rollback_storing_archive(self, arch_id: str) -> None:
        """A failed submission (bad digest/length) rolls back completely."""
        with self.store.transaction(immediate=True):
            arch = self.store.query_one(
                "SELECT * FROM archives WHERE archive_id=?", (arch_id,))
            if not arch or arch["status"] != "storing":
                return
            copies = self._copies_of(arch_id)
            self.store.execute(
                "DELETE FROM archive_copies WHERE archive_id=?", (arch_id,))
            for c in copies:
                self._gc_object_locked(c["site_id"], c["sha256"])
            self.store.execute("DELETE FROM archives WHERE archive_id=?", (arch_id,))
        self.store.log_event("archive_rolled_back", arch_id)

    def _gc_object_locked(self, site_id: str, sha: str) -> bool:
        """Drop a site object row (and its file) when nothing references it.

        Caller must hold the store lock / be inside a transaction.
        """
        ref = self.store.query_one(
            "SELECT 1 AS x FROM archive_copies WHERE site_id=? AND sha256=? LIMIT 1",
            (site_id, sha))
        if ref:
            return False
        obj = self._object(site_id, sha)
        if not obj:
            return False
        self.store.execute(
            "DELETE FROM site_objects WHERE site_id=? AND sha256=?", (site_id, sha))
        if obj["state"] == "present":
            site = self._site(site_id)
            if site:
                _unlink_quiet(_object_path(site["root_dir"], sha))
        return True

    # ------------------------------------------------------------------
    # archive views / deletion of incomplete archives
    # ------------------------------------------------------------------
    def archive_view(self, key: str) -> dict:
        arch = self._archive_by_key(key)
        if not arch:
            raise ArchiveError(404, "archive_not_found", f"unknown archive {key}")
        sites = {s["site_id"]: s for s in self._sites()}
        copies = []
        verified = 0
        for c in self._copies_of(arch["archive_id"]):
            site = sites.get(c["site_id"])
            obj = self._object(c["site_id"], c["sha256"])
            file_present = bool(site) and os.path.isfile(
                _object_path(site["root_dir"], c["sha256"]))
            if c["state"] == "verified":
                verified += 1
            copies.append({
                "site_id": c["site_id"],
                "state": c["state"],
                "origin": c["origin"],
                "object_state": obj["state"] if obj else None,
                "file_present": file_present,
                "site_status": site["status"] if site else None,
            })
        return {
            "archive_id": arch["archive_id"],
            "id": arch["archive_id"],
            "shot_id": arch["shot_id"],
            "shot": arch["shot_id"],
            "sha256": arch["sha256"],
            "size_bytes": int(arch["size_bytes"]),
            "allowed_sites": json.loads(arch["allowed_sites_json"] or "[]"),
            "status": arch["status"],
            "redundancy": verified,
            "complete": verified >= 2,
            "copies": copies,
            "created_at": tu.isoformat(arch["created_at"]),
            "created_epoch": arch["created_at"],
            "updated_at": tu.isoformat(arch["updated_at"]),
        }

    def list_archives(self) -> List[dict]:
        rows = self.store.query("SELECT archive_id FROM archives ORDER BY created_at, archive_id")
        return [self.archive_view(r["archive_id"]) for r in rows]

    def delete_archive(self, key: str) -> dict:
        """Abort an incomplete (storing) archive; active archives are immutable."""
        arch = self._archive_by_key(key)
        if not arch:
            raise ArchiveError(404, "archive_not_found", f"unknown archive {key}")
        if arch["status"] != "storing":
            raise ArchiveError(409, "archive_immutable",
                               "only an incomplete (storing) archive can be deleted")
        self._rollback_storing_archive(arch["archive_id"])
        return {"deleted": arch["archive_id"], "shot_id": arch["shot_id"]}

    # ------------------------------------------------------------------
    # retrieval
    # ------------------------------------------------------------------
    def open_content(self, key: str) -> dict:
        """Verify then stream a raw frame.  Falls back across copies until one
        passes the SHA-256 check; only verified-complete content is returned.
        """
        arch = self._archive_by_key(key)
        if not arch:
            raise ArchiveError(404, "archive_not_found", f"unknown archive {key}")
        if arch["status"] != "active":
            raise ArchiveError(409, "archive_incomplete",
                               f"archive {arch['archive_id']} is still storing; "
                               f"retry the upload to complete it")
        sha = arch["sha256"]
        size = int(arch["size_bytes"])
        sites = {s["site_id"]: s for s in self._sites()}
        copies = [c for c in self._copies_of(arch["archive_id"]) if c["state"] == "verified"]
        # Prefer copies on active sites; draining sites still serve.
        copies.sort(key=lambda c: 0 if (sites.get(c["site_id"]) or {}).get("status") == "active" else 1)
        problems = []
        for c in copies:
            site = sites.get(c["site_id"])
            if not site or not _isdir(site["root_dir"]):
                problems.append({"site_id": c["site_id"], "problem": "site_unreachable"})
                continue
            path = _object_path(site["root_dir"], sha)
            if not os.path.isfile(path):
                problems.append({"site_id": c["site_id"], "problem": "missing"})
                self._lose_copy(arch, c, "missing")
                continue
            if _hash_file(path, size) == sha:
                headers = {
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(size),
                    "X-Content-Sha256": sha,
                    "Digest": "sha-256=" + base64.b64encode(bytes.fromhex(sha)).decode(),
                    "X-Archive-Id": arch["archive_id"],
                    "X-Shot-Id": arch["shot_id"],
                    "X-Served-From-Site": c["site_id"],
                    "Content-Disposition":
                        f'attachment; filename="{arch["shot_id"]}.raw"',
                }
                return {"headers": headers, "chunks": self._read_chunks(path),
                        "archive": self.archive_view(arch["archive_id"])}
            problems.append({"site_id": c["site_id"], "problem": "corrupt"})
            self._lose_copy(arch, c, "corrupt")
        raise ArchiveError(410, "no_intact_copy",
                           "no copy of the raw frame currently passes verification",
                           details={"tried": problems})

    @staticmethod
    def _read_chunks(path: str) -> Iterator[bytes]:
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(CHUNK_SIZE)
                if not chunk:
                    break
                yield chunk

    def _lose_copy(self, arch: dict, copy: dict, reason: str) -> None:
        with self.store.transaction(immediate=True):
            self.store.execute(
                "DELETE FROM archive_copies WHERE archive_id=? AND site_id=?",
                (arch["archive_id"], copy["site_id"]))
            self._gc_object_locked(copy["site_id"], copy["sha256"])
        self.store.log_event("copy_lost", arch["archive_id"],
                             {"site_id": copy["site_id"], "reason": reason})

    # ------------------------------------------------------------------
    # decommission
    # ------------------------------------------------------------------
    def _dec_row(self) -> Optional[dict]:
        return self.store.query_one("SELECT * FROM decommission WHERE id=1")

    def start_decommission(self, site_id: str) -> dict:
        site = self._site(site_id)
        if not site:
            raise ArchiveError(404, "site_not_found", f"unknown archive site {site_id}")
        if site["status"] == "decommissioned":
            raise ArchiveError(409, "site_already_decommissioned",
                               f"site {site_id} was already decommissioned")
        ts = _now()
        with self.store.transaction(immediate=True):
            row = self._dec_row()
            if row and row["state"] != "done":
                if row["site_id"] == site_id:
                    # Idempotent: already draining this site.
                    return self.decommission_status(site_id=site_id)
                raise ArchiveError(
                    409, "decommission_in_progress",
                    f"site {row['site_id']} is already being decommissioned; "
                    f"only one site is processed at a time")
            self.store.execute("DELETE FROM decommission WHERE id=1")
            self.store.execute(
                "INSERT INTO decommission(id,site_id,state,units_done,detail_json,"
                "created_at,updated_at) VALUES(1,?,'migrating',0,'{}',?,?)",
                (site_id, ts, ts))
            self.store.execute(
                "UPDATE archive_sites SET status='draining', updated_at=? WHERE site_id=?",
                (ts, site_id))
        self.store.log_event("decommission_started", site_id)
        return self.decommission_status(site_id=site_id)

    def decommission_status(self, site_id: Optional[str] = None) -> dict:
        row = self._dec_row()
        if not row:
            raise ArchiveError(404, "no_active_decommission",
                               "no site decommission has been started")
        if site_id and row["site_id"] != site_id:
            raise ArchiveError(404, "decommission_not_found",
                               f"site {site_id} is not being decommissioned "
                               f"(active: {row['site_id']})")
        detail = json.loads(row["detail_json"] or "{}")
        view = {
            "site_id": row["site_id"],
            "state": row["state"],
            "units_done": int(row["units_done"]),
            "started_at": tu.isoformat(row["created_at"]),
            "updated_at": tu.isoformat(row["updated_at"]),
            "site": self.site_view(self._site(row["site_id"])),  # type: ignore[arg-type]
            "blocking": detail.get("blocking"),
            "summary": detail.get("summary"),
        }
        if row["state"] != "done":
            pending, affected = self._compute_pending(row["site_id"])
            view["affected_count"] = len(affected)
            view["pending_count"] = len(pending)
            view["affected"] = [self._affected_view(a) for a in affected]
        else:
            view["affected_count"] = 0
            view["pending_count"] = 0
            view["affected"] = []
        return view

    @staticmethod
    def _affected_view(a: dict) -> dict:
        arch = a["arch"]
        return {
            "archive_id": arch["archive_id"],
            "shot_id": arch["shot_id"],
            "sha256": arch["sha256"],
            "size_bytes": int(arch["size_bytes"]),
            "allowed_sites": json.loads(arch["allowed_sites_json"] or "[]"),
            "good_sites": a["good"],
            "reserved_sites": a["reserved"],
            "needed": a["needed"],
        }

    def _compute_pending(self, draining: str) -> Tuple[List[dict], List[dict]]:
        """Archives with a verified copy on the draining site.

        Returns (pending, affected): *affected* all such archives, *pending*
        those that still need new placements or have unexecuted reservations.
        """
        sites = {s["site_id"]: s for s in self._sites()}
        affected: List[dict] = []
        for arch in self.store.query("SELECT * FROM archives ORDER BY created_at, archive_id"):
            copies = self._copies_of(arch["archive_id"])
            if not any(c["site_id"] == draining and c["state"] == "verified"
                       for c in copies):
                continue
            good: List[str] = []
            reserved: List[str] = []
            for c in copies:
                if c["site_id"] == draining:
                    continue
                site = sites.get(c["site_id"])
                if not site or site["status"] == "decommissioned":
                    continue
                if c["state"] == "verified":
                    if _isdir(site["root_dir"]) and os.path.isfile(
                            _object_path(site["root_dir"], c["sha256"])):
                        good.append(c["site_id"])
                elif c["origin"] == "migration" and site["status"] == "active" \
                        and _isdir(site["root_dir"]):
                    reserved.append(c["site_id"])
            needed = max(0, 2 - len(good) - len(reserved))
            affected.append({"arch": arch, "copies": copies, "good": good,
                             "reserved": reserved, "needed": needed})
        pending = [a for a in affected if a["needed"] > 0 or a["reserved"]]
        return pending, affected

    # -- placement planning ---------------------------------------------

    def _plan_migration(self, draining: str, pending: List[dict]
                        ) -> Tuple[Optional[List[dict]], Optional[dict]]:
        """Global placement for every affected archive.

        Exact backtracking search (most-constrained first + forward checking),
        so whenever a feasible overall arrangement exists we find one -- a
        per-frame first-fit walk could paint itself into a corner.
        """
        sites = {s["site_id"]: s for s in self._sites()}
        usage = self._usage()
        free: Dict[str, int] = {}
        for sid, s in sites.items():
            free[sid] = int(s["quota_bytes"]) - self._billed(sid, usage)

        units: List[dict] = []       # execution units (reserved + new)
        new_units: List[dict] = []   # units that still need a target site
        diag_archives: List[dict] = []
        for a in pending:
            arch = a["arch"]
            sha = arch["sha256"]
            size = int(arch["size_bytes"])
            for r in a["reserved"]:
                units.append({"archive_id": arch["archive_id"], "shot_id": arch["shot_id"],
                              "sha256": sha, "size_bytes": size, "target": r,
                              "reserved": True, "cost_bytes": 0})
            if a["needed"] <= 0:
                continue
            excluded = set(a["good"]) | set(a["reserved"]) | {draining}
            cands = []
            allowed = json.loads(arch["allowed_sites_json"] or "[]")
            for sid in allowed:
                if sid in excluded:
                    continue
                site = sites.get(sid)
                if not site:
                    continue
                reachable = _isdir(site["root_dir"])
                obj = self._object(sid, sha)
                cost = 0 if obj else size
                cands.append({"site_id": sid, "cost_bytes": cost,
                              "free_bytes": free.get(sid, 0),
                              "status": site["status"], "reachable": reachable,
                              "fits": site["status"] == "active" and reachable
                              and cost <= free.get(sid, 0)})
            diag_archives.append({
                "archive_id": arch["archive_id"], "shot_id": arch["shot_id"],
                "size_bytes": size, "needed": a["needed"],
                "good_sites": a["good"], "candidates": cands})
            for _ in range(a["needed"]):
                new_units.append({"archive_id": arch["archive_id"],
                                  "shot_id": arch["shot_id"], "sha256": sha,
                                  "size_bytes": size, "cands": cands})

        def blocking(reason: str, message: str) -> dict:
            return {"reason": reason, "message": message,
                    "archives": diag_archives,
                    "sites": [{"site_id": s["site_id"], "status": s["status"],
                               "reachable": _isdir(s["root_dir"]),
                               "quota_bytes": int(s["quota_bytes"]),
                               "billed_bytes": self._billed(s["site_id"], usage),
                               "free_bytes": free.get(s["site_id"], 0)}
                              for s in sites.values() if s["status"] != "decommissioned"],
                    "hint": "increase a site's quota_bytes or restore site "
                            "directory access, then advance the decommission again"}

        for u in new_units:
            if not any(c["fits"] for c in u["cands"]):
                return None, blocking(
                    "no_eligible_site",
                    f"archive {u['archive_id']} (shot {u['shot_id']}) has no "
                    f"eligible site with enough free quota in its allow list")

        # Most-constrained first, then largest first.
        new_units.sort(key=lambda u: (sum(1 for c in u["cands"] if c["fits"]),
                                      -u["size_bytes"], u["archive_id"]))
        free_local = dict(free)
        used_pairs = set()
        for a in pending:
            for s in a["good"] + a["reserved"]:
                used_pairs.add((a["arch"]["archive_id"], s))
        assignment: List[Tuple[dict, str, int]] = []
        nodes = [0]
        deadline = time.monotonic() + 5.0

        def forward_ok(idx: int) -> bool:
            for k in range(idx, len(new_units)):
                u = new_units[k]
                ok = False
                for c in u["cands"]:
                    if not c["fits"] and not (
                            c["status"] == "active" and c["reachable"]):
                        continue
                    sid = c["site_id"]
                    if (u["archive_id"], sid) in used_pairs:
                        continue
                    if c["cost_bytes"] <= free_local.get(sid, 0):
                        ok = True
                        break
                if not ok:
                    return False
            return True

        def dfs(idx: int) -> bool:
            nodes[0] += 1
            if nodes[0] > 1_000_000 or time.monotonic() > deadline:
                raise _Blocked(blocking("planner_budget",
                                        "placement search exceeded its budget"))
            if idx >= len(new_units):
                return True
            u = new_units[idx]
            options = []
            for c in u["cands"]:
                sid = c["site_id"]
                if c["status"] != "active" or not c["reachable"]:
                    continue
                if (u["archive_id"], sid) in used_pairs:
                    continue
                if c["cost_bytes"] > free_local.get(sid, 0):
                    continue
                options.append((c["cost_bytes"], free_local[sid] - c["cost_bytes"], sid))
            options.sort()  # free (dedup) first, then tightest fit
            for cost, _, sid in options:
                free_local[sid] -= cost
                used_pairs.add((u["archive_id"], sid))
                assignment.append((u, sid, cost))
                ok = forward_ok(idx + 1) and dfs(idx + 1)
                if ok:
                    return True
                assignment.pop()
                used_pairs.discard((u["archive_id"], sid))
                free_local[sid] += cost
            return False

        if not dfs(0):
            return None, blocking(
                "insufficient_capacity",
                "no global placement lets every affected archive keep two "
                "copies within the allowed sites and remaining quotas")
        for u, sid, cost in assignment:
            units.append({"archive_id": u["archive_id"], "shot_id": u["shot_id"],
                          "sha256": u["sha256"], "size_bytes": u["size_bytes"],
                          "target": sid, "reserved": False, "cost_bytes": cost})
        return units, None

    def _prune_migration_reservations(self, plan: List[dict]) -> None:
        keep = {(u["archive_id"], u["target"]) for u in plan}
        with self.store.transaction(immediate=True):
            rows = self.store.query(
                "SELECT * FROM archive_copies WHERE state='writing' AND origin='migration'")
            for r in rows:
                if (r["archive_id"], r["site_id"]) not in keep:
                    self.store.execute(
                        "DELETE FROM archive_copies WHERE archive_id=? AND site_id=?",
                        (r["archive_id"], r["site_id"]))
                    self._gc_object_locked(r["site_id"], r["sha256"])

    def _release_migration_reservations(self) -> None:
        """Blocked decommissions hold no useless temporary quota."""
        with self.store.transaction(immediate=True):
            rows = self.store.query(
                "SELECT * FROM archive_copies WHERE state='writing' AND origin='migration'")
            for r in rows:
                self.store.execute(
                    "DELETE FROM archive_copies WHERE archive_id=? AND site_id=?",
                    (r["archive_id"], r["site_id"]))
                self._gc_object_locked(r["site_id"], r["sha256"])

    def _ensure_reservations(self, plan: List[dict]) -> None:
        ts = _now()
        with self.store.transaction(immediate=True):
            usage = self._usage()
            for u in plan:
                existing = self.store.query_one(
                    "SELECT * FROM archive_copies WHERE archive_id=? AND site_id=?",
                    (u["archive_id"], u["target"]))
                if existing:
                    continue
                site = self._site(u["target"])
                if not site or site["status"] != "active":
                    raise ArchiveError(409, "site_unavailable",
                                       f"target site {u['target']} is not receiving")
                obj = self._object(u["target"], u["sha256"])
                cost = 0 if obj else u["size_bytes"]
                free = int(site["quota_bytes"]) - self._billed(u["target"], usage)
                if cost > free:
                    raise ArchiveError(409, "quota_race",
                                       f"site {u['target']} ran out of quota while "
                                       f"reserving; re-planning")
                self.store.execute(
                    "INSERT INTO archive_copies(archive_id,site_id,sha256,size_bytes,"
                    "state,origin,created_at,updated_at) "
                    "VALUES(?,?,?,?,'writing','migration',?,?)",
                    (u["archive_id"], u["target"], u["sha256"], u["size_bytes"], ts, ts))
                self.store.execute(
                    "INSERT OR IGNORE INTO site_objects(site_id,sha256,size_bytes,state,"
                    "created_at,updated_at) VALUES(?,?,?,'writing',?,?)",
                    (u["target"], u["sha256"], u["size_bytes"], ts, ts))
                usage.setdefault(u["target"], {"used": 0, "reserved": 0, "objects": 0})
                usage[u["target"]]["reserved"] = int(usage[u["target"]].get("reserved") or 0) + cost

    # -- execution --------------------------------------------------------

    def _execute_unit(self, draining: str, unit: dict) -> None:
        arch_id = unit["archive_id"]
        sha = unit["sha256"]
        size = int(unit["size_bytes"])
        target = unit["target"]
        tsite = self._site(target)
        if not tsite or tsite["status"] != "active" or not _isdir(tsite["root_dir"]):
            raise _Blocked({"reason": "target_unreachable",
                            "message": f"target site {target} is unreachable",
                            "archive_id": arch_id, "target": target,
                            "hint": "restore the site directory and advance again"})
        lock = self._lock_for(f"obj:{target}:{sha}")
        with lock:
            obj = self._object(target, sha)
            final = _object_path(tsite["root_dir"], sha)
            intact = bool(obj and obj["state"] == "present" and os.path.isfile(final)
                          and _hash_file(final, size) == sha)
            if intact:
                with self.store.transaction(immediate=True):
                    self.store.execute(
                        "UPDATE archive_copies SET state='verified', updated_at=? "
                        "WHERE archive_id=? AND site_id=?", (_now(), arch_id, target))
            else:
                sources = self._source_copies(arch_id, draining)
                tmp = os.path.join(_tmp_dir(tsite["root_dir"]),
                                   f"{sha}.{new_id('tmp')[4:]}.part")
                os.makedirs(_tmp_dir(tsite["root_dir"]), exist_ok=True)
                ok = False
                try:
                    for src in sources:
                        ssite = self._site(src["site_id"])
                        if not ssite or not _isdir(ssite["root_dir"]):
                            continue
                        spath = _object_path(ssite["root_dir"], sha)
                        if not os.path.isfile(spath):
                            self._lose_copy({"archive_id": arch_id}, src, "missing")
                            continue
                        try:
                            digest = _copy_and_hash(spath, tmp, size)
                        except OSError:
                            continue
                        if digest == sha:
                            ok = True
                            break
                        self._lose_copy({"archive_id": arch_id}, src, "corrupt")
                    if not ok:
                        raise _Blocked({
                            "reason": "no_intact_source",
                            "message": f"no intact source copy remains for archive "
                                       f"{arch_id} (shot {unit['shot_id']})",
                            "archive_id": arch_id,
                            "hint": "restore access to a site holding a good copy "
                                    "and advance again"})
                    os.makedirs(_objects_dir(tsite["root_dir"]), exist_ok=True)
                    os.replace(tmp, final)
                finally:
                    _unlink_quiet(tmp)
                ts = _now()
                with self.store.transaction(immediate=True):
                    self.store.execute(
                        "INSERT INTO site_objects(site_id,sha256,size_bytes,state,"
                        "created_at,updated_at) VALUES(?,?,?,'present',?,?) "
                        "ON CONFLICT(site_id,sha256) DO UPDATE SET state='present', "
                        "size_bytes=excluded.size_bytes, updated_at=excluded.updated_at",
                        (target, sha, size, ts, ts))
                    self.store.execute(
                        "UPDATE archive_copies SET state='verified', updated_at=? "
                        "WHERE archive_id=? AND site_id=?", (ts, arch_id, target))
        # The archive may now drop its copy on the draining site.
        with self.store.transaction(immediate=True):
            good = self.store.query_one(
                "SELECT COUNT(*) AS n FROM archive_copies "
                "WHERE archive_id=? AND state='verified' AND site_id<>?",
                (arch_id, draining))
            if good and int(good["n"]) >= 2:
                self.store.execute(
                    "DELETE FROM archive_copies WHERE archive_id=? AND site_id=?",
                    (arch_id, draining))
                self._gc_object_locked(draining, sha)
                arch = self.store.query_one(
                    "SELECT * FROM archives WHERE archive_id=?", (arch_id,))
                if arch and arch["status"] == "storing":
                    self.store.execute(
                        "UPDATE archives SET status='active', updated_at=? "
                        "WHERE archive_id=?", (_now(), arch_id))
        self.store.log_event("decommission_step", arch_id,
                             {"target": target, "size_bytes": size})

    def _source_copies(self, arch_id: str, draining: str) -> List[dict]:
        copies = [c for c in self._copies_of(arch_id) if c["state"] == "verified"]
        # Draining site first (it is going away), then the rest by site id.
        copies.sort(key=lambda c: (0 if c["site_id"] == draining else 1, c["site_id"]))
        return copies

    def _finalize(self, draining: str) -> None:
        """All affected archives must be retrievable from two remaining sites."""
        affected_archs = []
        for arch in self.store.query("SELECT * FROM archives"):
            copies = self._copies_of(arch["archive_id"])
            if any(c["site_id"] == draining and c["state"] == "verified" for c in copies):
                affected_archs.append(arch)
        sites = {s["site_id"]: s for s in self._sites()}
        for arch in affected_archs:
            sha = arch["sha256"]
            size = int(arch["size_bytes"])
            good = 0
            for c in self._copies_of(arch["archive_id"]):
                if c["site_id"] == draining or c["state"] != "verified":
                    continue
                site = sites.get(c["site_id"])
                if not site or not _isdir(site["root_dir"]):
                    continue
                path = _object_path(site["root_dir"], sha)
                if os.path.isfile(path) and _hash_file(path, size) == sha:
                    good += 1
                else:
                    self._lose_copy(arch, c, "corrupt")
            if good < 2:
                raise _NotReady(arch["archive_id"])
        ts = _now()
        with self.store.transaction(immediate=True):
            self.store.execute("DELETE FROM archive_copies WHERE site_id=?", (draining,))
            objs = self.store.query(
                "SELECT * FROM site_objects WHERE site_id=?", (draining,))
            for o in objs:
                self.store.execute(
                    "DELETE FROM site_objects WHERE site_id=? AND sha256=?",
                    (draining, o["sha256"]))
            self.store.execute(
                "UPDATE archive_sites SET status='decommissioned', updated_at=? "
                "WHERE site_id=?", (ts, draining))
            row = self._dec_row()
            summary = {"affected_archives": len(affected_archs),
                       "units_done": int(row["units_done"]) if row else 0,
                       "finished_at": tu.isoformat(ts)}
            self.store.execute(
                "UPDATE decommission SET state='done', detail_json=?, updated_at=? WHERE id=1",
                (json.dumps({"summary": summary}, ensure_ascii=False), ts))
        # Files are removed after the DB commit; the directory itself is left
        # for the archivist to pull ("撤站显示完成后即可移走原站目录").
        site = self._site(draining)
        if site:
            for o in objs:
                _unlink_quiet(_object_path(site["root_dir"], o["sha256"]))
            for sub in (_objects_dir(site["root_dir"]), _tmp_dir(site["root_dir"])):
                try:
                    if _isdir(sub) and not os.listdir(sub):
                        os.rmdir(sub)
                except OSError:
                    pass
        self.store.log_event("decommission_done", draining, summary)

    def _set_dec_state(self, state: str, detail: dict) -> None:
        with self.store.transaction(immediate=True):
            self.store.execute(
                "UPDATE decommission SET state=?, detail_json=?, updated_at=? WHERE id=1",
                (state, json.dumps(detail, ensure_ascii=False), _now()))

    def advance(self, site_id: Optional[str] = None, steps: int = 1) -> dict:
        row = self._dec_row()
        if not row:
            raise ArchiveError(404, "no_active_decommission",
                               "no site decommission has been started")
        if site_id and row["site_id"] != site_id:
            raise ArchiveError(409, "decommission_mismatch",
                               f"active decommission is for site {row['site_id']}")
        if row["state"] == "done":
            return self.decommission_status()
        lock = self._lock_for("decommission")
        with lock:
            remaining = max(0, int(steps))
            draining = row["site_id"]
            for _ in range(10000):
                pending, _affected = self._compute_pending(draining)
                if not pending:
                    try:
                        self._finalize(draining)
                    except _NotReady:
                        continue  # a copy went bad; re-plan
                    break
                plan, diag = self._plan_migration(draining, pending)
                if plan is None:
                    self._release_migration_reservations()
                    self._set_dec_state("blocked", {"blocking": diag})
                    break
                self._set_dec_state("migrating", {})
                self._prune_migration_reservations(plan)
                try:
                    self._ensure_reservations(plan)
                except ArchiveError:
                    plan, diag = self._plan_migration(draining, pending)
                    if plan is None:
                        self._release_migration_reservations()
                        self._set_dec_state("blocked", {"blocking": diag})
                        break
                    self._prune_migration_reservations(plan)
                    try:
                        self._ensure_reservations(plan)
                    except ArchiveError as exc:
                        self._set_dec_state("blocked", {"blocking": {
                            "reason": exc.code, "message": exc.message,
                            "hint": "retry advancing; concurrent archives may "
                                    "have consumed the quota"}})
                        break
                if remaining <= 0:
                    break
                did = 0
                try:
                    for unit in plan:
                        if did >= remaining:
                            break
                        already = self.store.query_one(
                            "SELECT state FROM archive_copies WHERE archive_id=? AND site_id=?",
                            (unit["archive_id"], unit["target"]))
                        if already and already["state"] == "verified":
                            continue
                        self._execute_unit(draining, unit)
                        did += 1
                        self.store.execute(
                            "UPDATE decommission SET units_done=units_done+1, "
                            "updated_at=? WHERE id=1", (_now(),))
                except _Blocked as b:
                    self._set_dec_state("blocked", {"blocking": b.diag})
                    break
                remaining -= did
                if did == 0:
                    break
            return self.decommission_status()

    # ------------------------------------------------------------------
    # summaries
    # ------------------------------------------------------------------
    def summary(self) -> dict:
        rows = self.store.query("SELECT status, COUNT(*) AS n FROM archives GROUP BY status")
        counts = {r["status"]: int(r["n"]) for r in rows}
        dec = self._dec_row()
        return {
            "archive_count": sum(counts.values()),
            "active": counts.get("active", 0),
            "storing": counts.get("storing", 0),
            "site_count": len(self._sites()),
            "decommission": ({"site_id": dec["site_id"], "state": dec["state"]}
                             if dec and dec["state"] != "done" else None),
        }

    def heal_copy(self, key: str, site_id: str, data: bytes) -> dict:
        """Restore a verified object/copy on a site after on-disk damage.

        Used by operators (and the recovery tests) when a previously good site
        object has been corrupted or removed underneath the service.  The
        supplied bytes must match the archive digest; the object is written
        atomically and the logical copy is re-admitted only after verification.
        """
        arch = self._archive_by_key(key)
        if not arch:
            raise ArchiveError(404, "archive_not_found", f"unknown archive {key}")
        site = self._site(site_id)
        if not site:
            raise ArchiveError(404, "site_not_found", f"unknown site {site_id}")
        if not _isdir(site["root_dir"]):
            raise ArchiveError(409, "site_unreachable",
                               f"site {site_id} directory is not reachable")
        if hashlib.sha256(data).hexdigest() != arch["sha256"] or \
                len(data) != int(arch["size_bytes"]):
            raise ArchiveError(422, "checksum_mismatch",
                               "healing bytes do not match the archive digest")
        sha = arch["sha256"]
        size = int(arch["size_bytes"])
        os.makedirs(_objects_dir(site["root_dir"]), exist_ok=True)
        os.makedirs(_tmp_dir(site["root_dir"]), exist_ok=True)
        final = _object_path(site["root_dir"], sha)
        if not (os.path.isfile(final) and _hash_file(final, size) == sha):
            tmp = os.path.join(_tmp_dir(site["root_dir"]),
                               f"{sha}.{new_id('tmp')[4:]}.part")
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, final)
        ts = _now()
        with self.store.transaction(immediate=True):
            self.store.execute(
                "INSERT OR IGNORE INTO site_objects(site_id,sha256,size_bytes,"
                "state,created_at,updated_at) VALUES(?,?,?,'present',?,?)",
                (site_id, sha, size, ts, ts))
            self.store.execute(
                "UPDATE site_objects SET state='present',updated_at=? "
                "WHERE site_id=? AND sha256=?", (ts, site_id, sha))
            self.store.execute(
                "INSERT OR IGNORE INTO archive_copies(archive_id,site_id,sha256,"
                "size_bytes,state,origin,created_at,updated_at) "
                "VALUES(?,?,?,?,'verified','upload',?,?)",
                (arch["archive_id"], site_id, sha, size, ts, ts))
            self.store.execute(
                "UPDATE archive_copies SET state='verified',updated_at=? "
                "WHERE archive_id=? AND site_id=?",
                (ts, arch["archive_id"], site_id))
        self.store.log_event("archive_copy_healed", arch["archive_id"],
                             {"site_id": site_id})
        return self.archive_view(arch["archive_id"])
