"""Independently restartable local data-product worker.

The worker is a separate process (or a long-running loop) that talks to the
center over ordinary synchronous JSON/HTTP calls.  It keeps its own durable
state under ``--state-dir`` so it can be killed and restarted at any point:

1. ``claim`` one queued product request (the center atomically leases it);
2. fetch every input's raw frame and its explicitly chosen calibration frame
   from the archive service, each byte hash-verified against the archive
   digest — a corrupt/unverifiable frame fails the attempt, never produces a
   wrong success;
3. run the frozen recipe revision deterministically
   (:mod:`observatory.recipes`) so identical inputs always yield identical
   bytes;
4. stream the product back to the center, which re-verifies digest/size and
   atomically commits it.  A crash before commit leaves nothing downloadable
   and the request becomes claimable again after the lease expires.

Every invocation opens the same ``--state-dir`` SQLite file, making the entry
independently restartable.  A persisted ``link offline`` switch (or
``WORKER_LINK=offline``) simulates a disconnected worker.
"""
from __future__ import annotations

import hashlib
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

from . import recipes as R
from .calibration import canonical_json

WORKER_SCHEMA = """
CREATE TABLE IF NOT EXISTS worker_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS worker_runs (
    run_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    attempt_no INTEGER,
    state TEXT NOT NULL,
    product_sha256 TEXT,
    product_size INTEGER,
    error_code TEXT,
    error_message TEXT,
    started_at REAL NOT NULL,
    finished_at REAL,
    detail_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_worker_runs_req ON worker_runs(request_id);
"""


class WorkerLinkOffline(Exception):
    """Raised locally when the simulated worker link is down."""


class WorkerRemoteError(Exception):
    def __init__(self, status: int, code: str, message: str,
                 details: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}


class ProductWorker:
    """Durable local worker state + synchronous center client."""

    def __init__(self, state_dir: str | os.PathLike[str],
                 center_base: Optional[str] = None,
                 worker_id: Optional[str] = None):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.state_dir / "product-worker.sqlite3"
        self.conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(WORKER_SCHEMA)
        if center_base:
            self.meta_set("center_base", center_base.rstrip("/"))
        if worker_id:
            self.meta_set("worker_id", worker_id)

    def close(self) -> None:
        self.conn.close()

    # -- meta / link -----------------------------------------------------
    def meta_get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = self.conn.execute(
            "SELECT v FROM worker_meta WHERE k=?", (key,)).fetchone()
        return row["v"] if row else default

    def meta_set(self, key: str, value: Any) -> None:
        self.conn.execute(
            "INSERT INTO worker_meta(k,v) VALUES(?,?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (key, str(value)))
        self.conn.commit()

    @property
    def worker_id(self) -> str:
        wid = self.meta_get("worker_id")
        if not wid:
            wid = f"worker-{uuid.uuid4().hex[:10]}"
            self.meta_set("worker_id", wid)
        return wid

    @property
    def center_base(self) -> str:
        base = self.meta_get("center_base", "")
        if not base:
            raise WorkerRemoteError(0, "center_not_configured",
                                    "center base URL is not configured")
        return base

    def env_link_offline(self) -> bool:
        return os.environ.get("WORKER_LINK", "").strip().lower() in {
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

    # -- HTTP ------------------------------------------------------------
    def _request(self, method: str, path: str, body: Optional[dict] = None,
                 timeout: float = 30.0) -> Any:
        if not self.link_up():
            raise WorkerLinkOffline(
                f"simulated worker link is down (WORKER_LINK="
                f"{os.environ.get('WORKER_LINK', '')!r})")
        url = self.center_base + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, method=method,
                                     headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
                err = payload.get("error", payload)
                raise WorkerRemoteError(exc.code, err.get("code", "http_error"),
                                        err.get("message", raw[:300]),
                                        err.get("details"))
            except (json.JSONDecodeError, AttributeError):
                raise WorkerRemoteError(exc.code, "http_error", raw[:300])
        except urllib.error.URLError as exc:
            raise WorkerRemoteError(0, "center_unreachable", str(exc.reason))

    def _download(self, path: str, timeout: float = 60.0) -> bytes:
        if not self.link_up():
            raise WorkerLinkOffline("simulated worker link is down")
        url = self.center_base + path
        req = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
                err = payload.get("error", payload)
                raise WorkerRemoteError(exc.code, err.get("code", "http_error"),
                                        err.get("message", raw[:300]),
                                        err.get("details"))
            except (json.JSONDecodeError, AttributeError):
                raise WorkerRemoteError(exc.code, "http_error", raw[:300])
        except urllib.error.URLError as exc:
            raise WorkerRemoteError(0, "center_unreachable", str(exc.reason))

    def _upload_product(self, request_id: str, data: bytes,
                        sha256: str) -> Any:
        if not self.link_up():
            raise WorkerLinkOffline("simulated worker link is down")
        url = (self.center_base + f"/api/calibration/requests/{request_id}"
               f"/product?worker_id={urllib.parse.quote(self.worker_id)}"
               f"&sha256={sha256}&size={len(data)}")
        req = urllib.request.Request(
            url, data=data, method="POST",
            headers={"Content-Type": "application/octet-stream"})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
                err = payload.get("error", payload)
                raise WorkerRemoteError(exc.code, err.get("code", "http_error"),
                                        err.get("message", raw[:300]),
                                        err.get("details"))
            except (json.JSONDecodeError, AttributeError):
                raise WorkerRemoteError(exc.code, "http_error", raw[:300])
        except urllib.error.URLError as exc:
            raise WorkerRemoteError(0, "center_unreachable", str(exc.reason))

    # -- worker operations -----------------------------------------------
    def health(self) -> dict:
        return self._request("GET", "/health")

    def claim(self) -> Optional[dict]:
        res = self._request(
            "POST", "/api/calibration/worker/claim",
            {"worker_id": self.worker_id})
        if not res or not res.get("request"):
            return None
        return res["request"]

    def _fetch_verified_frame(self, shot_id: str,
                              expected_sha: str) -> bytes:
        data = self._download(f"/api/shots/{shot_id}/archive/content")
        got = hashlib.sha256(data).hexdigest()
        if got != expected_sha:
            raise WorkerRemoteError(
                410, "frame_verification_failed",
                f"downloaded frame for {shot_id} hashes to {got}, expected "
                f"{expected_sha}")
        return data

    def process_once(self) -> Optional[dict]:
        """Claim and process one request; None when the queue is empty."""
        claimed = self.claim()
        if claimed is None:
            return None
        request_id = claimed["request_id"]
        attempt_no = claimed["attempts"]
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        started = time.time()
        self.conn.execute(
            "INSERT INTO worker_runs(run_id,request_id,attempt_no,state,"
            "started_at,detail_json) VALUES(?,?,?, 'running', ?,?)",
            (run_id, request_id, attempt_no, started,
             canonical_json({"worker_id": self.worker_id})))
        self.conn.commit()
        try:
            product = self._process_claimed(claimed)
            self.conn.execute(
                "UPDATE worker_runs SET state='succeeded',product_sha256=?,"
                "product_size=?,finished_at=?,detail_json=? WHERE run_id=?",
                (product["sha256"], product["size"], time.time(),
                 canonical_json(product), run_id))
            self.conn.commit()
            return {"run_id": run_id, "request_id": request_id,
                    "state": "succeeded", **product}
        except (WorkerRemoteError, WorkerLinkOffline, R.RecipeError) as exc:
            code = getattr(exc, "code", "link_offline")
            message = str(exc)
            self._report_failure(request_id, code, message)
            self.conn.execute(
                "UPDATE worker_runs SET state='failed',error_code=?,"
                "error_message=?,finished_at=? WHERE run_id=?",
                (code, message, time.time(), run_id))
            self.conn.commit()
            return {"run_id": run_id, "request_id": request_id,
                    "state": "failed", "error_code": code,
                    "error_message": message}

    def _process_claimed(self, claimed: dict) -> Dict[str, Any]:
        request_id = claimed["request_id"]
        recipe = claimed["frozen"]["recipe"]
        kind = recipe["kind"]
        params = recipe.get("params", {})
        # Validate before touching any bytes.
        R.validate_recipe(kind, params)

        frames: List[Dict[str, Any]] = []
        for item in claimed["inputs"]:
            raw_meta = self._request(
                "GET", f"/api/shots/{item['raw_shot_id']}/archive")
            raw_sha = raw_meta["archive"]["sha256"]
            raw_bytes = self._fetch_verified_frame(
                item["raw_shot_id"], raw_sha)
            cal_shot_id = item["cal_shot_id"]
            cal_meta = self._request(
                "GET", f"/api/shots/{cal_shot_id}/archive")
            cal_sha = cal_meta["archive"]["sha256"]
            cal_bytes = self._fetch_verified_frame(cal_shot_id, cal_sha)
            frames.append({
                "seq": item["seq"],
                "raw_shot_id": item["raw_shot_id"],
                "cal_frame_id": item["cal_frame_id"],
                "cal_revision": item["cal_revision"],
                "raw_bytes": raw_bytes, "cal_bytes": cal_bytes,
            })

        data = R.run_recipe(kind, params, frames)
        sha, size = R.product_digest(data)
        self._upload_product(request_id, data, sha)
        return {"sha256": sha, "size": size,
                "product_id": request_id, "frame_count": len(frames)}

    def _report_failure(self, request_id: str, code: str, message: str) -> None:
        try:
            self._request(
                "POST", f"/api/calibration/requests/{request_id}/fail",
                {"worker_id": self.worker_id,
                 "error_code": code, "message": message})
        except WorkerRemoteError:
            # The center will time out the lease and requeue; do not mask the
            # original failure.
            pass

    def run_loop(self, max_jobs: Optional[int] = None,
                 idle_sleep: float = 0.3, max_seconds: Optional[float] = None,
                 heartbeat: bool = False) -> dict:
        """Process queued jobs until the queue drains or a limit is reached."""
        done = 0
        results: List[dict] = []
        deadline = time.time() + max_seconds if max_seconds else None
        while True:
            if max_jobs is not None and done >= max_jobs:
                break
            if deadline is not None and time.time() >= deadline:
                break
            res = self.process_once()
            if res is None:
                if max_jobs is not None or max_seconds is not None:
                    # In bounded mode an empty queue ends the loop.
                    break
                time.sleep(idle_sleep)
                continue
            results.append(res)
            done += 1
        return {"processed": done, "results": results,
                "worker_id": self.worker_id}

    def list_runs(self) -> List[dict]:
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM worker_runs ORDER BY started_at DESC").fetchall()]

    def status(self) -> dict:
        runs = self.conn.execute(
            "SELECT state, COUNT(*) AS n FROM worker_runs GROUP BY state"
        ).fetchall()
        return {
            "worker_id": self.worker_id,
            "center_base": self.meta_get("center_base", ""),
            "link": "online" if self.link_up() else "offline",
            "db_path": str(self.db_path),
            "runs": {r["state"]: int(r["n"]) for r in runs},
        }
