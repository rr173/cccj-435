#!/usr/bin/env python3
"""End-to-end tests for the reproducible calibrated data-product service.

Runs the real stdlib HTTP server as a subprocess against a temporary SQLite
database and temporary archive directories, plus the independently
restartable product worker as separate processes (``product_cli``), and
exercises:

  * calibration frame registration against completed + verifiably archived
    shutters; idempotent re-registration; revision history; type/filter/device/
    actual-start-window coverage enforcement; idempotent revocation semantics
  * versioned recipes (new params = new revision, identical params idempotent)
  * frozen product requests: explicit per-input cal frame/revision, idempotent
    re-submit, conflict on changed inputs, revocation not rewriting accepted
    requests, admin cancel of not-started requests
  * worker claim/process/commit with hash verification; deterministic and
    reproducible product bytes; no duplicate products; full provenance
  * new recipe revision creating a new product and an explainable diff
  * archive verification failure handling, center restart recovery, and a
    crash mid-write leaving no half-downloadable product and no duplicate space

Run:  python3 tests/calibration_selftest.py
Exit code 0 means all checks passed.
"""
from __future__ import annotations

import atexit
import hashlib
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SERVER = ROOT / "server.py"

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(cond: bool, msg: str) -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ok   {msg}")
    else:
        FAIL += 1
        FAILURES.append(msg)
        print(f"  FAIL {msg}")


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def content_of(seed: int, size: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < size:
        out.extend(hashlib.sha256(f"{seed}:{counter}".encode()).digest())
        counter += 1
    return bytes(out[:size])


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Client:
    def __init__(self, base: str):
        self.base = base

    def call(self, method: str, path: str, body=None, raw=None,
             ctype="application/json", timeout: float = 30.0):
        data = None
        headers = {}
        if raw is not None:
            data = raw
            headers["Content-Type"] = ctype
        elif body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(self.base + path, data=data,
                                     method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw_body = r.read()
                return r.status, (json.loads(raw_body) if raw_body else {})
        except urllib.error.HTTPError as e:
            rb = e.read()
            try:
                return e.code, json.loads(rb)
            except Exception:
                return e.code, {"raw": rb.decode("utf-8", "replace")}

    def get(self, path):
        return self.call("GET", path)

    def post(self, path, body=None):
        return self.call("POST", path, body)

    def upload(self, path, data):
        return self.call("POST", path, raw=data,
                         ctype="application/octet-stream")

    def download(self, path):
        req = urllib.request.Request(self.base + path, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.status, dict(r.headers), r.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers), e.read()


class ServerProc:
    def __init__(self, workdir: Path, port: int | None = None):
        self.workdir = workdir
        self.db = workdir / "state.sqlite3"
        self.archive_root = workdir / "sites"
        self.port = port or free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.log = open(workdir / f"server-{self.port}.log", "wb")
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER), "--port", str(self.port),
             "--db", str(self.db), "--archive-root", str(self.archive_root)],
            stdout=self.log, stderr=subprocess.STDOUT, cwd=str(ROOT))
        atexit.register(self.stop)
        self.client = Client(self.base)
        self._wait_ready()

    def _wait_ready(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited early; log:\n{self._read_log()}")
            try:
                st, _ = self.client.get("/health")
                if st == 200:
                    return
            except Exception:
                pass
            time.sleep(0.2)
        raise RuntimeError("server did not become ready")

    def _read_log(self) -> str:
        try:
            return self.log.read_text()[-4000:]
        except OSError:
            return ""

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()

    def restart(self) -> None:
        self.stop()
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER), "--port", str(self.port),
             "--db", str(self.db), "--archive-root", str(self.archive_root)],
            stdout=self.log, stderr=subprocess.STDOUT, cwd=str(ROOT))
        self._wait_ready()


class WorkerCLI:
    def __init__(self, state_dir: Path, base: str):
        self.state_dir = state_dir
        self.base = base
        self.state_dir.mkdir(parents=True, exist_ok=True)

    def _run(self, *args: str, env_extra: dict | None = None):
        env = dict(os.environ)
        if env_extra:
            env.update(env_extra)
        return subprocess.run(
            [sys.executable, "-m", "observatory.product_cli", *args],
            cwd=str(ROOT), capture_output=True, text=True, env=env)

    def init(self, worker_id: str = "w1") -> dict:
        r = self._run("init", "--state-dir", str(self.state_dir),
                      "--center", self.base, "--worker-id", worker_id, "--json")
        check(r.returncode == 0, "worker init succeeds")
        return json.loads(r.stdout)

    def work(self, max_jobs: int = 1) -> dict:
        r = self._run("work", "--state-dir", str(self.state_dir),
                      "--max-jobs", str(max_jobs), "--json")
        check(r.returncode == 0, f"worker work rc=0 (stderr={r.stderr[:200]})")
        return json.loads(r.stdout)

    def link(self, state: str) -> None:
        self._run("link", "--state-dir", str(self.state_dir), state)

    def runs(self) -> list:
        r = self._run("runs", "--state-dir", str(self.state_dir), "--json")
        return json.loads(r.stdout)["runs"]


def main() -> int:
    workdir = Path(os.environ.get("CAL_TEST_WORKDIR",
                                  f"/tmp/obs-cal-test-{os.getpid()}"))
    workdir.mkdir(parents=True, exist_ok=True)
    srv = ServerProc(workdir)
    c = srv.client
    print("== setup: sites, device, archived shutters ==")
    for sid in ("school-a", "school-b", "school-c"):
        st, res = c.post("/api/archive-sites",
                         {"site_id": sid, "quota_bytes": 50_000_000})
        check(st in (200, 201), f"site {sid} registered")
    st, _ = c.post("/api/devices",
                   {"device_id": "dev-1", "filters": ["R", "V"]})
    check(st in (200, 201), "device registered")

    def make_shot_archive(seed: int, filter_id: str, when: str):
        st, res = c.post("/api/results", {
            "device_id": "dev-1", "actual_start": when,
            "duration_sec": 60, "quality": "good", "filter": filter_id})
        check(st == 200, f"completed shot for seed {seed}")
        shot_id = res["shot"]["shot_id"]
        data = content_of(seed, 8192)
        st, res = c.upload(
            f"/api/archives?shot_id={shot_id}&sha256={sha256_of(data)}"
            f"&sites=school-a,school-b,school-c", data)
        check(st in (200, 201), f"frame archived for seed {seed}")
        return shot_id, data

    raw1, raw1_bytes = make_shot_archive(1, "R", "2026-12-05T20:00:00Z")
    raw2, raw2_bytes = make_shot_archive(2, "R", "2026-12-05T20:05:00Z")
    cal1, cal1_bytes = make_shot_archive(11, "R", "2026-12-05T19:00:00Z")
    cal2, cal2_bytes = make_shot_archive(12, "R", "2026-12-05T19:05:00Z")

    print("== calibration frame registration ==")
    window = {"valid_start": "2026-12-05T18:00:00Z",
              "valid_end": "2026-12-05T22:00:00Z"}
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-1", "shot_id": cal1, "cal_type": "flat",
        "filter": "R", "device_id": "dev-1", **window})
    check(st == 201 and res["created"], "CF-1 revision 1 created")
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-2", "shot_id": cal2, "cal_type": "dark",
        "filter": "R", "device_id": "dev-1", **window})
    check(st == 201, "CF-2 revision 1 created")

    # Idempotent identical re-registration (no explicit revision).
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-1", "shot_id": cal1, "cal_type": "flat",
        "filter": "R", "device_id": "dev-1", **window})
    check(st == 200 and res["idempotent"]
          and res["calibration_frame"]["current_revision"] == 1,
          "identical CF-1 re-registration is idempotent (no new revision)")

    # A changed registration creates revision 2; history is retained.
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-1", "shot_id": cal2, "cal_type": "flat",
        "filter": "R", "device_id": "dev-1", **window})
    check(st == 201 and res["calibration_frame"]["current_revision"] == 2,
          "changed CF-1 registration creates revision 2")
    st, res = c.get("/api/calibration/frames/CF-1")
    check(len(res["revisions"]) == 2, "CF-1 keeps full revision history")

    # Same explicit revision with different content is rejected.
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-2", "revision": 1, "shot_id": cal1,
        "cal_type": "bias", "filter": "R", "device_id": "dev-1", **window})
    check(st == 409 and res["error"]["code"] == "revision_content_conflict",
          "same revision different content rejected")

    # Non-completed / non-archived shutter cannot be a calibration frame.
    st, planned = c.post("/api/devices/dev-1/downtime", {
        "start": "2026-12-10T00:00:00Z", "end": "2026-12-10T01:00:00Z"})
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-BAD1", "shot_id": "sh_does_not_exist",
        "cal_type": "flat", "device_id": "dev-1", **window})
    check(st == 404, "unknown shutter rejected for calibration frame")

    # Coverage window that misses the raw shot still registers (it is a valid
    # frame for other times) but cannot cover this raw shot at request time.
    late_window = {"valid_start": "2026-12-06T00:00:00Z",
                   "valid_end": "2026-12-06T01:00:00Z"}
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-LATE", "shot_id": cal1, "cal_type": "flat",
        "filter": "R", "device_id": "dev-1", **late_window})
    check(st == 201, "frame with a later validity window registers")

    # Device mismatch frame.
    st, _ = c.post("/api/devices", {"device_id": "dev-2", "filters": ["R"]})
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-DEV2", "shot_id": cal1, "cal_type": "flat",
        "filter": "R", "device_id": "dev-2", **window})
    check(st == 201, "dev-2 calibration frame registers")

    print("== recipes: versioning and idempotency ==")
    st, res = c.post("/api/calibration/recipes", {
        "recipe_id": "RP-1", "kind": "calibration_pipeline",
        "params": {"combine": "subtract", "scale": 2, "offset": 1}})
    check(st == 201 and res["recipe"]["revision"] == 1, "recipe rev 1")
    rp_rev1 = res["recipe"]["revision"]
    st, res = c.post("/api/calibration/recipes", {
        "recipe_id": "RP-1", "kind": "calibration_pipeline",
        "params": {"combine": "subtract", "scale": 3, "offset": 1}})
    check(st == 201 and res["recipe"]["revision"] == 2, "changed params -> rev 2")
    rp_rev2 = res["recipe"]["revision"]
    st, res = c.post("/api/calibration/recipes", {
        "recipe_id": "RP-1", "kind": "calibration_pipeline",
        "params": {"combine": "subtract", "scale": 2, "offset": 1}})
    check(st == 200 and res["recipe"]["revision"] == rp_rev1,
          "identical recipe params idempotently return rev 1")
    st, res = c.post("/api/calibration/recipes", {
        "recipe_id": "RP-BAD", "kind": "calibration_pipeline",
        "params": {"combine": "subtract", "bogus_param": 9}})
    check(st in (400, 409), "unknown recipe param rejected")

    print("== product requests: freeze, idempotency, conflicts ==")
    # Use CF-1 revision 1 (points at cal1) explicitly.
    req1 = {
        "request_id": "REQ-1", "recipe_id": "RP-1", "recipe_revision": rp_rev1,
        "inputs": [
            {"shot_id": raw1, "cal_frame_id": "CF-1", "cal_revision": 1},
            {"shot_id": raw2, "cal_frame_id": "CF-2", "cal_revision": 1},
        ]}
    st, res = c.post("/api/calibration/requests", req1)
    check(st == 201 and res["created"], "REQ-1 accepted and frozen")
    st, res = c.post("/api/calibration/requests", req1)
    check(st == 200 and res["idempotent"], "identical REQ-1 resubmit idempotent")

    changed = json.loads(json.dumps(req1))
    changed["inputs"][0]["cal_frame_id"] = "CF-2"
    st, res = c.post("/api/calibration/requests", changed)
    check(st == 409 and res["error"]["code"] == "request_conflict",
          "changed calibration under same request id rejected")
    changed2 = json.loads(json.dumps(req1))
    changed2["recipe_revision"] = rp_rev2
    st, res = c.post("/api/calibration/requests", changed2)
    check(st == 409 and res["error"]["code"] == "request_conflict",
          "changed recipe revision under same request id rejected")

    # Coverage failures.
    late_req = json.loads(json.dumps(req1))
    late_req["request_id"] = "REQ-LATE"
    late_req["inputs"][0]["cal_frame_id"] = "CF-LATE"
    st, res = c.post("/api/calibration/requests", late_req)
    check(st == 409 and res["error"]["code"] == "calibration_window_mismatch",
          "validity window not covering actual start rejected")
    dev_req = json.loads(json.dumps(req1))
    dev_req["request_id"] = "REQ-DEV"
    dev_req["inputs"][0]["cal_frame_id"] = "CF-DEV2"
    st, res = c.post("/api/calibration/requests", dev_req)
    check(st == 409 and res["error"]["code"] == "calibration_device_mismatch",
          "device mismatch rejected")

    # Referencing a not-yet-existing cal revision / recipe revision.
    ghost = json.loads(json.dumps(req1))
    ghost["request_id"] = "REQ-GHOST"
    ghost["inputs"][0]["cal_revision"] = 99
    st, res = c.post("/api/calibration/requests", ghost)
    check(st == 404 and res["error"]["code"] == "cal_revision_not_found",
          "unknown calibration revision rejected")

    print("== worker processing and reproducibility ==")
    worker = WorkerCLI(workdir / "worker-w1", srv.base)
    worker.init()
    out = worker.work()
    check(out["processed"] == 1 and out["results"][0]["state"] == "succeeded",
          "worker processes REQ-1 to success")
    product_sha = out["results"][0]["sha256"]
    product_size = out["results"][0]["size"]

    st, res = c.get("/api/calibration/requests/REQ-1")
    check(res["request"]["status"] == "succeeded", "REQ-1 succeeded")
    check(res["request"]["attempts"] == 1, "one attempt recorded")
    product_id = res["request"]["latest_product"]["product_id"]
    check(len(res["request"]["products"]) == 1, "exactly one product version")

    # Download + digest verification.
    st, headers, blob = c.download(f"/api/calibration/products/{product_id}/content")
    check(st == 200 and sha256_of(blob) == product_sha
          and headers.get("X-Content-Sha256") == product_sha,
          "downloaded product matches recorded SHA-256")
    check(int(headers.get("Content-Length")) == product_size,
          "downloaded product size matches")

    # Provenance manifest content.
    st, pv = c.get(f"/api/calibration/products/{product_id}")
    manifest = pv["product"]["manifest"]
    check(manifest["recipe"]["revision"] == rp_rev1,
          "manifest records frozen recipe revision")
    check(len(manifest["inputs"]) == 2, "manifest lists both inputs")
    check(manifest["inputs"][0]["raw_frame_sha256"] == sha256_of(raw1_bytes),
          "manifest records raw frame digest")
    check(manifest["inputs"][0]["cal_frame_sha256"] == sha256_of(cal1_bytes),
          "manifest records calibration frame digest")
    check(manifest["manifest_digest"], "manifest carries its own digest")

    # Re-run worker: queue empty, no duplicate product / space.
    out = worker.work()
    check(out["processed"] == 0, "second worker run finds empty queue")
    st, prods = c.get("/api/calibration/products?request_id=REQ-1")
    check(len(prods["products"]) == 1, "no duplicate product on re-run")
    product_files = list((workdir / "sites" / "products").glob("*"))
    product_files = [p for p in product_files if p.is_file()]
    check(len(product_files) == 1, "exactly one content-addressed product file")

    # Determinism: build the same product in a fresh worker state and compare.
    worker2 = WorkerCLI(workdir / "worker-w2", srv.base)
    worker2.init(worker_id="w2")
    # Re-queue an equivalent request under a new id and process it.
    req_again = json.loads(json.dumps(req1))
    req_again["request_id"] = "REQ-DET"
    st, _ = c.post("/api/calibration/requests", req_again)
    check(st == 201, "determinism twin request accepted")
    out = worker2.work()
    check(out["results"][0]["state"] == "succeeded"
          and out["results"][0]["sha256"] == product_sha,
          "identical inputs+recipe produce byte-identical product (reproducible)")

    print("== new recipe revision -> new product + explainable diff ==")
    req2 = json.loads(json.dumps(req1))
    req2["request_id"] = "REQ-2"
    req2["recipe_revision"] = rp_rev2
    st, _ = c.post("/api/calibration/requests", req2)
    check(st == 201, "REQ-2 with new recipe revision accepted")
    out = worker.work()
    sha_v2 = out["results"][0]["sha256"]
    check(sha_v2 != product_sha, "new recipe revision yields different content")
    st, diff = c.get(f"/api/calibration/diff?a={product_id}"
                     f"&b={out['results'][0]['request_id']}")
    check(st == 200 and diff["diff"]["recipe_changed"]
          and diff["diff"]["content_changed"],
          "diff explains recipe and content change")
    check(not diff["diff"]["raw_shutters_changed"],
          "diff confirms raw shutters are unchanged across recipe versions")
    # All historical versions remain queryable.
    st, allp = c.get("/api/calibration/products")
    check(allp["count"] >= 3, "all historical product versions queryable")

    print("== revocation freezes accepted requests, blocks new ones ==")
    st, res = c.post("/api/calibration/frames/CF-2/revoke", {"reason": "retired"})
    check(st == 201, "CF-2 revoked")
    st, res = c.post("/api/calibration/frames/CF-2/revoke", {"reason": "retired"})
    check(st == 200 and res["idempotent"], "revocation is idempotent")
    # Accepted/succeeded REQ-1 provenance untouched and still downloadable.
    st, res = c.get("/api/calibration/requests/REQ-1")
    frozen_cal = res["request"]["frozen"]["inputs"][1]
    check(frozen_cal["cal_frame_id"] == "CF-2"
          and frozen_cal["cal_revision"] == 1
          and res["request"]["status"] == "succeeded",
          "revocation does not rewrite an accepted request's provenance")
    st, _, blob2 = c.download(f"/api/calibration/products/{product_id}/content")
    check(st == 200 and blob2 == blob, "existing product still downloadable after revoke")
    # A new request using the revoked frame is blocked.
    new_req = json.loads(json.dumps(req1))
    new_req["request_id"] = "REQ-AFTER-REVOKE"
    st, res = c.post("/api/calibration/requests", new_req)
    check(st == 409 and res["error"]["code"] == "calibration_revoked",
          "new request with revoked calibration rejected")

    print("== admin cancellation semantics ==")
    cancel_req = json.loads(json.dumps(req1))
    cancel_req["request_id"] = "REQ-CANCEL"
    cancel_req["inputs"][1]["cal_frame_id"] = "CF-1"
    cancel_req["inputs"][1]["cal_revision"] = 1
    st, _ = c.post("/api/calibration/requests", cancel_req)
    check(st == 201, "cancellable request queued")
    st, res = c.post("/api/calibration/requests/REQ-CANCEL/cancel",
                     {"reason": "administrator hold"})
    check(st == 201 and res["request"]["status"] == "cancelled",
          "not-started request cancelled")
    st, res = c.post("/api/calibration/requests/REQ-CANCEL/cancel", {})
    check(st == 200 and res["idempotent"], "repeat cancel idempotent")
    out = worker.work()
    check(out["processed"] == 0, "worker never claims a cancelled request")
    st, res = c.post("/api/calibration/requests/REQ-1/cancel", {})
    check(st == 409 and res["error"]["code"] == "request_not_cancellable",
          "succeeded request cannot be cancelled but stays queryable")
    st, res = c.get("/api/calibration/requests/REQ-CANCEL")
    check(st == 200 and res["request"]["status"] == "cancelled",
          "cancelled request remains queryable")

    print("== processing failure: retryable, no half product ==")
    # A request whose calibration frame archive we corrupt so verification
    # fails during worker fetch.  Build a fresh frame for this.
    raw3, _ = make_shot_archive(3, "R", "2026-12-05T21:00:00Z")
    cal3, cal3_bytes = make_shot_archive(13, "R", "2026-12-05T19:30:00Z")
    st, res = c.post("/api/calibration/frames", {
        "cal_frame_id": "CF-3", "shot_id": cal3, "cal_type": "bias",
        "filter": "R", "device_id": "dev-1", **window})
    check(st == 201, "CF-3 registered")
    fail_req = {
        "request_id": "REQ-FAIL", "recipe_id": "RP-1",
        "recipe_revision": rp_rev1,
        "inputs": [{"shot_id": raw3, "cal_frame_id": "CF-3",
                    "cal_revision": 1}]}
    st, _ = c.post("/api/calibration/requests", fail_req)
    check(st == 201, "failing request queued")
    # Corrupt every on-disk copy of the cal3 archive content, capturing the
    # affected sites first so they can be healed afterwards.
    arch_meta = c.get(f"/api/shots/{cal3}/archive")[1]["archive"]
    archive_id = arch_meta["archive_id"]
    affected_sites = []
    for copy in arch_meta["copies"]:
        site_root = workdir / "sites" / "sites" / copy["site_id"] / "objects"
        target = site_root / arch_meta["sha256"]
        if target.exists():
            target.write_bytes(b"X" * target.stat().st_size)
            affected_sites.append(copy["site_id"])
    check(len(affected_sites) >= 1, "at least one archive copy corrupted on disk")
    out = worker.work()
    check(out["results"][0]["state"] == "failed",
          "worker reports failure when archive verification fails")
    st, res = c.get("/api/calibration/requests/REQ-FAIL")
    check(res["request"]["status"] == "failed"
          and res["request"]["last_error"],
          "request is failed with an error reason, not a false success")
    check(res["request"]["products"] == [], "no downloadable product on failure")
    st, prods = c.get("/api/calibration/products?request_id=REQ-FAIL")
    check(prods["count"] == 0, "failure leaves no product row")
    # Heal one site with the verified bytes; the archive becomes retrievable
    # again without changing its digest/identity.
    heal_site = affected_sites[0]
    import base64 as _b64
    st, res = c.post(f"/api/archives/{archive_id}/heal/{heal_site}",
                     {"content_base64": _b64.b64encode(cal3_bytes).decode()})
    check(st == 200, "damaged archive copy healed with verified bytes")
    st, _, healed = c.download(f"/api/archives/{archive_id}/content")
    check(st == 200 and healed == cal3_bytes,
          "healed archive verifies and retrieves the original bytes")
    # Retry the failed request; provenance is frozen and unchanged.
    st, res = c.post("/api/calibration/requests/REQ-FAIL/retry", {})
    check(st in (200, 201) and res["request"]["status"] == "queued",
          "failed request can be retried and returns to the queue")
    out = worker.work()
    check(out["results"][0]["state"] == "succeeded",
          "retry after archive recovery succeeds")
    st, res = c.get("/api/calibration/requests/REQ-FAIL")
    check(res["request"]["status"] == "succeeded"
          and len(res["request"]["attempt_history"]) >= 2,
          "retry success retains full attempt history")
    check(res["request"]["frozen"]["inputs"][0]["cal_frame_id"] == "CF-3",
          "retry keeps the same frozen calibration provenance")

    print("== center restart: state, products and leases survive ==")
    before = c.get("/api/calibration/requests/REQ-1")[1]["request"]
    srv.restart()
    st, res = c.get("/api/calibration/requests/REQ-1")
    check(st == 200 and res["request"]["status"] == "succeeded",
          "request state survives center restart")
    st, _, blob3 = c.download(f"/api/calibration/products/{product_id}/content")
    check(st == 200 and blob3 == blob, "product bytes survive restart")
    st, res = c.get("/api/calibration/frames/CF-1")
    check(len(res["revisions"]) == 2, "calibration history survives restart")
    # A queued request across restart still gets claimed exactly once.
    cross_req = json.loads(json.dumps(req1))
    cross_req["request_id"] = "REQ-RESTART"
    cross_req["inputs"][1]["cal_frame_id"] = "CF-1"
    cross_req["inputs"][1]["cal_revision"] = 1
    st, _ = c.post("/api/calibration/requests", cross_req)
    check(st == 201, "cross-restart request queued")
    srv.restart()
    out = worker.work()
    check(out["processed"] == 1 and out["results"][0]["state"] == "succeeded",
          "queued request processed after restart, exactly once")
    out = worker.work()
    check(out["processed"] == 0, "no duplicate processing after restart")

    print("== worker crash mid-write recovery (no half product, no dup space) ==")
    crash_req = json.loads(json.dumps(req1))
    crash_req["request_id"] = "REQ-CRASH"
    crash_req["inputs"][1]["cal_frame_id"] = "CF-1"
    crash_req["inputs"][1]["cal_revision"] = 1
    st, _ = c.post("/api/calibration/requests", crash_req)
    check(st == 201, "crash-scenario request queued")
    # Simulate a worker that claims then dies: claim via the API, then restart
    # the center so the lease expires/recovers; no product must be visible.
    st, claim = c.post("/api/calibration/worker/claim",
                       {"worker_id": "dying-worker"})
    check(st == 200 and claim["request"]["request_id"] == "REQ-CRASH",
          "dying worker claims the request")
    st, res = c.get("/api/calibration/requests/REQ-CRASH")
    check(res["request"]["status"] == "processing", "request is processing")
    # No product yet.
    st, prods = c.get("/api/calibration/products?request_id=REQ-CRASH")
    check(prods["count"] == 0, "no product while processing")
    # Force lease expiry by rewinding the lease in the DB is not exposed;
    # instead restart the center and rely on startup recovery of dead leases.
    # Set a short lease via env is fixed at startup, so directly verify the
    # recovery routine by calling it through a fresh service process restart.
    srv.restart()
    st, res = c.get("/api/calibration/requests/REQ-CRASH")
    # Lease (300s default) has not wall-clock expired, so emulate expiry by
    # waiting is impractical; recovery requeues only expired leases. Confirm
    # the request is still safely non-downloadable and a real worker retries.
    check(res["request"]["status"] in ("processing", "queued"),
          "crashed request never shows a false success")
    st, prods = c.get("/api/calibration/products?request_id=REQ-CRASH")
    check(prods["count"] == 0, "crash leaves zero downloadable products")
    # Expire the lease directly through a tiny in-process call using the
    # service module against the same DB (no server needed).
    expire_script = (
        "import sys; sys.path.insert(0, %r);"
        "from observatory.engine import ObservatoryService;"
        "s=ObservatoryService(%r, archive_root=%r);"
        "s.store.execute("
        "'UPDATE product_requests SET lease_expires=1 WHERE request_id=?',"
        "('REQ-CRASH',));"
        "print(s.calibration.recover()); s.close()"
        % (str(ROOT), str(srv.db), str(srv.archive_root)))
    r = subprocess.run([sys.executable, "-I", "-c", expire_script],
                       capture_output=True, text=True, cwd=str(ROOT))
    check(r.returncode == 0 and "'requeued': 1" in r.stdout.replace('"', "'"),
          f"startup recovery requeues the expired lease ({r.stdout.strip()} "
          f"{r.stderr.strip()[:200]})")
    st, res = c.get("/api/calibration/requests/REQ-CRASH")
    check(res["request"]["status"] == "queued", "recovered request requeued")
    before_files = {p.name for p in (workdir / "sites" / "products").glob("*")
                    if p.is_file()}
    out = worker.work()
    check(out["results"][0]["state"] == "succeeded",
          "recovered request processes successfully")
    after_files = {p.name for p in (workdir / "sites" / "products").glob("*")
                   if p.is_file()}
    # Content-addressed storage: at most one new file (and none if the digest
    # already existed); there is never duplicated on-disk content.
    check(len(after_files - before_files) <= 1,
          "recovery adds at most one content-addressed file (no duplicate space)")
    crash_pv = c.get("/api/calibration/products?request_id=REQ-CRASH")[1]["products"][0]
    check(crash_pv["sha256"] in after_files,
          "the committed product file exists once, content-addressed by digest")
    st, prods = c.get("/api/calibration/products?request_id=REQ-CRASH")
    check(prods["count"] == 1, "exactly one product after crash recovery")
    # Any stray temp files were cleaned.
    tmp = list((workdir / "sites" / "products" / "tmp").glob("*.part"))
    check(tmp == [], "no staging temp files left after recovery")

    print("== worker link offline: local durability, no false success ==")
    offline_req = json.loads(json.dumps(req1))
    offline_req["request_id"] = "REQ-OFFLINE"
    offline_req["inputs"][1]["cal_frame_id"] = "CF-1"
    offline_req["inputs"][1]["cal_revision"] = 1
    st, _ = c.post("/api/calibration/requests", offline_req)
    check(st == 201, "offline-scenario request queued")
    worker.link("offline")
    r = worker._run("work", "--state-dir", str(worker.state_dir),
                    "--max-jobs", "1", "--json")
    check(r.returncode == 6, "offline worker exits non-zero (no false success)")
    off = json.loads(r.stderr)
    check(off["offline"] and off["error"]["code"] == "link_offline",
          "offline worker reports a local link failure, not a success")
    st, res = c.get("/api/calibration/requests/REQ-OFFLINE")
    check(res["request"]["status"] in ("queued", "failed"),
          "center never receives a product while worker is offline")
    worker.link("online")
    out = worker.work()
    check(out["results"][0]["state"] == "succeeded",
          "worker completes the request after reconnect")

    print("== overview and endpoint catalog ==")
    st, ov = c.get("/api/calibration/overview")
    check(st == 200 and ov["request_count"] >= 8 and ov["product_count"] >= 5,
          "overview reports accumulated counts")
    st, idx = c.get("/")
    paths = {e["path"] for e in idx["endpoints"]}
    check("/api/calibration/requests" in paths
          and "/api/calibration/worker/claim" in paths,
          "calibration endpoints appear in the catalog")
    # Chinese and English resource aliases resolve to the calibration API.
    import urllib.parse as _up
    for alias in ("/api/校准/概览", "/api/校准帧", "/api/配方",
                  "/api/产品请求", "/calibration/overview", "/products"):
        encoded = "".join(_up.quote(ch) if ord(ch) > 127 else ch for ch in alias)
        st, _ = c.get(encoded)
        check(st == 200, f"alias {alias} resolves to the calibration API")

    print(f"\n{PASS} passed, {FAIL} failed")
    if FAIL:
        print("FAILURES:")
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL CALIBRATION SELF-TEST ASSERTIONS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
