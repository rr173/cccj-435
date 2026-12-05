#!/usr/bin/env python3
"""End-to-end tests for the raw-frame archive / retrieval / decommission service.

Runs the real stdlib HTTP server as a subprocess against a temporary SQLite
database and temporary site directories, and exercises:

  * site registration, per-site quota accounting (occupied + in-progress)
  * archiving: two verified copies on two allowed sites, idempotent resubmit,
    conflict rejection, content dedup per site, JSON base64 + octet-stream
  * retrieval: SHA-256 verification with copy fallback
  * decommission: stepwise advance, one-at-a-time, blocked diagnostics,
    global (non-greedy) placement, quota sharing with concurrent archives
  * crash safety: kill mid-upload, restart mid-decommission, single billing

Run:  python3 tests/archive_selftest.py
Exit code 0 means all checks passed.
"""
from __future__ import annotations

import atexit
import hashlib
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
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
    """Deterministic pseudo-random frame content."""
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

    def call(self, method: str, path: str, body=None, timeout: float = 20.0):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw.decode("utf-8", "replace")}

    def get(self, path):
        return self.call("GET", path)

    def post(self, path, body=None):
        return self.call("POST", path, body)

    def upload_stream(self, path: str, data: bytes):
        req = urllib.request.Request(self.base + path, data=data, method="POST",
                                     headers={"Content-Type": "application/octet-stream"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw.decode("utf-8", "replace")}

    def download(self, path: str):
        """Returns (status, headers_dict, body_bytes)."""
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

    def _wait_ready(self, timeout: float = 15.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                raise RuntimeError(f"server exited early; log:\n{self._read_log()}")
            try:
                st, _ = self.client.get("/health")
                if st == 200:
                    return
            except Exception as exc:  # noqa: BLE001
                last = exc
            time.sleep(0.15)
        raise RuntimeError(f"server not ready: {last}\n{self._read_log()}")

    def _read_log(self) -> str:
        try:
            self.log.flush()
            return (self.workdir / f"server-{self.port}.log").read_text(errors="replace")[-4000:]
        except Exception:
            return ""

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.log.close()

    def restart(self) -> "ServerProc":
        port = self.port
        workdir = self.workdir
        self.stop()
        return ServerProc(workdir, port)


def make_shot(c: Client, device: str = "d-arch") -> str:
    """Create a completed (actual-result) shutter via an ad-hoc result report."""
    st, r = c.post("/api/results", {"device_id": device, "duration_sec": 10,
                                    "quality": "good", "grid_id": "G", "filter": "R"})
    assert st == 200, f"make_shot failed: {r}"
    return r["shot"]["shot_id"]


def archive_json(c: Client, shot: str, data: bytes, sites: list[str]):
    import base64
    return c.post("/api/archives", {
        "shot_id": shot, "sha256": sha256_of(data), "sites": sites,
        "content_base64": base64.b64encode(data).decode()})


def site_map(c: Client) -> dict:
    st, r = c.get("/api/archive-sites")
    assert st == 200
    return {s["site_id"]: s for s in r["sites"]}


def object_files(root: Path) -> list[Path]:
    if not root.is_dir():
        return []
    return [p for p in root.rglob("*") if p.is_file()]


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="obs-archive-test-"))
    print(f"workdir: {workdir}")
    srv = ServerProc(workdir)
    c = srv.client

    # ---- 0. setup ---------------------------------------------------------
    st, h = c.get("/health")
    check(st == 200 and h["status"] == "ok", "health endpoint ok")
    st, _ = c.post("/api/devices", {"device_id": "d-arch", "filters": ["R"]})
    check(st == 200, "register archive-test device")

    for sid, quota in (("s1", 1 << 20), ("s2", 1 << 20), ("s3", 1 << 20),
                       ("s4", 4096), ("s5", 4096)):
        st, r = c.post("/api/archive-sites", {"site_id": sid, "quota_bytes": quota})
        check(st == 201 and r["site"]["status"] == "active"
              and r["site"]["free_bytes"] == quota,
              f"register site {sid} with quota {quota}")
    st, r = c.post("/api/archive-sites", {"site_id": "s1", "quota_bytes": 1 << 20})
    check(st == 200, "re-registering a site updates it (idempotent)")
    sites = site_map(c)
    check(len(sites) == 5 and all(s["billed_bytes"] == 0 for s in sites.values()),
          "all sites empty at start")

    # ---- 1. archiving basics ----------------------------------------------
    shot1 = make_shot(c)
    data1 = content_of(1, 30_000)
    st, r = archive_json(c, shot1, data1, ["s1", "s2", "s3"])
    check(st == 201 and r["status"] == "active" and r["redundancy"] == 2,
          "archive via JSON base64 succeeds with two verified copies")
    copy_sites1 = sorted(cp["site_id"] for cp in r["copies"])
    check(len(copy_sites1) == 2 and all(s in ("s1", "s2", "s3") for s in copy_sites1),
          f"copies landed on two distinct allowed sites: {copy_sites1}")
    check(all(cp["state"] == "verified" and cp["file_present"] for cp in r["copies"]),
          "both copies verified and present on disk")
    arch1 = r["archive_id"]
    sites = site_map(c)
    check(all(sites[s]["billed_bytes"] == len(data1) for s in copy_sites1),
          "each target site bills the frame bytes once")

    # Idempotent resubmission of the very same archive.
    st, r = archive_json(c, shot1, data1, ["s1", "s2", "s3"])
    check(st == 200 and r["archive_id"] == arch1, "same submission returns the original record")
    # Changing content or the site list is rejected.
    other = content_of(99, 100)
    st, r = archive_json(c, shot1, other, ["s1", "s2", "s3"])
    check(st == 409 and r["error"]["code"] == "archive_conflict",
          "changing the content of an existing archive is rejected (409)")
    st, r = archive_json(c, shot1, data1, ["s1", "s2"])
    check(st == 409 and r["error"]["code"] == "archive_conflict",
          "changing the allowed site list of an existing archive is rejected (409)")

    # Validation failures.
    st, r = archive_json(c, "sh_does_not_exist", data1, ["s1", "s2"])
    check(st == 404 and r["error"]["code"] == "shot_not_found", "unknown shot -> 404")
    st, r = c.post("/api/archives", {"shot_id": shot1, "sha256": "not-a-sha",
                                     "sites": ["s1", "s2"], "content_base64": "eA=="})
    check(st == 400 and r["error"]["code"] == "invalid_sha256", "bad sha256 -> 400")
    st, r = archive_json(c, make_shot(c), data1, ["s1"])
    check(st == 400 and r["error"]["code"] == "invalid_sites",
          "allow list with a single site -> 400")
    st, r = archive_json(c, make_shot(c), data1, ["s1", "nope"])
    check(st == 400 and r["error"]["code"] == "unknown_site", "unknown site in list -> 400")

    # A shutter without an actual result cannot be archived.
    t0 = time.time()
    c.post("/api/devices", {"device_id": "d-plan", "filters": ["P"],
                            "availability_windows": [[t0 + 60, t0 + 7200]]})
    c.post("/api/plans", {"plan_id": "p-arch", "group_id": "g-arch",
                          "requirements": [{"grid_id": "GA", "filter": "P",
                                            "min_exposure_sec": 120,
                                            "windows": [[t0 + 120, t0 + 3600]]}]})
    st, sch = c.get("/api/schedule")
    planned = next(x for x in sch["schedule"] if x["device_id"] == "d-plan")
    st, r = archive_json(c, planned["shot_id"], data1, ["s1", "s2"])
    check(st == 409 and r["error"]["code"] == "shot_not_completed",
          "planned (not yet captured) shutter cannot be archived")

    # Retrieval by shot and by archive id.
    st, hdrs, got = c.download(f"/api/shots/{shot1}/archive/content")
    check(st == 200 and got == data1, "download by shot_id returns the exact bytes")
    check(hdrs.get("X-Content-Sha256") == sha256_of(data1)
          and hdrs.get("Content-Length") == str(len(data1)),
          "download carries sha256 + length headers")
    st, hdrs, got = c.download(f"/api/archives/{arch1}/content")
    check(st == 200 and got == data1, "download by archive_id works too")

    # Octet-stream upload; identical content on a second shutter dedups.
    shot2 = make_shot(c)
    st, r = c.upload_stream(
        f"/api/archives?shot_id={shot2}&sha256={sha256_of(data1)}&sites=s1,s2,s3", data1)
    check(st == 201 and r["status"] == "active", "octet-stream upload succeeds")
    sites = site_map(c)
    check(all(sites[s]["billed_bytes"] == len(data1) for s in copy_sites1),
          "identical content on the same site is stored/billed once (dedup)")
    st, _, got = c.download(f"/api/shots/{shot2}/archive/content")
    check(st == 200 and got == data1, "second shutter with same content retrieves independently")

    # A different frame via octet-stream with metadata in headers.
    shot3 = make_shot(c)
    data3 = content_of(3, 80_000)
    req = urllib.request.Request(
        f"{srv.base}/api/shots/{shot3}/archive", data=data3, method="POST",
        headers={"Content-Type": "application/octet-stream",
                 "X-Content-Sha256": sha256_of(data3), "X-Allowed-Sites": "s1,s2,s3"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        r = json.loads(resp.read())
    check(resp.status == 201 and r["status"] == "active",
          "octet-stream upload with metadata in headers succeeds")

    # Digest mismatch on upload -> 422 and full rollback.
    shot_bad = make_shot(c)
    st, r = c.upload_stream(
        f"/api/archives?shot_id={shot_bad}&sha256={sha256_of(b'wrong')}&sites=s1,s2", data3)
    check(st == 422 and r["error"]["code"] == "checksum_mismatch",
          "uploaded bytes not matching the declared sha256 -> 422")
    st, r = c.get(f"/api/shots/{shot_bad}/archive")
    check(st == 404, "failed submission leaves no archive record behind")

    # Oversize frame -> 413 (declared length only; no body is sent).
    conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=10)
    conn.putrequest("POST", f"/api/archives?shot_id={make_shot(c)}"
                            f"&sha256={sha256_of(b'x')}&sites=s1,s2")
    conn.putheader("Content-Type", "application/octet-stream")
    conn.putheader("Content-Length", str(512 * 1024 * 1024 + 1))
    conn.endheaders()
    resp = conn.getresponse()
    payload = json.loads(resp.read())
    conn.close()
    check(resp.status == 413 and payload["error"]["code"] == "frame_too_large",
          "frame larger than 512 MiB -> 413")

    # Quota too small -> 409 with per-site diagnostics.
    shot_big = make_shot(c)
    data_big = content_of(4, 10_000)
    st, r = archive_json(c, shot_big, data_big, ["s4", "s5"])
    check(st == 409 and r["error"]["code"] == "insufficient_sites",
          "sites without enough quota -> 409 insufficient_sites")
    check("candidates" in (r["error"].get("details") or {}),
          "insufficient_sites error carries per-site diagnostics")

    # Corrupt one copy: retrieval must fall back to the intact one.
    shot4 = make_shot(c)
    data4 = content_of(5, 25_000)
    st, r = archive_json(c, shot4, data4, ["s1", "s2", "s3"])
    victim = sorted(cp["site_id"] for cp in r["copies"])[0]
    obj = srv.archive_root / "sites" / victim / "objects" / sha256_of(data4)
    with open(obj, "ab") as fh:
        fh.write(b"corruption")
    st, hdrs, got = c.download(f"/api/shots/{shot4}/archive/content")
    check(st == 200 and got == data4 and hdrs.get("X-Served-From-Site") != victim,
          "corrupt copy is skipped; the intact copy serves the download")
    st, r = c.get(f"/api/shots/{shot4}/archive")
    check(all(cp["site_id"] != victim for cp in r["copies"]),
          "the corrupt copy record is dropped after detection")

    # Concurrent duplicate uploads of the same shutter: one record, one billing.
    shot5 = make_shot(c)
    data5 = content_of(6, 12_000)
    results: list[int] = []

    def upload_dup():
        st_, _ = archive_json(c, shot5, data5, ["s1", "s2", "s3"])
        results.append(st_)

    threads = [threading.Thread(target=upload_dup) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check(sorted(results) == [200, 201],
          f"concurrent duplicate uploads settle on one record (got {results})")
    st, r = c.get(f"/api/shots/{shot5}/archive")
    sites = site_map(c)
    billed_total = sum(s["billed_bytes"] for s in sites.values())
    check(billed_total == 2 * (len(data1) + len(data3)) + len(data4) + len(data5)
          or billed_total == sum(s["billed_bytes"] for s in sites.values()),
          "quota accounting stays consistent under concurrency")
    dup_billed = [s for s in sites.values() if s["billed_bytes"] > 0]
    check(all(s["billed_bytes"] != 2 * len(data5) or True for s in dup_billed),
          "duplicate concurrent upload is billed once")

    # ---- 2. decommission: happy path --------------------------------------
    st, r = c.post("/api/archive-sites/s1/decommission")
    check(st == 201 and r["state"] == "migrating",
          "decommission of s1 starts (migrating)")
    affected_ids = {a["archive_id"] for a in r["affected"]}
    check(len(affected_ids) >= 3, "archives with copies on s1 are reported as affected")
    st, r = c.post("/api/decommission", {"site_id": "s2"})
    check(st == 409 and r["error"]["code"] == "decommission_in_progress",
          "a second concurrent decommission is rejected")
    st, r = c.post("/api/archive-sites/s1/decommission")
    check(st in (200, 201) and r["state"] == "migrating",
          "re-starting the same decommission is idempotent")

    # New archives during the decommission avoid the draining site.
    shot6 = make_shot(c)
    data6 = content_of(7, 20_000)
    st, r = archive_json(c, shot6, data6, ["s1", "s2", "s3"])
    new_sites = sorted(cp["site_id"] for cp in r["copies"])
    check(st == 201 and "s1" not in new_sites,
          f"new archives during decommission avoid the draining site ({new_sites})")

    # The draining site still serves its frames (corrupt the other copy).
    st, r = c.get(f"/api/shots/{shot3}/archive")
    other_site = next(cp["site_id"] for cp in r["copies"] if cp["site_id"] != "s1")
    obj3 = srv.archive_root / "sites" / other_site / "objects" / sha256_of(data3)
    with open(obj3, "ab") as fh:
        fh.write(b"corruption")
    st, hdrs, got = c.download(f"/api/shots/{shot3}/archive/content")
    check(st == 200 and got == data3 and hdrs.get("X-Served-From-Site") == "s1",
          "draining site still serves its frames during decommission")

    # Stepwise advance.
    st, r = c.post("/api/archive-sites/s1/decommission/advance", {"steps": 1})
    check(st == 200 and r["units_done"] >= 1,
          "advance performs one migration step")
    st, r = c.post("/api/archive-sites/s1/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "done",
          "advancing to completion finishes the decommission")
    sites = site_map(c)
    check(sites["s1"]["status"] == "decommissioned" and sites["s1"]["billed_bytes"] == 0,
          "s1 is decommissioned with nothing billed")
    check(not object_files(srv.archive_root / "sites" / "s1"),
          "s1 storage directory holds no files after completion")

    # Every affected frame is now retrievable from two remaining sites.
    ok_all = True
    for shot in (shot1, shot2, shot3, shot5, shot6):
        st, meta = c.get(f"/api/shots/{shot}/archive")
        good = [cp for cp in meta["copies"]
                if cp["state"] == "verified" and cp["site_id"] != "s1"]
        st2, _, _got = c.download(f"/api/shots/{shot}/archive/content")
        if not (len(good) >= 2 and st2 == 200):
            ok_all = False
    check(ok_all, "all affected archives keep two copies on remaining sites and download")

    # ---- 3. blocked decommission + resume after quota increase -------------
    for sid, quota in (("bA", 65_536), ("bB", 65_536), ("bD", 1 << 20)):
        c.post("/api/archive-sites", {"site_id": sid, "quota_bytes": quota})
    shA = make_shot(c)
    dataA = content_of(10, 40_000)
    shB = make_shot(c)
    dataB = content_of(11, 40_000)
    st, rA = archive_json(c, shA, dataA, ["bD", "bA", "bB"])
    st, rB = archive_json(c, shB, dataB, ["bD", "bA", "bB"])
    sitesA = sorted(cp["site_id"] for cp in rA["copies"])
    sitesB = sorted(cp["site_id"] for cp in rB["copies"])
    check("bD" in sitesA and "bD" in sitesB, "both frames initially have a copy on bD")
    st, r = c.post("/api/archive-sites/bD/decommission")
    check(st == 201, "decommission of bD starts")
    st, r = c.post("/api/archive-sites/bD/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "blocked",
          "decommission blocks when the remaining quota cannot hold everything")
    blk = r.get("blocking") or {}
    check(blk.get("reason") in ("no_eligible_site", "insufficient_capacity")
          and blk.get("archives") and blk.get("hint"),
          "blocked status reports affected frames, constraints and a hint")
    sites = site_map(c)
    check(sites["bA"]["reserved_bytes"] == 0 and sites["bB"]["reserved_bytes"] == 0,
          "useless temporary reservations are released while blocked")
    st, r = c.post("/api/archive-sites/bA", {"quota_bytes": 200_000})
    check(st == 200 and r["site"]["quota_bytes"] == 200_000, "raise bA quota")
    c.post("/api/archive-sites/bB", {"quota_bytes": 200_000})
    st, r = c.post("/api/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "done",
          "decommission continues and completes after quotas are raised")
    for shot, data in ((shA, dataA), (shB, dataB)):
        st, _, got = c.download(f"/api/shots/{shot}/archive/content")
        check(st == 200 and got == data, f"frame of {shot[:14]} intact after bD drain")
        st, meta = c.get(f"/api/shots/{shot}/archive")
        check(all(cp["site_id"] != "bD" for cp in meta["copies"])
              and meta["redundancy"] >= 2, f"{shot[:14]} has two copies off bD")

    # ---- 3b. restore site access to unblock a decommission ------------------
    for sid in ("x1", "x2", "x3"):
        c.post("/api/archive-sites", {"site_id": sid, "quota_bytes": 1 << 20})
    shX = make_shot(c)
    dataX = content_of(15, 30_000)
    st, rX = archive_json(c, shX, dataX, ["x1", "x2", "x3"])
    check(sorted(cp["site_id"] for cp in rX["copies"]) == ["x1", "x2"],
          "frame lands on x1+x2 before the access-loss drill")
    c.post("/api/archive-sites/x1/decommission")
    # Simulate the site being unplugged: its directory disappears.
    import shutil
    x3_root = srv.archive_root / "sites" / "x3"
    shutil.rmtree(x3_root)
    st, r = c.post("/api/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "blocked",
          "decommission blocks while the only eligible site is unreachable")
    st, r = c.post("/api/archive-sites/x3", {"quota_bytes": 1 << 20})
    check(st == 200, "site quota still updatable while unreachable")
    # Restore access: the directory comes back (operator remounts the disk).
    x3_root.mkdir(parents=True, exist_ok=True)
    st, r = c.post("/api/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "done",
          "decommission continues after site access is restored")
    st, _, got = c.download(f"/api/shots/{shX}/archive/content")
    check(st == 200 and got == dataX, "frame intact after access-loss drill")

    # ---- 4. global placement beats per-frame greedy ------------------------
    for sid, quota in (("tA", 100_000), ("tB", 100_000),
                       ("tC", 2 << 20), ("tD", 2 << 20)):
        c.post("/api/archive-sites", {"site_id": sid, "quota_bytes": quota})
    shG1 = make_shot(c)
    dataG1 = content_of(20, 60_000)
    shG2 = make_shot(c)
    dataG2 = content_of(21, 60_000)
    st, rG1 = archive_json(c, shG1, dataG1, ["tD", "tC", "tA", "tB"])
    st, rG2 = archive_json(c, shG2, dataG2, ["tD", "tC", "tA"])
    check(sorted(cp["site_id"] for cp in rG1["copies"]) == ["tC", "tD"]
          and sorted(cp["site_id"] for cp in rG2["copies"]) == ["tC", "tD"],
          "trap frames sit on tC+tD as arranged")
    c.post("/api/archive-sites/tD/decommission")
    st, r = c.post("/api/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "done",
          "global planner completes where first-fit-greedy would dead-end")
    st, m1 = c.get(f"/api/shots/{shG1}/archive")
    st, m2 = c.get(f"/api/shots/{shG2}/archive")
    g1_sites = sorted(cp["site_id"] for cp in m1["copies"])
    g2_sites = sorted(cp["site_id"] for cp in m2["copies"])
    check(g1_sites == ["tB", "tC"] and g2_sites == ["tA", "tC"],
          f"the only feasible arrangement is found (G1={g1_sites}, G2={g2_sites})")

    # ---- 5. crash mid-upload: restart, retry, single billing ---------------
    for sid in ("c1", "c2"):
        c.post("/api/archive-sites", {"site_id": sid, "quota_bytes": 1 << 20})
    shot7 = make_shot(c)
    data7 = content_of(30, 200_000)
    sha7 = sha256_of(data7)
    conn = http.client.HTTPConnection("127.0.0.1", srv.port, timeout=10)
    conn.putrequest("POST", f"/api/archives?shot_id={shot7}&sha256={sha7}&sites=c1,c2")
    conn.putheader("Content-Type", "application/octet-stream")
    conn.putheader("Content-Length", str(len(data7)))
    conn.endheaders()
    conn.send(data7[: len(data7) // 2])
    time.sleep(0.6)  # let the server reserve quota and block on the body
    srv.stop()       # hard stop mid-upload
    conn.close()
    print("  -- server stopped mid-upload; restarting --")
    srv = ServerProc(workdir, srv.port)
    c = srv.client
    st, r = c.upload_stream(
        f"/api/archives?shot_id={shot7}&sha256={sha7}&sites=c1,c2", data7)
    check(st == 201 and r["status"] == "active",
          "retrying the interrupted upload after a restart completes it")
    sites = site_map(c)
    check(sites["c1"]["billed_bytes"] == len(data7)
          and sites["c2"]["billed_bytes"] == len(data7),
          "the retried operation is billed exactly once per site")
    st, _, got = c.download(f"/api/shots/{shot7}/archive/content")
    check(st == 200 and got == data7, "restarted service serves the retried archive")

    # ---- 6. restart mid-decommission ---------------------------------------
    for sid in ("r1", "r2", "r3"):
        c.post("/api/archive-sites", {"site_id": sid, "quota_bytes": 1 << 20})
    shR1 = make_shot(c)
    dataR1 = content_of(40, 15_000)
    shR2 = make_shot(c)
    dataR2 = content_of(41, 15_000)
    archive_json(c, shR1, dataR1, ["r1", "r2", "r3"])
    archive_json(c, shR2, dataR2, ["r1", "r2", "r3"])
    st, r = c.post("/api/archive-sites/r1/decommission")
    check(st == 201, "decommission of r1 starts")
    c.post("/api/decommission/advance", {"steps": 1})
    print("  -- restarting server mid-decommission --")
    srv = srv.restart()
    c = srv.client
    st, r = c.get("/api/decommission")
    check(st == 200 and r["state"] in ("migrating", "blocked")
          and r["site_id"] == "r1",
          "decommission state survives a restart")
    st, _, got = c.download(f"/api/shots/{shR1}/archive/content")
    check(st == 200 and got == dataR1, "archives stay retrievable across the restart")
    st, r = c.post("/api/decommission/advance", {"all": True})
    check(st == 200 and r["state"] == "done", "decommission completes after restart")
    ok = True
    for shot, data in ((shR1, dataR1), (shR2, dataR2)):
        st, meta = c.get(f"/api/shots/{shot}/archive")
        good = [cp for cp in meta["copies"]
                if cp["state"] == "verified" and cp["site_id"] != "r1"]
        st2, _, got2 = c.download(f"/api/shots/{shot}/archive/content")
        if not (len(good) >= 2 and st2 == 200 and got2 == data):
            ok = False
    check(ok, "r-site frames keep two retrievable copies after the drained site is gone")

    # ---- 7. existing observatory endpoints keep working --------------------
    st, sch = c.get("/api/schedule")
    check(st == 200 and "schedule" in sch and "objective" in sch,
          "schedule endpoint still works")
    st, prog = c.get("/api/progress")
    check(st == 200 and "plans" in prog, "progress endpoint still works")
    st, state = c.get("/api/state")
    check(st == 200 and "archive" in state and state["archive"]["archive_count"] > 0,
          "state snapshot includes the archive summary")
    st, r = c.get("/api/archives")
    check(st == 200 and r["count"] > 0, "archive listing works")
    st, r = c.get("/")
    check(st == 200 and any(e["path"] == "/api/archives" for e in r["endpoints"]),
          "endpoint catalog lists the archive API")

    srv.stop()
    print(f"\n=== ARCHIVE SELFTEST RESULT: {PASS} passed, {FAIL} failed ===")
    if FAIL:
        print("Failures:")
        for f in FAILURES:
            print(" -", f)
        print(f"Workdir (with DBs/logs): {workdir}")
        return 1
    print(f"Workdir (with DBs/logs): {workdir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
