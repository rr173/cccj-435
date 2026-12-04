#!/usr/bin/env python3
"""End-to-end self-tests for the shared observatory backend.

Runs the real stdlib HTTP server as a subprocess against a temporary SQLite
database and exercises every rule in the task statement:

  * plan/device/grant ingestion and flexible time/field formats
  * lexicographic optimisation (max completed plans -> min pending exposure)
  * share merging and share withdrawal timing (before/after start)
  * filter-change setup and device windows / downtime
  * start receipt device mutex (incl. concurrent starts)
  * partial / failed QC contribution accounting
  * late results re-describing missing grids
  * restart persistence

Run:  python3 tests/selftest.py
Exit code 0 means all checks passed.
"""
from __future__ import annotations

import json
import atexit
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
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


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Client:
    def __init__(self, base: str):
        self.base = base

    def call(self, method: str, path: str, body=None, timeout: float = 15.0):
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

    def post(self, path, body):
        return self.call("POST", path, body)


class ServerProc:
    def __init__(self, db: Path, port: int | None = None):
        self.db = db
        self.port = port or free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.log = open(db.parent / f"server-{self.port}.log", "wb")
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER), "--port", str(self.port), "--db", str(db)],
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
            return (self.db.parent / f"server-{self.port}.log").read_text(errors="replace")[-4000:]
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
        db = self.db
        self.stop()
        return ServerProc(db, port)


def windows(now: float, ahead: float, length: float):
    return [[iso(now + ahead), iso(now + ahead + length)]]


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="obs-selftest-"))
    print(f"workdir: {workdir}")
    db = workdir / "state.sqlite3"
    srv = ServerProc(db)
    c = srv.client
    now = time.time()

    # ---- 0. basics -------------------------------------------------------
    st, h = c.get("/health")
    check(st == 200 and h["status"] == "ok", "health endpoint ok")
    st, idx = c.get("/")
    check(st == 200 and len(idx["endpoints"]) >= 15, "index catalog lists endpoints")
    st, oa = c.get("/openapi.json")
    check(st == 200 and oa["openapi"].startswith("3."), "openapi document served")

    # ---- 1. device + two plans, no grant -> two exclusive shots ----------
    t0 = now + 120
    dev_win = [[iso(t0), iso(t0 + 7200)]]
    st, r = c.post("/api/devices", {
        "device_id": "d-main", "name": "Main 1m",
        "filters": ["R", "V"], "filter_change_sec": 90, "initial_filter": "R",
        "availability_windows": dev_win})
    check(st == 200 and r["device"]["device_id"] == "d-main", "register device with windows")

    st, r = c.post("/api/groups", {"group_id": "gA", "name": "Alpha school"})
    check(st == 201, "register group A")
    st, r = c.post("/api/groups", {"group_id": "gB", "name": "Beta school"})
    check(st == 201, "register group B")

    grid_win = [[iso(t0 + 60), iso(t0 + 3600)]]
    st, pA = c.post("/api/plans", {
        "plan_id": "pA", "group_id": "gA", "title": "Mosaic A",
        "requirements": [{"grid_id": "G1", "filter": "R", "min_exposure_sec": 600,
                          "windows": grid_win}]})
    check(st == 201 and pA["plan_id"] == "pA" and pA["complete"] is False,
          "submit plan A with one requirement")
    check(len(pA["schedule"]) == 1 and abs(pA["schedule"][0]["duration_sec"] - 600) < 1e-6,
          "plan A gets one 600s commitment")

    st, pB = c.post("/api/plans", {
        "plan_id": "pB", "group_id": "gB",
        # Camel/alias tolerance:
        "requirements": [{"grid": "G1", "filter_id": "R", "required_sec": 600,
                          "time_windows": [{"start": iso(t0 + 60), "end": iso(t0 + 3600)}]}]})
    check(st == 201 and pB["requirements"][0]["grid_id"] == "G1"
          and pB["requirements"][0]["need_sec"] == 600,
          "alias field names and window objects accepted")

    st, sch = c.get("/api/schedule")
    planned = sch["schedule"]
    check(len(planned) == 2, f"two exclusive commitments without grant (got {len(planned)})")
    ids = {x["shot_id"] for x in planned}
    check(all(not x["shared"] for x in planned), "no shared commitment without grant")
    # Same filter R and device initial filter R -> no change setup.
    check(all((x["setup_sec"] or 0) == 0 for x in planned),
          "no filter change needed when mounted filter matches")
    # Sequential non-overlap on the device.
    by_dev = {}
    for x in planned:
        by_dev.setdefault(x["device_id"], []).append(x)
    for did, xs in by_dev.items():
        xs.sort(key=lambda x: x["planned_start"])
        for a, b in zip(xs, xs[1:]):
            check(b["planned_start"] >= a["planned_end"] - 1e-6,
                  f"commitments on {did} do not overlap")
    check(sch["objective"]["total_unstarted_exposure_sec"] == 1200,
          "secondary metric sums both exclusive exposures = 1200s")

    # ---- 2. grant -> one shared shot, cost drops to 600 -----------------
    st, g = c.post("/api/share-grants",
                   {"group_a": "gA", "group_b": "gB", "grid_id": "G1", "filter": "R"})
    check(st == 201 and g["active"] is True, "create bilateral share grant")
    st, sch = c.get("/api/schedule")
    planned = sch["schedule"]
    check(len(planned) == 1, f"grant merges the pair into one shot (got {len(planned)})")
    sh = planned[0]
    check(sh["shared"] is True and set(sh["attributed_plan_ids"]) == {"pA", "pB"},
          "single shot attributed to both plans")
    check(abs(sh["duration_sec"] - 600) < 1e-6, "shared shot length equals common need 600")
    check(sch["objective"]["total_unstarted_exposure_sec"] == 600,
          "shared schedule minimises pending exposure to 600s")
    check(set(sch["objective"]["forecast_completed_plan_ids"]) == {"pA", "pB"},
          "forecast says both plans complete")

    # ---- 3. start receipt + device mutex + idempotency -------------------
    sid = sh["shot_id"]
    st, rs = c.post(f"/api/shots/{sid}/start", {"note": "shutter open"})
    check(st == 200 and rs["status"] == "started" and rs["accepted"] is True,
          "start receipt accepted")
    actual_start = rs["actual_start"]
    check(rs["attribution_at_start"] is not None and
          {a["plan_id"] for a in rs["attribution_at_start"]} == {"pA", "pB"},
          "attribution frozen at start (both plans)")
    st, rs2 = c.post(f"/api/shots/{sid}/start", {})
    check(st == 200 and rs2.get("idempotent") is True, "duplicate start is idempotent")

    # Concurrent contention: build a fresh device with two sequential shots
    # and start both at the same time from two threads.
    ct0 = now + 10
    c.post("/api/devices", {"device_id": "d-race", "filters": ["RACE"], "change_sec": 0,
                           "availability_windows": windows(now, 30, 7200)})
    c.post("/api/groups", {"group_id": "gR1"})
    c.post("/api/groups", {"group_id": "gR2"})
    c.post("/api/plans", {"plan_id": "pR1", "group_id": "gR1",
                          "requirements": [{"grid_id": "GR", "filter": "RACE",
                                            "min_exposure_sec": 120,
                                            "windows": windows(now, 60, 3600)}]})
    c.post("/api/plans", {"plan_id": "pR2", "group_id": "gR2",
                          "requirements": [{"grid_id": "GR2", "filter": "RACE",
                                            "min_exposure_sec": 120,
                                            "windows": windows(now, 60, 3600)}]})
    st, rsch = c.get("/api/schedule")
    race_shots = [x for x in rsch["schedule"] if x["device_id"] == "d-race"]
    check(len(race_shots) == 2, "race device has two planned shots")
    results: list[tuple[int, str]] = []

    def start_one(sid_: str):
        stt, rr = c.post(f"/api/shots/{sid_}/start", {})
        results.append((stt, rr.get("error", {}).get("code", "ok")))

    threads = [threading.Thread(target=start_one, args=(x["shot_id"],)) for x in race_shots]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    codes = sorted(s for s, _ in results)
    check(codes.count(200) == 1 and codes.count(409) == 1,
          f"concurrent starts: exactly one accepted, one 409 (got {results})")
    # Find the active shot on d-race (the winner).
    st, dev = c.get("/api/devices/d-race")
    active = dev["active_shot"]
    check(active is not None and active["status"] == "started", "one active shot on device")
    loser = next(x["shot_id"] for x in race_shots if x["shot_id"] != active["shot_id"])
    st, rr = c.post(f"/api/shots/{loser}/start", {})
    check(st == 409 and rr["error"]["code"] == "device_busy",
          "second start while device active -> 409 device_busy")
    # Close the winner with a good result; the replan replaces the loser's
    # still-planned commitment with a fresh id.
    st, rr = c.post(f"/api/shots/{active['shot_id']}/result",
                    {"quality": "good", "duration_sec": 120,
                     "actual_start": iso(active["actual_start"] or now),
                     "actual_end": iso((active["actual_start"] or now) + 120)})
    check(st == 200 and rr["qualified_sec"] == 120, "winner result full qualification")
    st, rsch2 = c.get("/api/schedule")
    fresh_loser = [x for x in rsch2["schedule"] if x["device_id"] == "d-race"]
    check(len(fresh_loser) == 1 and fresh_loser[0]["shot_id"] != loser,
          "loser work regenerated as a fresh commitment after winner result")
    st, rs3 = c.post(f"/api/shots/{fresh_loser[0]['shot_id']}/start", {})
    check(st == 200, "regenerated loser start accepted after active shot closed")
    c.post(f"/api/shots/{fresh_loser[0]['shot_id']}/result", {"qc_passed": True, "duration_sec": 120})

    # ---- 4. shared shot result: both plans credited, then complete -------
    # The shared shot sid is still active (we never reported it). Report a
    # partial QC first: only 240 of 600 qualified.
    st, rr = c.post(f"/api/shots/{sid}/result",
                    {"quality_score": 0.4, "duration_sec": 600,
                     "actual_start": iso(actual_start),
                     "actual_end": iso(actual_start + 600)})
    check(st == 200 and abs(rr["qualified_sec"] - 240) < 1e-6,
          "partial quality scores 40% -> 240 qualified seconds")
    progA = c.get("/api/plans/pA")[1]
    progB = c.get("/api/plans/pB")[1]
    check(abs(progA["qualified_total_sec"] - 240) < 1e-6
          and abs(progB["qualified_total_sec"] - 240) < 1e-6,
          "shared qualified time contributes to BOTH groups")
    check(progA["missing_grids"] == ["G1"] and progB["missing_grids"] == ["G1"],
          "both plans still report G1 as missing after partial QC")
    # Replan produced a new exclusive/shared? Grant still active -> remaining
    # 360 each merges into one shared 360 shot.
    st, sch = c.get("/api/schedule")
    rem_shots = [x for x in sch["schedule"]
                 if any(a["plan_id"] in ("pA", "pB") for a in x["attribution"])]
    check(len(rem_shots) == 1 and abs(rem_shots[0]["duration_sec"] - 360) < 1e-6
          and rem_shots[0]["shared"],
          f"remaining 360s re-merged under grant (got {[(x['duration_sec'], x['shared']) for x in rem_shots]})")
    sid2 = rem_shots[0]["shot_id"]
    c.post(f"/api/shots/{sid2}/start", {})
    st, rr = c.post(f"/api/shots/{sid2}/result",
                    {"qualified_sec": 360, "duration_sec": 360, "qc_passed": True})
    check(st == 200 and rr["qualified_sec"] == 360, "make-up shot fully qualified")
    progA = c.get("/api/plans/pA")[1]
    progB = c.get("/api/plans/pB")[1]
    check(progA["complete"] and progB["complete"], "both plans complete after make-up")
    st, sch = c.get("/api/schedule")
    check(not [x for x in sch["schedule"]
               if any(a["plan_id"] in ("pA", "pB") for a in x["attribution"])],
          "no remaining commitments for completed plans")

    # ---- 5. QC failure contributes zero but occupies device --------------
    t5 = now + 200
    c.post("/api/devices", {"device_id": "d-qc", "filters": ["Q1"], "change_sec": 0,
                            "availability_windows": [[iso(t5), iso(t5 + 7200)]]})
    c.post("/api/groups", {"group_id": "gQ"})
    c.post("/api/plans", {"plan_id": "pQ", "group_id": "gQ",
                          "requirements": [{"grid_id": "GQ", "filter": "Q1",
                                            "min_exposure_sec": 300,
                                            "windows": [[iso(t5 + 60), iso(t5 + 3600)]]}]})
    st, sch = c.get("/api/schedule")
    qshot = next(x for x in sch["schedule"] if x["device_id"] == "d-qc")
    c.post(f"/api/shots/{qshot['shot_id']}/start", {})
    st, rr = c.post(f"/api/shots/{qshot['shot_id']}/result",
                    {"quality": "fail", "duration_sec": 300,
                     "actual_start": iso(time.time()), "actual_end": iso(time.time() + 300)})
    check(st == 200 and rr["qualified_sec"] == 0, "failed QC -> zero qualified contribution")
    qprog = c.get("/api/plans/pQ")[1]
    check(qprog["qualified_total_sec"] == 0 and qprog["remaining_total_sec"] == 300
          and qprog["missing_grids"] == ["GQ"],
          "plan still missing GQ after QC failure")
    rec = c.get(f"/api/shots/{qshot['shot_id']}")[1]
    check(rec["status"] == "completed" and rec["actual_end"] and rec["qc_passed"] is False,
          "failed exposure remains a completed occupancy record")
    st, sch = c.get("/api/schedule")
    qagain = [x for x in sch["schedule"] if x["device_id"] == "d-qc"]
    check(len(qagain) == 1 and abs(qagain[0]["duration_sec"] - 300) < 1e-6
          and qagain[0]["shot_id"] != qshot["shot_id"],
          "unstarted work rescheduled as a fresh commitment after failure")

    # ---- 6a. withdrawal BEFORE start splits the pending shared shot --------
    t6 = now + 400
    w6 = [[iso(t6), iso(t6 + 3600)]]
    c.post("/api/devices", {"device_id": "d-wd1", "filters": ["W1"], "change_sec": 0,
                           "initial_filter": "W1",
                           "availability_windows": [[iso(t6 - 60), iso(t6 + 10800)]]})
    c.post("/api/groups", {"group_id": "gW1"})
    c.post("/api/groups", {"group_id": "gW2"})
    c.post("/api/plans", {"plan_id": "pW1", "group_id": "gW1",
                          "requirements": [{"grid_id": "GW", "filter": "W1",
                                            "min_exposure_sec": 600, "windows": w6}]})
    c.post("/api/plans", {"plan_id": "pW2", "group_id": "gW2",
                          "requirements": [{"grid_id": "GW", "filter": "W1",
                                            "min_exposure_sec": 600, "windows": w6}]})
    st, g6 = c.post("/api/share-grants", {"group_a": "gW1", "group_b": "gW2",
                                           "grid_id": "GW", "filter": "W1"})
    check(st == 201, "grant for withdrawal scenario created")
    st, sch = c.get("/api/schedule")
    shared = [x for x in sch["schedule"] if x["device_id"] == "d-wd1"]
    check(len(shared) == 1 and shared[0]["shared"], "one shared commitment before withdrawal")
    shared_sid = shared[0]["shot_id"]
    st, wr = c.post("/api/share-grants/withdraw",
                    {"grant_id": g6["grant"]["grant_id"]})
    check(st == 200 and all(not g["active"] for g in wr["revoked"]),
          "share permission withdrawn")
    st, sch = c.get("/api/schedule")
    after = sorted([x for x in sch["schedule"] if x["device_id"] == "d-wd1"],
                   key=lambda x: x["planned_start"])
    check(len(after) == 2 and all(not x["shared"] for x in after),
          "withdrawal splits the not-yet-started shared shot into two exclusive shots")
    check({tuple(x["attributed_plan_ids"]) for x in after} == {("pW1",), ("pW2",)},
          "each split shot commits to exactly one group")
    st, rr = c.post(f"/api/shots/{shared_sid}/start", {})
    check(st == 409 and rr["error"]["code"] == "commitment_superseded",
          "start of the withdrawn-era shared commitment is rejected")
    # Work through the two exclusive shots; results trigger fresh replans, so
    # always re-fetch the remaining schedule.
    for pid in ("pW1", "pW2"):
        for _ in range(3):
            st, sch = c.get("/api/schedule")
            nxt = next((x for x in sch["schedule"]
                        if x["device_id"] == "d-wd1"
                        and any(a["plan_id"] == pid for a in x["attribution"])), None)
            if nxt is None:
                break
            c.post(f"/api/shots/{nxt['shot_id']}/start",
                   {"actual_start": iso(nxt["planned_start"])})
            st, rr = c.post(f"/api/shots/{nxt['shot_id']}/result",
                            {"quality": "good", "duration_sec": nxt["duration_sec"],
                             "actual_start": iso(nxt["planned_start"]),
                             "actual_end": iso(nxt["planned_end"])})
            check(st == 200 and abs(rr["qualified_sec"] - nxt["duration_sec"]) < 1e-6,
                  f"exclusive shot for {pid} fully qualified")
    check(c.get("/api/plans/pW1")[1]["complete"]
          and c.get("/api/plans/pW2")[1]["complete"],
          "both plans completed after pre-start withdrawal split")

    # ---- 6b. withdrawal AFTER start keeps the start-time attribution -------
    t6b = now + 700
    w6b = [[iso(t6b), iso(t6b + 3600)]]
    c.post("/api/devices", {"device_id": "d-wd2", "filters": ["W2"], "change_sec": 0,
                            "initial_filter": "W2",
                            "availability_windows": [[iso(t6b - 60), iso(t6b + 10800)]]})
    c.post("/api/groups", {"group_id": "gX1"})
    c.post("/api/groups", {"group_id": "gX2"})
    c.post("/api/plans", {"plan_id": "pX1", "group_id": "gX1",
                           "requirements": [{"grid_id": "GX", "filter": "W2",
                                             "min_exposure_sec": 500, "windows": w6b}]})
    c.post("/api/plans", {"plan_id": "pX2", "group_id": "gX2",
                           "requirements": [{"grid_id": "GX", "filter": "W2",
                                             "min_exposure_sec": 500, "windows": w6b}]})
    c.post("/api/share-grants", {"group_a": "gX1", "group_b": "gX2",
                                  "grid_id": "GX", "filter": "W2"})
    st, sch = c.get("/api/schedule")
    xs = [x for x in sch["schedule"] if x["device_id"] == "d-wd2"]
    check(len(xs) == 1 and xs[0]["shared"], "single shared shot for post-start test")
    xshot = xs[0]
    st, rs = c.post(f"/api/shots/{xshot['shot_id']}/start",
                    {"actual_start": iso(xshot["planned_start"])})
    check(st == 200 and rs["status"] == "started", "shared shot started under active grant")
    c.post("/api/share-grants/withdraw", {"group_a": "gX1", "group_b": "gX2"})
    st, sch = c.get("/api/schedule")
    check(not [x for x in sch["schedule"] if x["device_id"] == "d-wd2"],
          "no unstarted replacement needed while the shared shot is running")
    st, rr = c.post(f"/api/shots/{xshot['shot_id']}/result",
                    {"quality": "good", "duration_sec": 500,
                     "actual_start": iso(xshot["planned_start"]),
                     "actual_end": iso(xshot["planned_end"])})
    check(st == 200 and rr["qualified_sec"] == 500, "started shared shot reports 500 qualified")
    pX1 = c.get("/api/plans/pX1")[1]
    pX2 = c.get("/api/plans/pX2")[1]
    check(pX1["complete"] and pX2["complete"],
          "post-withdrawal result still credits both groups per start-time commitment")
    frozen = c.get(f"/api/shots/{xshot['shot_id']}")[1]
    check({a["plan_id"] for a in frozen["attribution_at_start"]} == {"pX1", "pX2"},
          "start attribution snapshot retained on the record")

    # ---- 7. downtime window moves unstarted commitments -----------------
    t7 = now + 600
    c.post("/api/devices", {"device_id": "d-down", "filters": ["D1"], "change_sec": 0,
                           "availability_windows": [[iso(t7), iso(t7 + 7200)]]})
    c.post("/api/groups", {"group_id": "gD"})
    c.post("/api/plans", {"plan_id": "pD", "group_id": "gD",
                          "requirements": [{"grid_id": "GD", "filter": "D1",
                                            "min_exposure_sec": 300,
                                            "windows": [[iso(t7 + 100), iso(t7 + 1800)]]}]})
    st, sch = c.get("/api/schedule")
    dshot = next(x for x in sch["schedule"] if x["device_id"] == "d-down")
    old_start, old_end = dshot["planned_start"], dshot["planned_end"]
    # Report downtime covering the originally scheduled slot.
    st, dr = c.post("/api/devices/d-down/downtime",
                    {"start": iso(old_start - 30), "end": iso(old_end + 30),
                     "note": "cooling fault"})
    check(st == 201 and len(dr["downtime_windows"]) == 1, "downtime window accepted")
    st, sch = c.get("/api/schedule")
    new = [x for x in sch["schedule"] if x["device_id"] == "d-down"]
    check(len(new) == 1 and new[0]["shot_id"] != dshot["shot_id"],
          "unstarted commitment rescheduled to a new shot after downtime")
    ns = new[0]
    down = c.get("/api/devices/d-down")[1]["downtime_windows"][0]
    overlaps = ns["planned_start"] < down["end_epoch"] - 1e-6 and \
        ns["planned_end"] > down["start_epoch"] + 1e-6
    check(not overlaps, "new shot lies entirely outside reported downtime")

    # ---- 8. filter change overhead between different filters --------------
    t8 = now + 900
    c.post("/api/devices", {"device_id": "d-fc", "filters": ["V8", "R8"],
                           "filter_change_sec": 120, "initial_filter": "R8",
                           "availability_windows": [[iso(t8), iso(t8 + 10800)]]})
    c.post("/api/groups", {"group_id": "gF"})
    c.post("/api/plans", {"plan_id": "pF1", "group_id": "gF",
                          "requirements": [{"grid_id": "GF1", "filter": "V8",
                                            "min_exposure_sec": 600,
                                            "windows": [[iso(t8 + 300), iso(t8 + 5400)]]}]})
    c.post("/api/plans", {"plan_id": "pF2", "group_id": "gF",
                          "requirements": [{"grid_id": "GF2", "filter": "R8",
                                            "min_exposure_sec": 600,
                                            "windows": [[iso(t8 + 300), iso(t8 + 5400)]]}]})
    st, sch = c.get("/api/schedule")
    fc = sorted([x for x in sch["schedule"] if x["device_id"] == "d-fc"],
                key=lambda x: x["planned_start"])
    check(len(fc) == 2, "two filter-specific shots scheduled")
    for x in fc:
        if (x["setup_sec"] or 0) > 0:
            check(abs(x["change_start_epoch"] - (x["planned_start"] - 120)) < 1e-6,
                  f"{x['filter']} shot reserves exactly 120s filter change")
    first, second = fc[0], fc[1]
    expected_first_setup = 120 if first["filter"] != "R8" else 0
    check(abs((first["setup_sec"] or 0) - expected_first_setup) < 1e-6,
          "first shot accounts for device initial filter R8")
    check(abs((second["setup_sec"] or 0) - 120) < 1e-6,
          "second shot changes filter (V8/R8 differ)")
    check(abs(second["change_start_epoch"] - first["planned_end"]) < 1e-6,
          "change interval begins exactly after the previous exposure ends")
    check(second["planned_start"] >= first["planned_end"] + 120 - 1e-6,
          "two exposures + change do not overlap")

    # ---- 9. scarcity: max completed plans first, tie arbitrary -----------
    t9 = now + 1200
    win9 = [[iso(t9), iso(t9 + 300)]]
    c.post("/api/devices", {"device_id": "d-scarce", "filters": ["S1"], "change_sec": 0,
                           "availability_windows": [[iso(t9), iso(t9 + 500)]]})
    c.post("/api/groups", {"group_id": "gS1"})
    c.post("/api/groups", {"group_id": "gS2"})
    c.post("/api/plans", {"plan_id": "pS1", "group_id": "gS1",
                          "requirements": [{"grid_id": "GS1", "filter": "S1",
                                            "min_exposure_sec": 300, "windows": win9}]})
    c.post("/api/plans", {"plan_id": "pS2", "group_id": "gS2",
                          "requirements": [{"grid_id": "GS2", "filter": "S1",
                                            "min_exposure_sec": 300, "windows": win9}]})
    st, sch = c.get("/api/schedule")
    sc = [x for x in sch["schedule"] if x["device_id"] == "d-scarce"]
    check(len(sc) == 1 and len(sc[0]["attributed_plan_ids"]) == 1,
          f"scarce window completes exactly one plan (got {len(sc)})")
    obj = sch["objective"]
    # Count only the scarce plans' forecast completion from the objective.
    sc_done = [pid for pid in obj["forecast_completed_plan_ids"]
               if pid in ("pS1", "pS2")]
    check(len(sc_done) == 1, "objective maximises completed plan count = 1")
    # Real progress is still zero before execution.
    rp1 = c.get("/api/plans/pS1")[1]
    rp2 = c.get("/api/plans/pS2")[1]
    check(rp1["remaining_total_sec"] + rp2["remaining_total_sec"] == 600,
          "real plan progress reflects outstanding needs before execution")
    loser_plan = "pS2" if sc[0]["attributed_plan_ids"][0] == "pS1" else "pS1"
    lp = c.get(f"/api/plans/{loser_plan}")[1]
    check(not lp["complete"] and lp["missing_grids"] == [f"GS{1 if loser_plan=='pS1' else 2}"],
          "unselected plan still reports its missing grid")

    # ---- 10. state snapshot + events ------------------------------------
    st, state = c.get("/api/state")
    check(st == 200 and len(state["groups"]) >= 8 and len(state["devices"]) >= 6
          and len(state["share_grants"]) >= 3, "full state snapshot coherent")
    st, ev = c.get("/api/events?limit=50")
    check(st == 200 and len(ev["events"]) > 10, "audit events recorded")

    srv.stop()

    # ---- 11. restart persistence ----------------------------------------
    rdb = workdir / "restart.sqlite3"
    rsrv = ServerProc(rdb)
    rc = rsrv.client
    rt = time.time()
    rw = [[iso(rt + 60), iso(rt + 3600)]]
    rc.post("/api/devices", {"device_id": "d-restart", "filters": ["R"], "change_sec": 30,
                              "availability_windows": rw})
    rc.post("/api/groups", {"group_id": "gRst"})
    rc.post("/api/plans", {"plan_id": "pRst", "group_id": "gRst",
                           "requirements": [{"grid_id": "GRst", "filter": "R",
                                             "min_exposure_sec": 240, "windows": rw}]})
    st, sch = rc.get("/api/schedule")
    rshot = sch["schedule"][0]
    rc.post(f"/api/shots/{rshot['shot_id']}/start", {"note": "before restart"})
    st, dev = rc.get("/api/devices/d-restart")
    check(dev["active_shot"] is not None and dev["active_shot"]["shot_id"] == rshot["shot_id"],
          "active shot recorded before restart")
    rsrv.stop()
    print("  -- restarting server with same database --")
    rsrv2 = ServerProc(rdb, port=rsrv.port)
    rc2 = rsrv2.client
    st, health = rc2.get("/health")
    check(st == 200, "server back after restart")
    st, state = rc2.get("/api/state")
    check(any(g["group_id"] == "gRst" for g in state["groups"]), "group persisted")
    check(any(d["device_id"] == "d-restart" for d in state["devices"]), "device persisted")
    check(any(p["plan_id"] == "pRst" for p in state["plans"]), "plan persisted")
    st, dev = rc2.get("/api/devices/d-restart")
    check(dev["active_shot"] is not None and dev["active_shot"]["shot_id"] == rshot["shot_id"]
          and dev["active_shot"]["status"] == "started",
          "started shutter state survives restart and still blocks device")
    # Contention still enforced after restart.
    st, rr = rc2.post(f"/api/shots/{rshot['shot_id']}/start", {})
    check(st == 200 and rr.get("idempotent") is True, "duplicate start after restart idempotent")
    # Report the result after restart; progress continues.
    st, rr = rc2.post(f"/api/shots/{rshot['shot_id']}/result",
                      {"quality": "good", "duration_sec": 240})
    check(st == 200 and rr["qualified_sec"] == 240, "result accepted after restart")
    check(rc2.get("/api/plans/pRst")[1]["complete"] is True,
          "plan reaches completion using post-restart result")
    rsrv2.stop()

    print(f"\n=== SELFTEST RESULT: {PASS} passed, {FAIL} failed ===")
    if FAIL:
        print("Failures:")
        for f in FAILURES:
            print(" -", f)
        print(f"Server logs kept in {workdir}")
        return 1
    print(f"Workdir (with DBs/logs): {workdir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
