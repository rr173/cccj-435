#!/usr/bin/env python3
"""Focused checks for the scheduling optimizer edge cases.

Runs against a fresh subprocess server with a temp SQLite DB.
Run: python3 tests/objective_check.py
"""
from __future__ import annotations

import json
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PASS = FAIL = 0
FAILURES = []


def check(cond, msg):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  ok  ", msg)
    else:
        FAIL += 1
        FAILURES.append(msg)
        print("  FAIL", msg)


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


class C:
    def __init__(self, base): self.base = base
    def call(self, m, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        r = urllib.request.Request(self.base + path, data=data, method=m,
                                   headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=15) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())
    def post(self, p, b): return self.call("POST", p, b)
    def get(self, p): return self.call("GET", p)


def main():
    wd = Path(tempfile.mkdtemp(prefix="obs-obj-"))
    db = wd / "o.db"; p = port()
    log = open(wd / "srv.log", "wb")
    proc = subprocess.Popen([sys.executable, str(ROOT / "server.py"), "--port", str(p),
                             "--db", str(db)], stdout=log, stderr=subprocess.STDOUT, cwd=str(ROOT))
    c = C(f"http://127.0.0.1:{p}")
    try:
        for _ in range(100):
            try:
                if c.get("/health")[0] == 200: break
            except Exception:
                time.sleep(0.15)
        now = time.time()

        # 0. empty state
        st, sch = c.get("/api/schedule")
        check(st == 200 and sch["schedule"] == [] and
              sch["objective"]["total_unstarted_exposure_sec"] == 0, "empty station -> empty schedule")

        # 1. fragmentation: need 1000 in two 600s windows -> two chunks 600+400
        t = now + 300
        c.post("/api/devices", {"device_id": "d-frag", "filters": ["F"], "change_sec": 0,
                                "availability_windows": [[iso(t - 60), iso(t + 5000)]]})
        c.post("/api/groups", {"group_id": "g1"})
        c.post("/api/plans", {"plan_id": "pf", "group_id": "g1",
                              "requirements": [{"grid_id": "GF", "filter": "F",
                                                "min_exposure_sec": 1000,
                                                "windows": [[iso(t), iso(t + 600)],
                                                            [iso(t + 1800), iso(t + 2400)]]}]})
        st, sch = c.get("/api/schedule")
        shots = sorted([x for x in sch["schedule"] if x["device_id"] == "d-frag"],
                      key=lambda x: x["planned_start"])
        durs = sorted(x["duration_sec"] for x in shots)
        check(len(shots) == 2 and abs(sum(durs) - 1000) < 1e-6,
              f"fragmented windows split 1000s into {durs}")
        check(all(x["planned_end"] <= x["planned_start"] + 600 + 1e-6 for x in shots),
              "each chunk fits its 600s window")

        # 2. max completed count under capacity: 3 plans x 400s, one window of 700s
        t2 = now + 900
        win = [[iso(t2), iso(t2 + 700)]]
        c.post("/api/devices", {"device_id": "d-cap", "filters": ["C"], "change_sec": 0,
                                "availability_windows": [[iso(t2), iso(t2 + 700)]]})
        for i in range(3):
            c.post("/api/groups", {"group_id": f"gc{i}"})
            c.post("/api/plans", {"plan_id": f"pc{i}", "group_id": f"gc{i}",
                                  "requirements": [{"grid_id": f"GC{i}", "filter": "C",
                                                     "min_exposure_sec": 400, "windows": win}]})
        st, sch = c.get("/api/schedule")
        cap = [x for x in sch["schedule"] if x["device_id"] == "d-cap"]
        done = [pid for pid in sch["objective"]["forecast_completed_plan_ids"]
                if pid in ("pc0", "pc1", "pc2")]
        check(len(cap) == 1 and len(cap[0]["attributed_plan_ids"]) == 1,
              f"700s window fits only one 400s plan (shots={len(cap)})")
        check(len(done) == 1, f"lexicographic objective completes exactly 1/3 plans ({done})")
        check(abs(sch["objective"]["total_unstarted_exposure_sec"]) >= 400,
              "pending exposure metric reflects the chosen commitment")

        # 3. two devices allow two plans in parallel-ish (sequential per device)
        t3 = now + 1500
        w3 = [[iso(t3), iso(t3 + 3000)]]
        c.post("/api/devices", {"device_id": "d-a", "filters": ["P"], "change_sec": 0,
                                "availability_windows": w3})
        c.post("/api/devices", {"device_id": "d-b", "filters": ["P"], "change_sec": 0,
                                "availability_windows": w3})
        c.post("/api/groups", {"group_id": "gp1"})
        c.post("/api/groups", {"group_id": "gp2"})
        c.post("/api/plans", {"plan_id": "pp1", "group_id": "gp1",
                              "requirements": [{"grid_id": "GP1", "filter": "P",
                                                "min_exposure_sec": 1200, "windows": w3}]})
        c.post("/api/plans", {"plan_id": "pp2", "group_id": "gp2",
                              "requirements": [{"grid_id": "GP2", "filter": "P",
                                                "min_exposure_sec": 1200, "windows": w3}]})
        st, sch = c.get("/api/schedule")
        pshots = [x for x in sch["schedule"] if x["device_id"] in ("d-a", "d-b")
                  and any(a["plan_id"] in ("pp1", "pp2") for a in x["attribution"])]
        devs = {x["device_id"] for x in pshots}
        check(len(pshots) == 2 and len(devs) == 2,
              f"two devices host both 1200s plans concurrently-capable ({[(x['device_id'], x['duration_sec']) for x in pshots]})")

        # 4. grant scoped to one grid: sharing only on matching grid
        t4 = now + 2100
        w4 = [[iso(t4), iso(t4 + 3000)]]
        c.post("/api/devices", {"device_id": "d-scope", "filters": ["S"], "change_sec": 0,
                                "availability_windows": w4})
        c.post("/api/groups", {"group_id": "gs1"})
        c.post("/api/groups", {"group_id": "gs2"})
        c.post("/api/plans", {"plan_id": "ps1", "group_id": "gs1",
                              "requirements": [
                                  {"grid_id": "GSHARE", "filter": "S", "min_exposure_sec": 300, "windows": w4},
                                  {"grid_id": "GOTHER", "filter": "S", "min_exposure_sec": 300, "windows": w4}]})
        c.post("/api/plans", {"plan_id": "ps2", "group_id": "gs2",
                              "requirements": [
                                  {"grid_id": "GSHARE", "filter": "S", "min_exposure_sec": 300, "windows": w4},
                                  {"grid_id": "GOTHER", "filter": "S", "min_exposure_sec": 300, "windows": w4}]})
        c.post("/api/share-grants", {"group_a": "gs1", "group_b": "gs2",
                                     "grid_id": "GSHARE", "filter": "S"})
        st, sch = c.get("/api/schedule")
        scope = [x for x in sch["schedule"] if x["device_id"] == "d-scope"]
        shared_grids = {x["grid_id"] for x in scope if x["shared"]}
        solo_other = [x for x in scope if x["grid_id"] == "GOTHER"]
        check(shared_grids == {"GSHARE"}, f"only scoped grid shared ({shared_grids})")
        check(len(solo_other) == 2 and all(not x["shared"] for x in solo_other),
              "unscoped grid stays exclusive per group")

        print(f"\n=== OBJECTIVE CHECK: {PASS} passed, {FAIL} failed ===")
        return 1 if FAIL else 0
    finally:
        proc.terminate()
        try: proc.wait(timeout=8)
        except subprocess.TimeoutExpired: proc.kill()
        log.close()


if __name__ == "__main__":
    sys.exit(main())
