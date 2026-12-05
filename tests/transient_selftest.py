#!/usr/bin/env python3
"""End-to-end self-tests for transient alerts + site follow-up handoff (v1.2).

Runs the real stdlib center HTTP server as a subprocess against a temporary
SQLite database and drives ``examples/site_sim.py`` (the persistent local
station simulator) as separate processes sharing one state directory, so
restart/offline/reconnect behaviour is exercised exactly as deployed.

Coverage map (every rule in the task statement):

  * item versioning: first accept, identical re-submission returns the
    original acceptance, same revision + different content -> 409,
    late lower revision -> 409, higher revision revocation
  * recognition: 30 arcsec + 120 s pairwise edges, transitive closure,
    correct RA-zero wrapping, >=2 distinct devices per alert
  * alert incarnations: immutable by-id history, stable id while basis
    unchanged, lineage continue/merge/split by shared items, explicit
    ended status for alerts without successors
  * QC correction through the EXISTING /api/shots/{id}/result entry excludes
    a zero-valid shutter and splits a merged alert
  * stations: fixed inclusive wrap interval, existing alerts delivered at
    registration, ordered site-scoped feed with cursor, repeat sync empty,
    center restart persistence + gap fill
  * follow-ups: offline local registration persisted across CLI processes,
    offline sync is a no-op, reconnect sync applies complete changes and
    replays A->merge->split onto the followed branch, late补报 admitted by
    center against the origin, duplicate idempotent, conflict 409,
    one failed step freezes should_stop forever, re-qualification needs a
    fresh follow-up on a fresh alert, stopped record never revived
  * backward compatibility: health / shots / schedule still work and the
    existing test suites stay green (run via Makefile)

Run:  python3 tests/transient_selftest.py
Exit code 0 means all checks passed.
"""
from __future__ import annotations

import atexit
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from observatory.transient import angular_sep_arcsec  # noqa: E402
from observatory import timeutil as tu  # noqa: E402

SERVER = ROOT / "server.py"
SITE_SIM = ROOT / "examples" / "site_sim.py"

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


class Client:
    def __init__(self, base: str):
        self.base = base

    def call(self, method: str, path: str, body=None, timeout: float = 20.0):
        data = json.dumps(body).encode() if body is not None else None
        # Quote non-ASCII path segments (e.g. Chinese route aliases) while
        # keeping query syntax and already-encoded characters intact.
        safe_path = urllib.parse.quote(path, safe="/?&=%:+@,;!$'()*~[]")
        req = urllib.request.Request(
            self.base + safe_path, data=data, method=method,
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
    def __init__(self, workdir: Path, port: int | None = None):
        self.workdir = workdir
        self.db = workdir / "center.sqlite3"
        self.port = port or free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.log = open(workdir / f"center-{self.port}.log", "wb")
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER), "--port", str(self.port), "--db", str(self.db)],
            stdout=self.log, stderr=subprocess.STDOUT, cwd=str(ROOT))
        atexit.register(self.stop)
        self.client = Client(self.base)
        self._wait_ready()

    def _wait_ready(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                raise RuntimeError(f"server exited early:\n{self._read_log()}")
            try:
                st, _ = self.client.get("/health")
                if st == 200:
                    return
            except Exception:
                time.sleep(0.15)
        raise RuntimeError("server not ready\n" + self._read_log())

    def _read_log(self) -> str:
        try:
            self.log.flush()
            return (self.workdir / f"center-{self.port}.log").read_text(errors="replace")[-4000:]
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


def site_cli(state_dir: Path, *args: str, env_extra: dict | None = None,
             expect_rc: int = 0) -> tuple[int, dict | None, str]:
    env = dict(os.environ)
    env["SITE_CLI_JSON"] = "1"
    if env_extra:
        env.update(env_extra)
    # --state-dir is a per-subcommand option: insert right after the command.
    cmd, rest = args[0], list(args[1:])
    cli_args = [sys.executable, str(SITE_SIM), cmd, "--state-dir", str(state_dir), *rest]
    proc = subprocess.run(
        cli_args, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=60)
    out = proc.stdout.strip()
    parsed = None
    if out:
        try:
            parsed = json.loads(out)
        except json.JSONDecodeError:
            parsed = {"_raw": out}
    if proc.returncode != expect_rc:
        raise AssertionError(
            f"site_cli {args} rc={proc.returncode} expected {expect_rc}\n"
            f"stdout={out[:2000]}\nstderr={proc.stderr[:2000]}")
    return proc.returncode, parsed, proc.stderr


ARC = 1.0 / 3600.0
T0 = 1764936000.0  # 2026-12-05T20:00:00Z

RA_T1 = 360.0 - 18 * ARC   # -18" across the zero meridian
RA_T2 = 6 * ARC
RA_T3 = 42 * ARC
RA_T4 = 66 * ARC
RA_T5 = 24 * ARC


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="obs-transient-test-"))
    print(f"workdir: {workdir}")
    srv = ServerProc(workdir)
    c = srv.client

    # ---- 0. geometry unit checks ----------------------------------------
    check(abs(angular_sep_arcsec(RA_T1, 0.0, RA_T2, 0.0) - 24.0) < 1e-6,
          "RA-zero-wrapping separation for the A pair is 24 arcsec")
    check(abs(angular_sep_arcsec(RA_T2, 0.0, RA_T3, 0.0) - 36.0) < 1e-6,
          "initial A/B nearest pair is 36 arcsec (> 30 -> separate alerts)")
    check(abs(angular_sep_arcsec(RA_T2, 0.0, RA_T5, 0.0) - 18.0) < 1e-6
          and abs(angular_sep_arcsec(RA_T5, 0.0, RA_T3, 0.0) - 18.0) < 1e-6,
          "bridge item is 18 arcsec from each cluster")

    st, h = c.get("/health")
    check(st == 200 and h["status"] == "ok" and h["version"] == "1.2.0",
          "center health reports v1.2.0")
    st, ov = c.get("/api/transient/overview")
    check(st == 200 and ov["match"]["max_separation_arcsec"] == 30.0
          and ov["match"]["max_time_gap_sec"] == 120.0,
          "transient overview exposes 30as/120s match rules")

    # ---- 1. devices + five real shutters via the existing result entry --
    for dev in ("dev-a", "dev-b", "dev-c"):
        st, r = c.post("/api/devices", {"device_id": dev, "filters": ["R"]})
        check(st == 200, f"register {dev}")

    def make_shot(dev: str, off: float, quality: str = "good", dur: int = 120):
        st, r = c.post("/api/results", {
            "device_id": dev, "actual_start": T0 + off, "duration_sec": dur,
            "quality": quality, "grid_id": "G", "filter": "R"})
        assert st == 200, r
        return r["shot"]["shot_id"]

    sh1 = make_shot("dev-a", 0)
    sh2 = make_shot("dev-b", 30)
    sh3 = make_shot("dev-a", 40)
    sh4 = make_shot("dev-c", 50)
    sh5 = make_shot("dev-b", 60)
    check(all([sh1, sh2, sh3, sh4, sh5]), "five实拍 shutters created through /api/results")

    # ---- 2. station registered through the independent site CLI ---------
    site_dir = workdir / "site-zero"
    rc, initj, err = site_cli(site_dir, "init", "--center", srv.base,
                              "--site-id", "site-zero",
                              "--ra-min", "359.99", "--ra-max", "0.02",
                              "--name", "零点跟进站")
    check(rc == 0 and initj["ok"] and initj["cursor"] == 0
          and initj["seeded_alerts"] == [],
          "site CLI init registers wrap interval [359.99, 0.02] with empty sky")
    st, site = c.get("/api/transient/sites/site-zero")
    check(st == 200 and site["wrap"] is True and site["ra_interval"] == [359.99, 0.02],
          "center stores wrap-aware site interval")
    # Re-running init on the same state dir is a restart; idempotent at center.
    rc, init2, _ = site_cli(site_dir, "init", "--center", srv.base,
                            "--site-id", "site-zero", "--ra-min", "359.99",
                            "--ra-max", "0.02")
    check(rc == 0 and init2["already"] is True and init2["cursor"] == 0,
          "site CLI re-init after restart keeps local cursor/state")
    # Same site id with a different fixed interval is rejected.
    st, conflict = c.post("/api/transient/sites",
                          {"site_id": "site-zero", "ra_min": 0.0, "ra_max": 10.0})
    check(st == 409 and conflict["error"]["code"] == "site_interval_fixed",
          "changing a registered fixed RA interval is rejected 409")
    st, bad = c.post("/api/transient/sites", {"site_id": "site-bad", "ra_min": 1})
    check(st == 400 and bad["error"]["code"] == "ra_interval_required",
          "site registration without both endpoints is 400")

    # ---- 3. candidate submissions + versioning rules --------------------
    def submit(iid, rev, sh, ra, dec=0.0, **extra):
        body = {"item_id": iid, "revision": rev, "shot_id": sh, "ra": ra, "dec": dec}
        body.update(extra)
        return c.post("/api/transient/items", body)

    st, r1 = submit("TI-1", 1, sh1, RA_T1)
    check(st == 201 and r1["created"] is True and r1["acceptance"]["action"] == "report",
          "TI-1 rev1 accepted (first submission 201)")
    st, r2 = submit("TI-2", 1, sh2, RA_T2)
    check(st == 201 and r2["change"] is not None and r2["change"]["seq"] == 1
          and len(r2["change"]["created"]) == 1,
          "TI-2 closes across RA zero -> change #1 with one alert")
    A = r2["change"]["created"][0]["alert_id"]
    check(set(r2["change"]["created"][0]["item_ids"]) == {"TI-1", "TI-2"}
          and set(r2["change"]["created"][0]["device_ids"]) == {"dev-a", "dev-b"},
          "alert A lists both items, revisions and two distinct devices")
    snap_item = r2["change"]["created"][0]["items"][0]
    check(snap_item["shot_id"] in (sh1, sh2)
          and snap_item["evidence"]["qualified_sec"] == 120
          and snap_item["time_epoch"] == T0
          and snap_item["time_iso"] == tu.isoformat(T0),
          "alert snapshot carries shot evidence and the shutter actual start time")

    # Identical re-submission -> original acceptance, no new change.
    st, dup = submit("TI-1", 1, sh1, RA_T1)
    check(st == 200 and dup["idempotent"] is True
          and dup["acceptance_id"] == r1["acceptance_id"] and dup["change"] is None,
          "same revision + same content returns the original acceptance")
    # Same revision, changed coordinates -> 409.
    st, revconf = submit("TI-1", 1, sh1, 12.34)
    check(st == 409 and revconf["error"]["code"] == "revision_content_conflict",
          "same revision with different content is rejected 409")
    # Non-positive / non-integer revision -> 400.
    st, badrev = submit("TI-X", 0, sh1, 1.0)
    check(st == 400 and badrev["error"]["code"] == "invalid_revision",
          "revision 0 is rejected 400")
    # Establish TI-9 at rev 5 then a late rev 3 must not overwrite.
    st, hi = submit("TI-9", 5, sh1, 1.0)
    check(st == 201, "TI-9 rev5 accepted")
    st, stale = submit("TI-9", 3, sh1, 1.0)
    check(st == 409 and stale["error"]["code"] == "stale_revision",
          "late lower revision cannot overwrite the highest revision 409")
    # Unknown shutter -> 404.
    st, noshot = submit("TI-10", 1, "sh_does_not_exist", 1.0)
    check(st == 404 and noshot["error"]["code"] == "shot_not_found",
          "candidate citing unknown shutter is 404")

    # Second alert cluster B (TI-3 alone is 36" from A -> no edge).
    st, r3 = submit("TI-3", 1, sh3, RA_T3)
    check(st == 201 and r3["change"] is None,
          "TI-3 alone is >30 arcsec from cluster A -> no recognition change")
    st, r4 = submit("TI-4", 1, sh4, RA_T4)
    check(st == 201 and r4["change"]["seq"] == 2
          and r4["change"]["created"][0]["item_ids"] == ["TI-3", "TI-4"],
          "TI-3+TI-4 form the second alert B at change #2")
    B = r4["change"]["created"][0]["alert_id"]

    # ---- 4. site syncs the two alerts while online ---------------------
    rc, sync1, err = site_cli(site_dir, "sync")
    check(rc == 0 and sync1["synced"] is True and sync1["changes_applied"] == 2
          and sync1["change_seqs"] == [1, 2],
          "online site sync applies ordered changes #1,#2")
    rc, alertsj, _ = site_cli(site_dir, "alerts", "--json")
    local_ids = {a["alert_id"] for a in alertsj["alerts"]}
    check(local_ids == {A, B}, "site local alert store holds exactly A and B")
    # Repeat sync is a no-op (duplicate sync safe).
    rc, sync_dup, _ = site_cli(site_dir, "sync")
    check(rc == 0 and sync_dup["changes_applied"] == 0 and sync_dup["cursor"] == 2,
          "repeat sync with same cursor applies nothing")

    # ---- 5. go offline; register the follow-up locally ------------------
    rc, linkj, _ = site_cli(site_dir, "link", "offline")
    check(rc == 0 and linkj["link"]["link"] == "offline", "site link toggled offline (persisted)")
    # A sync while offline must not touch the network and must report the gap.
    rc, offsync, _ = site_cli(site_dir, "sync")
    check(rc == 0 and offsync["synced"] is False and offsync["offline"] is True,
          "offline sync reports the simulated disconnect without network calls")
    # Local follow-up registration works offline and survives a new process.
    FU = "FU-SITE-ZERO-1"
    rc, fuj, err = site_cli(site_dir, "follow", "--alert", A, "--item", "TI-1",
                            "--id", FU, "--note", "已开始跟进 TI-1")
    check(rc == 0 and fuj["ok"] and fuj["followup"]["followup_id"] == FU
          and fuj["followup"]["status"] == "following"
          and fuj["followup"]["current_alert_id"] == A
          and fuj["followup"]["registered_offline"] is True
          and fuj["followup"]["reported_to_center"] is False,
          "offline follow-up registered durably against origin alert A")
    # Re-invoke show in a fresh process -> state persisted (independently restartable).
    rc, showj, _ = site_cli(site_dir, "show", "--id", FU)
    check(rc == 0 and showj["followup"]["origin"]["alert_id"] == A
          and showj["followup"]["item_id"] == "TI-1",
          "follow-up survives a fresh site CLI process (own persistent state)")
    # Same local id + same origin is idempotent; conflicting origin refused.
    rc, fuj2, _ = site_cli(site_dir, "follow", "--alert", A, "--item", "TI-1", "--id", FU)
    check(rc == 0 and fuj2["followup"].get("idempotent") is True,
          "repeated local registration with same id/content is idempotent")
    rc, _, err = site_cli(site_dir, "follow", "--alert", B, "--item", "TI-3", "--id", FU,
                          expect_rc=3)
    check("followup_conflict" in err or "followup_conflict" in (err or ""),
          "local same-id different-origin registration is refused")

    # ---- 6. center: bridge item merges A and B (change #3) --------------
    st, r5 = submit("TI-5", 1, sh5, RA_T5)
    check(st == 201 and r5["change"]["seq"] == 3, "bridge TI-5 accepted -> change #3")
    ch3 = r5["change"]
    check(len(ch3["created"]) == 1 and len(ch3["ended"]) == 2,
          "merge change creates one alert M and ends A and B")
    M = ch3["created"][0]["alert_id"]
    rels3 = {(e["from_alert_id"], e["to_alert_id"]): e["relation"] for e in ch3["lineage"]}
    check(rels3.get((A, M)) == "merge" and rels3.get((B, M)) == "merge",
          "lineage marks A->M and B->M as merge (shared items)")
    # Historical alert A still queryable by id with its at-issue content and
    # shows which new alert succeeded it.
    st, avA = c.get(f"/api/transient/alerts/{A}")
    check(st == 200 and avA["status"] == "ended" and avA["end_reason"] == "superseded"
          and [it["item_id"] for it in avA["items"]] == ["TI-1", "TI-2"],
          "old alert A retrievable by id with original snapshot after merge")
    check([s["to_alert_id"] for s in avA["successors"]] == [M]
          and avA["successors"][0]["relation"] == "merge",
          "A's query shows the merge successor M")
    st, avM = c.get(f"/api/transient/alerts/{M}")
    check(st == 200 and {p["from_alert_id"] for p in avM["predecessors"]} == {A, B},
          "M shows both merge predecessors")
    # Unchanged-basis alert keeps its id: an unrelated repeat recognition
    # (here a duplicate submission is short-circuited; instead verify the
    # active alert ids are stable across a no-op feed/overview pass).
    st, alerts_now = c.get("/api/transient/alerts?status=active")
    active_ids = {a["alert_id"] for a in alerts_now["alerts"]}
    check(active_ids == {M}, "only merged alert M is active after merge")

    # ---- 7. night QC fail on the bridge via the EXISTING result entry ---
    st, qc = c.post(f"/api/shots/{sh5}/result",
                    {"quality": "fail", "actual_start": T0 + 60, "duration_sec": 120})
    check(st == 200 and qc["qualified_sec"] == 0.0
          and qc.get("transient_change", {}).get("seq") == 4,
          "QC fail via existing result endpoint zeroes qualified sec and triggers change #4")
    st, ch4r = c.get("/api/transient/changes/4")
    ch4 = ch4r["change"]
    check(len(ch4["created"]) == 2 and len(ch4["ended"]) == 1,
          "QC exclusion of bridge splits M into two alerts C and D")
    C = next(a["alert_id"] for a in ch4["created"] if "TI-1" in a["item_ids"])
    D = next(a["alert_id"] for a in ch4["created"] if "TI-3" in a["item_ids"])
    rels4 = {(e["from_alert_id"], e["to_alert_id"]): e["relation"] for e in ch4["lineage"]}
    check(rels4.get((M, C)) == "split" and rels4.get((M, D)) == "split",
          "lineage marks M->C and M->D as split")
    st, avM2 = c.get(f"/api/transient/alerts/{M}")
    check(avM2["status"] == "ended" and avM2["end_reason"] == "superseded"
          and {s["to_alert_id"] for s in avM2["successors"]} == {C, D},
          "merged alert M explicitly ended with both split successors")

    # Site far away gets none of these alerts.
    rc, far_init, _ = site_cli(workdir / "site-far", "init", "--center", srv.base,
                               "--site-id", "site-far", "--ra-min", "100", "--ra-max", "110")
    check(rc == 0 and far_init["seeded_alerts"] == [],
          "station outside the sky region registers with zero seeded alerts")
    st, farfeed = c.get("/api/transient/sites/site-far/feed?since=0")
    check(all(not ch["created"] and not ch["ended"] for ch in farfeed["changes"]),
          "far station feed projects no alerts/changes for this sky region")

    # ---- 8. reconnect: ordered complete catch-up + follow-up handoff -----
    rc, link_on, _ = site_cli(site_dir, "link", "online")
    check(rc == 0 and link_on["link"]["link"] == "online", "site link restored online")
    rc, sync2, err = site_cli(site_dir, "sync")
    check(rc == 0 and sync2["synced"] is True and sync2["changes_applied"] == 2
          and sync2["change_seqs"] == [3, 4],
          "reconnect sync fills the gap with complete changes #3,#4 in order")
    check(FU in sync2["followups_uploaded"], "offline follow-up was补报 to center during sync")
    fu_local = next(f for f in sync2["followups"] if f["followup_id"] == FU)
    check(fu_local["status"] == "following" and fu_local["current_alert_id"] == C
          and fu_local["reported_to_center"] is True,
          "local follow-up replayed A->M(merge)->C(split) and now follows branch C")
    # Center side: the late补报 is admitted against the immutable origin A and
    # its replay gives the same current branch.
    st, fuc = c.get(f"/api/transient/followups/{FU}")
    check(st == 200 and fuc["status"] == "following" and fuc["current_alert_id"] == C,
          "center admits offline follow-up per the site's then-view and reconciles to C")
    hist = [(h["seq"], h["kind"], h.get("to_alert_id")) for h in fuc["history"]]
    check((3, "continue", M) in hist and (4, "continue", C) in hist
          and hist[0][1] == "registered" and hist[0][2] == A,
          "center follow-up history records registration at A plus merge/split continuations")
    # Center and site can both query origin + current disposition.
    rc, show2, _ = site_cli(site_dir, "show", "--id", FU)
    check(rc == 0 and show2["followup"]["center_disposition"]["state"] == "following"
          and show2["followup"]["center_current_alert_id"] == C,
          "site query shows the center-adjudicated disposition")

    # Direct center补报 paths / validation.
    st, fu_dup = c.post("/api/transient/followups",
                        {"followup_id": FU, "site_id": "site-zero",
                         "alert_id": A, "item_id": "TI-1"})
    check(st == 200 and fu_dup["idempotent"] is True
          and fu_dup["followup"]["current_alert_id"] == C,
          "direct duplicate补报 of the same follow-up returns the original record")
    st, fu_conf = c.post("/api/transient/followups",
                         {"followup_id": FU, "site_id": "site-zero",
                          "alert_id": B, "item_id": "TI-3"})
    check(st == 409 and fu_conf["error"]["code"] == "followup_conflict",
          "conflicting补报 for the same follow-up id is 409 and cannot rewrite it")
    st, fu_bad_alert = c.post("/api/transient/followups",
                              {"site_id": "site-zero", "alert_id": "al_nope", "item_id": "TI-1"})
    check(st == 404 and fu_bad_alert["error"]["code"] == "alert_not_found",
          "补报 citing an unknown origin alert is 404")
    st, fu_item = c.post("/api/transient/followups",
                         {"site_id": "site-zero", "alert_id": A, "item_id": "TI-9"})
    check(st == 400 and fu_item["error"]["code"] == "followup_item_not_in_alert",
          "follow-up on an item absent from the cited alert is 400")
    st, fu_cov = c.post("/api/transient/followups",
                        {"site_id": "site-far", "alert_id": A, "item_id": "TI-1"})
    check(st == 400 and fu_cov["error"]["code"] == "followup_out_of_coverage",
          "follow-up outside the station RA interval is 400")

    # ---- 9. QC excludes TI-1 -> branch C loses its pair -> FU stops -----
    st, qc1 = c.post(f"/api/shots/{sh1}/result",
                     {"quality": "fail", "actual_start": T0, "duration_sec": 120})
    check(st == 200 and qc1["qualified_sec"] == 0.0
          and qc1["transient_change"]["seq"] == 5,
          "QC fail on TI-1 shutter triggers change #5 (C dissolves)")
    st, fuc_stop = c.get(f"/api/transient/followups/{FU}")
    check(st == 200 and fuc_stop["status"] == "should_stop"
          and fuc_stop["stop"]["change_seq"] == 5
          and fuc_stop["stop"]["reason"] == "branch_ended_no_successor",
          "center marks the follow-up should_stop at change #5 with explicit reason")
    rc, sync3, _ = site_cli(site_dir, "sync")
    check(rc == 0 and sync3["change_seqs"] == [5],
          "site receives change #5 as the next ordered unit")
    rc, show3, _ = site_cli(site_dir, "show", "--id", FU)
    check(rc == 0 and show3["followup"]["status"] == "should_stop"
          and show3["followup"]["stop"]["reason"] == "branch_ended_no_successor",
          "local follow-up is marked should_stop after the broken step")

    # Late duplicate / conflict reports must not revive the stopped follow-up.
    st, fu_late = c.post("/api/transient/followups",
                         {"followup_id": FU, "site_id": "site-zero",
                          "alert_id": A, "item_id": "TI-1"})
    check(st == 200 and fu_late["followup"]["status"] == "should_stop",
          "late identical补报 cannot revive a stopped follow-up")
    st, fu_conf2 = c.post("/api/transient/followups",
                          {"followup_id": FU, "site_id": "site-zero",
                           "alert_id": C, "item_id": "TI-1"})
    check(st == 409 and c.get(f"/api/transient/followups/{FU}")[1]["status"] == "should_stop",
          "conflict补报 is rejected and the stopped record stays unchanged")

    # ---- 10. re-qualification creates a NEW alert; new FU required ------
    st, qc1ok = c.post(f"/api/shots/{sh1}/result",
                       {"quality": "good", "actual_start": T0, "duration_sec": 120})
    check(st == 200 and qc1ok["qualified_sec"] == 120
          and qc1ok["transient_change"]["seq"] == 6,
          "QC restore of TI-1 shutter triggers change #6 with a fresh alert C2")
    st, active6 = c.get("/api/transient/alerts?status=active&site_id=site-zero")
    active_map = {a["alert_id"]: a["item_ids"] for a in active6["alerts"]}
    C2 = next(aid for aid, ids in active_map.items() if "TI-1" in ids)
    check(C2 != C and C2 != A, "re-qualified pair gets a new alert id (old alerts stay ended)")
    rc, sync4, _ = site_cli(site_dir, "sync")
    check(rc == 0 and sync4["change_seqs"] == [6], "site syncs change #6")
    rc, show4, _ = site_cli(site_dir, "show", "--id", FU)
    check(rc == 0 and show4["followup"]["status"] == "should_stop",
          "the original follow-up remains stopped even though its item is qualified again")
    FU2 = "FU-SITE-ZERO-2"
    rc, fuj3, _ = site_cli(site_dir, "follow", "--alert", C2, "--item", "TI-1",
                           "--id", FU2)
    check(rc == 0 and fuj3["followup"]["status"] == "following"
          and fuj3["followup"]["current_alert_id"] == C2,
          "a new follow-up registered on the new alert follows C2")
    rc, sync5, _ = site_cli(site_dir, "sync")
    check(rc == 0 and FU2 in sync5["followups_uploaded"], "new follow-up补报 to center")
    st, fu2c = c.get(f"/api/transient/followups/{FU2}")
    check(st == 200 and fu2c["status"] == "following" and fu2c["current_alert_id"] == C2,
          "center adjudicates the fresh follow-up as following C2")
    # List filters work both sides.
    st, fulist = c.get("/api/transient/followups?site_id=site-zero&status=should_stop")
    check(st == 200 and any(f["followup_id"] == FU for f in fulist["followups"])
          and all(f["status"] == "should_stop" for f in fulist["followups"]),
          "center follow-up list filters by site and status")
    rc, fulistj, _ = site_cli(site_dir, "followups", "--status", "following")
    check(rc == 0 and {f["followup_id"] for f in fulistj["followups"]} == {FU2},
          "site follow-up list shows only the active new follow-up")

    # ---- 11. late-registering site gets existing alerts + gap fill -------
    late_dir = workdir / "site-late"
    rc, late_init, _ = site_cli(late_dir, "init", "--center", srv.base,
                                "--site-id", "site-late",
                                "--ra-min", "359.99", "--ra-max", "0.02")
    check(rc == 0, "late site CLI init succeeds after all corrections")
    seeded = set(late_init["seeded_alerts"])
    check(seeded == {D, C2},
          "late registration receives the currently existing alerts (D and C2)")
    rc, late_sync, _ = site_cli(late_dir, "sync")
    check(rc == 0 and late_sync["changes_applied"] == 0,
          "late site starts at latest cursor and has no backlog changes")
    # HTTP feed from seq 0 for this site is ordered and complete.
    st, feed0 = c.get("/api/transient/sites/site-late/feed?since=0")
    seqs = [ch["seq"] for ch in feed0["changes"]]
    check(seqs == [1, 2, 3, 4, 5, 6], f"full ordered feed since registration history: {seqs}")
    # POST sync alias works.
    st, postsync = c.post("/api/transient/sites/site-late/sync", {"since": 4})
    check(st == 200 and [ch["seq"] for ch in postsync["changes"]] == [5, 6],
          "POST .../sync with since cursor returns the tail changes")

    # ---- 12. center restart: persistence + resume + no duplication -------
    print("  -- restarting center with the same database/port --")
    srv = srv.restart()
    c = srv.client
    st, h = c.get("/health")
    check(st == 200, "center is back after restart")
    st, ov2 = c.get("/api/transient/overview")
    check(st == 200 and ov2["change_count"] == 6 and ov2["alert_total"] == 6
          and ov2["alert_active"] == 2 and ov2["site_count"] == 3
          and ov2["followup_total"] == 2,
          "transient state (6 changes / 6 alert incarnations / 3 sites / 2 follow-ups) survives restart")
    st, avA2 = c.get(f"/api/transient/alerts/{A}")
    check(st == 200 and avA2["status"] == "ended"
          and [s["to_alert_id"] for s in avA2["successors"]] == [M],
          "immutable alert history and lineage survive restart")
    rc, sync_after_restart, err = site_cli(site_dir, "sync")
    check(rc == 0 and sync_after_restart["synced"] is True
          and sync_after_restart["changes_applied"] == 0,
          "site resumes sync after center restart with cursor intact (no duplicates)")
    st, fu_after = c.get(f"/api/transient/followups/{FU}")
    check(st == 200 and fu_after["status"] == "should_stop",
          "stopped follow-up disposition survives center restart")

    # ---- 13. revocation via higher revision -----------------------------
    st, rev = c.post("/api/transient/items/TI-2/revoke", {"revision": 3})
    check(st == 201 and rev["acceptance"]["action"] == "revoke"
          and rev["change"]["seq"] == 7,
          "explicit revoke endpoint submits a higher-revision revocation -> change #7")
    st, item2 = c.get("/api/transient/items/TI-2")
    check(st == 200 and item2["revoked"] is True and item2["eligible_for_recognition"] is False
          and item2["exclusion_reason"] == "revoked",
          "item view reports latest revision revoked and excluded")
    st, active7 = c.get("/api/transient/alerts?status=active&site_id=site-zero")
    alerts7 = active7["alerts"]
    ids7 = {a["alert_id"]: a["item_ids"] for a in alerts7}
    check(all("TI-2" not in ids for ids in ids7.values())
          and all(len(a["device_ids"]) >= 2 for a in alerts7),
          "after revocation no active alert contains TI-2 and every alert has >=2 devices")

    # ---- 14. compatibility: original scheduling / shot / archive entries --
    st, shots = c.get("/api/shots?device_id=dev-a")
    check(st == 200 and any(s["shot_id"] == sh1 and s["qualified_sec"] == 120
                            for s in shots["shots"]),
          "existing shot records and QC updates remain available")
    st, sched = c.get("/api/schedule")
    check(st == 200 and "schedule" in sched and "objective" in sched,
          "original scheduling endpoint still serves after transient hooks")
    st, state = c.get("/api/state")
    check(st == 200 and state["service"] == "shared-observatory"
          and "archive" in state,
          "full station state still includes scheduling and archive sections")
    # Chinese path alias for the transient API.
    st, cn = c.get("/api/瞬变/overview")
    check(st == 200 and cn.get("service") == "transient-alert-handoff",
          "Chinese alias /api/瞬变/overview routes to the transient API")
    st, cnitems = c.get("/api/瞬变/测项")
    check(st == 200 and isinstance(cnitems.get("items"), list)
          and len(cnitems["items"]) >= 5,
          "Chinese slash alias /api/瞬变/测项 lists candidate items")
    st, cnfu = c.get("/api/跟进")
    check(st == 200 and cnfu.get("count") == 2,
          "Chinese alias /api/跟进 lists the two registered follow-ups")

    # ---- summary ---------------------------------------------------------
    print(f"\n=== TRANSIENT SELFTEST RESULT: {PASS} passed, {FAIL} failed ===")
    print(f"Workdir (with DBs/logs/site states): {workdir}")
    if FAILURES:
        print("Failures:")
        for m in FAILURES:
            print("  -", m)
    srv.stop()
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
