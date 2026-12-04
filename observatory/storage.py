"""SQLite persistence for the shared observatory backend.

A single SQLite database file is the source of truth across restarts.  All
access is serialized by a process-wide lock; the start-receipt contention
check additionally uses ``BEGIN IMMEDIATE`` so that two processes/threads can
never both accept a start on the same device.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS groups (
    group_id TEXT PRIMARY KEY,
    name TEXT,
    created_at REAL NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS plans (
    plan_id TEXT PRIMARY KEY,
    group_id TEXT NOT NULL,
    title TEXT,
    created_at REAL NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS requirements (
    req_id TEXT PRIMARY KEY,
    plan_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    grid_id TEXT NOT NULL,
    filter TEXT NOT NULL,
    need_sec REAL NOT NULL,
    windows_json TEXT NOT NULL DEFAULT '[]',
    seq INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_requirements_plan ON requirements(plan_id);
CREATE TABLE IF NOT EXISTS devices (
    device_id TEXT PRIMARY KEY,
    name TEXT,
    filters_json TEXT NOT NULL DEFAULT '[]',
    change_sec REAL NOT NULL DEFAULT 0,
    initial_filter TEXT,
    created_at REAL NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS device_intervals (
    interval_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('available','downtime')),
    start REAL NOT NULL,
    end REAL NOT NULL,
    note TEXT,
    created_at REAL NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_intervals_device ON device_intervals(device_id, kind);
CREATE TABLE IF NOT EXISTS share_grants (
    grant_id TEXT PRIMARY KEY,
    group_a TEXT NOT NULL,
    group_b TEXT NOT NULL,
    grid_id TEXT,
    filter TEXT,
    created_at REAL NOT NULL,
    revoked_at REAL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_grants_pairs ON share_grants(group_a, group_b);
CREATE TABLE IF NOT EXISTS shots (
    shot_id TEXT PRIMARY KEY,
    generation INTEGER NOT NULL DEFAULT 0,
    device_id TEXT NOT NULL,
    grid_id TEXT NOT NULL,
    filter TEXT NOT NULL,
    planned_start REAL NOT NULL,
    planned_end REAL NOT NULL,
    duration_sec REAL NOT NULL,
    setup_start REAL,
    setup_sec REAL NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('planned','started','completed','cancelled')),
    attribution_json TEXT NOT NULL DEFAULT '[]',
    start_attribution_json TEXT,
    actual_start REAL,
    actual_end REAL,
    actual_grid TEXT,
    actual_filter TEXT,
    qc_passed INTEGER,
    quality TEXT,
    quality_score REAL,
    qualified_sec REAL,
    report_json TEXT,
    start_receipt_json TEXT,
    started_at REAL,
    reported_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    cancel_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_shots_status_device ON shots(status, device_id);
CREATE INDEX IF NOT EXISTS idx_shots_plan ON shots(grid_id);
CREATE TABLE IF NOT EXISTS contributions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    shot_id TEXT NOT NULL,
    req_id TEXT NOT NULL,
    plan_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    grid_id TEXT NOT NULL,
    filter TEXT NOT NULL,
    sec REAL NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE(shot_id, req_id)
);
CREATE INDEX IF NOT EXISTS idx_contrib_req ON contributions(req_id);
CREATE TABLE IF NOT EXISTS events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    at REAL NOT NULL,
    kind TEXT NOT NULL,
    ref TEXT,
    detail TEXT NOT NULL DEFAULT '{}'
);
"""


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def default_db_path() -> str:
    env = os.environ.get("OBSERVATORY_DB") or os.environ.get("OBS_DB")
    if env:
        return env
    # /workspace/observatory/storage.py -> /workspace/observatory.db
    here = Path(__file__).resolve().parent
    candidate = here.parent / "observatory.db"
    try:
        candidate.parent.mkdir(parents=True, exist_ok=True)
        return str(candidate)
    except OSError:
        return str(Path.cwd() / "observatory.db")


class Store:
    def __init__(self, db_path: Optional[str] = None):
        self.db_path = db_path or default_db_path()
        self.lock = threading.RLock()
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            isolation_level=None,  # explicit transaction control
            timeout=10.0,
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=10000")
        with self.lock:
            self.conn.executescript(SCHEMA)
            self.conn.execute(
                "INSERT OR IGNORE INTO meta(key,value) VALUES('schema_version','1')"
            )
            self.conn.execute(
                "INSERT OR IGNORE INTO meta(key,value) VALUES('created_at',?)",
                (str(time.time()),),
            )

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    # -- low level -------------------------------------------------------
    def query(self, sql: str, params: tuple = ()) -> List[Dict[str, Any]]:
        with self.lock:
            cur = self.conn.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]

    def query_one(self, sql: str, params: tuple = ()) -> Optional[Dict[str, Any]]:
        rows = self.query(sql, params)
        return rows[0] if rows else None

    def execute(self, sql: str, params: tuple = ()) -> int:
        with self.lock:
            cur = self.conn.execute(sql, params)
            return cur.lastrowid

    def executemany(self, sql: str, seq: Sequence[tuple]) -> None:
        with self.lock:
            self.conn.executemany(sql, seq)

    def begin_immediate(self) -> None:
        with self.lock:
            self.conn.execute("BEGIN IMMEDIATE")

    def commit(self) -> None:
        with self.lock:
            self.conn.execute("COMMIT")

    def rollback(self) -> None:
        with self.lock:
            try:
                self.conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass

    def transaction(self, immediate: bool = False) -> "_Transaction":
        return _Transaction(self, immediate)

    def log_event(self, kind: str, ref: Optional[str] = None, detail: Optional[dict] = None) -> None:
        try:
            self.execute(
                "INSERT INTO events(at,kind,ref,detail) VALUES(?,?,?,?)",
                (time.time(), kind, ref, json.dumps(detail or {}, ensure_ascii=False)),
            )
        except sqlite3.Error:
            pass

    # -- domain helpers --------------------------------------------------
    def get_group(self, group_id: str) -> Optional[Dict[str, Any]]:
        return self.query_one("SELECT * FROM groups WHERE group_id=?", (group_id,))

    def upsert_group(self, group_id: str, name: Optional[str], payload: dict) -> Dict[str, Any]:
        now = time.time()
        existing = self.get_group(group_id)
        if existing:
            self.execute(
                "UPDATE groups SET name=?, payload=? WHERE group_id=?",
                (name or existing["name"], json.dumps(payload, ensure_ascii=False), group_id),
            )
        else:
            self.execute(
                "INSERT INTO groups(group_id,name,created_at,payload) VALUES(?,?,?,?)",
                (group_id, name or group_id, now, json.dumps(payload, ensure_ascii=False)),
            )
        return self.get_group(group_id)  # type: ignore[return-value]

    def list_groups(self) -> List[Dict[str, Any]]:
        return self.query("SELECT * FROM groups ORDER BY created_at, group_id")

    def get_plan(self, plan_id: str) -> Optional[Dict[str, Any]]:
        return self.query_one("SELECT * FROM plans WHERE plan_id=?", (plan_id,))

    def list_plans(self) -> List[Dict[str, Any]]:
        return self.query("SELECT * FROM plans ORDER BY created_at, plan_id")

    def get_requirements(self, plan_id: Optional[str] = None) -> List[Dict[str, Any]]:
        if plan_id:
            return self.query(
                "SELECT * FROM requirements WHERE plan_id=? ORDER BY seq, req_id", (plan_id,)
            )
        return self.query("SELECT * FROM requirements ORDER BY plan_id, seq, req_id")

    def get_req(self, req_id: str) -> Optional[Dict[str, Any]]:
        return self.query_one("SELECT * FROM requirements WHERE req_id=?", (req_id,))

    def get_device(self, device_id: str) -> Optional[Dict[str, Any]]:
        return self.query_one("SELECT * FROM devices WHERE device_id=?", (device_id,))

    def list_devices(self) -> List[Dict[str, Any]]:
        return self.query("SELECT * FROM devices ORDER BY created_at, device_id")

    def list_intervals(self, device_id: Optional[str] = None, kind: Optional[str] = None) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM device_intervals WHERE 1=1"
        params: list = []
        if device_id:
            sql += " AND device_id=?"
            params.append(device_id)
        if kind:
            sql += " AND kind=?"
            params.append(kind)
        sql += " ORDER BY start, interval_id"
        return self.query(sql, tuple(params))

    def list_grants(self, active_only: bool = False) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM share_grants"
        if active_only:
            sql += " WHERE revoked_at IS NULL"
        sql += " ORDER BY created_at, grant_id"
        return self.query(sql)

    def get_grant(self, grant_id: str) -> Optional[Dict[str, Any]]:
        return self.query_one("SELECT * FROM share_grants WHERE grant_id=?", (grant_id,))

    def get_shot(self, shot_id: str) -> Optional[Dict[str, Any]]:
        return self.query_one("SELECT * FROM shots WHERE shot_id=?", (shot_id,))

    def list_shots(self, status: Optional[str] = None, device_id: Optional[str] = None) -> List[Dict[str, Any]]:
        sql = "SELECT * FROM shots WHERE 1=1"
        params: list = []
        if status:
            sql += " AND status=?"
            params.append(status)
        if device_id:
            sql += " AND device_id=?"
            params.append(device_id)
        sql += " ORDER BY COALESCE(actual_start, planned_start), shot_id"
        return self.query(sql, tuple(params))

    def active_shot_on_device(self, device_id: str, exclude_shot_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        sql = "SELECT * FROM shots WHERE device_id=? AND status='started'"
        params: list = [device_id]
        if exclude_shot_id:
            sql += " AND shot_id<>?"
            params.append(exclude_shot_id)
        sql += " ORDER BY started_at DESC LIMIT 1"
        return self.query_one(sql, tuple(params))

    def contributions_for_req(self, req_id: str) -> float:
        row = self.query_one(
            "SELECT COALESCE(SUM(sec),0) AS s FROM contributions WHERE req_id=?", (req_id,)
        )
        return float(row["s"]) if row else 0.0

    def all_contributions(self) -> List[Dict[str, Any]]:
        return self.query("SELECT * FROM contributions ORDER BY id")


class _Transaction:
    """Context manager that holds the store lock and a SQLite transaction."""

    def __init__(self, store: "Store", immediate: bool = False):
        self.store = store
        self.immediate = immediate

    def __enter__(self):
        self.store.lock.acquire()
        if self.immediate:
            self.store.conn.execute("BEGIN IMMEDIATE")
        else:
            self.store.conn.execute("BEGIN")
        return self.store.conn

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                self.store.conn.execute("COMMIT")
            else:
                self.store.conn.execute("ROLLBACK")
        finally:
            self.store.lock.release()
        return False
