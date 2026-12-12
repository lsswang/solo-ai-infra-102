"""牵引送电审批台 —— 轻量本地 SQLite 持久层。

四张业务表 + 一张操作票表：

* ``recordings``  上游录波解码摘要（馈线峰值电流、绝缘阻值、帧版号/序号）；
* ``areas``       片区电网送电配额（总额/已用，单位 kW）；
* ``feeder_area`` 馈线 -> 供电片区归属；
* ``ground_locks``检修挂牌接地锁状态（单馈线一把锁）；
* ``tickets``     已签出操作票，**出票时刻快照**（版号、电流、绝缘、锁态、
                  配额、裁决与理由），并由 SQLite 触发器禁止 UPDATE/DELETE，
                  做到「按号回读，永远维持出票时刻所据版号及审定结果」。
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Iterable

SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS recordings (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    feeder_id       TEXT NOT NULL,
    station_id      INTEGER,
    seq             INTEGER,
    version         INTEGER NOT NULL,              -- 录波帧版号（1 旧版 / 2 新版）
    peak_current_a  REAL NOT NULL,                -- 馈线峰值电流 A
    insulation_mohm REAL NOT NULL,                -- 绝缘阻值 MΩ
    sample_count    INTEGER DEFAULT 0,
    payload_sha256  TEXT,
    received_at     TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);
CREATE INDEX IF NOT EXISTS idx_recordings_feeder_id
    ON recordings(feeder_id, id);

CREATE TABLE IF NOT EXISTS areas (
    area_id        TEXT PRIMARY KEY,
    area_name      TEXT NOT NULL,
    quota_total_kw REAL NOT NULL CHECK (quota_total_kw >= 0),
    quota_used_kw  REAL NOT NULL DEFAULT 0 CHECK (quota_used_kw >= 0)
);

CREATE TABLE IF NOT EXISTS feeder_area (
    feeder_id TEXT PRIMARY KEY,
    area_id   TEXT NOT NULL REFERENCES areas(area_id)
);

CREATE TABLE IF NOT EXISTS ground_locks (
    feeder_id   TEXT PRIMARY KEY,
    locked      INTEGER NOT NULL DEFAULT 0 CHECK (locked IN (0,1)),
    lock_no     TEXT,
    updated_at  TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

CREATE TABLE IF NOT EXISTS tickets (
    ticket_no           TEXT PRIMARY KEY,          -- 操作票号，按号回读
    feeder_id          TEXT NOT NULL,
    recording_id        INTEGER,                   -- 出票所据录波行
    version            INTEGER NOT NULL,            -- 出票时刻录波版号快照
    peak_current_a     REAL NOT NULL,
    insulation_mohm    REAL NOT NULL,
    ground_locked      INTEGER NOT NULL,
    area_id            TEXT,
    quota_total_kw     REAL,
    quota_used_kw      REAL,
    decision           TEXT NOT NULL,               -- APPROVED/FAULT_LOCK/...
    reason             TEXT NOT NULL,
    issued_at          TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

-- 旧票只读：数据库引擎层面拒绝任何改/删（验收会直接尝试 SQL 篡改）
CREATE TRIGGER IF NOT EXISTS tickets_no_update
BEFORE UPDATE ON tickets
BEGIN
    SELECT RAISE(ABORT, '操作票已签出并归档，禁止修改（旧票只读）');
END;

CREATE TRIGGER IF NOT EXISTS tickets_no_delete
BEFORE DELETE ON tickets
BEGIN
    SELECT RAISE(ABORT, '操作票已签出并归档，禁止删除（旧票只读）');
END;
"""


class ApprovalDB:
    """SQLite 仓储；一个实例持有一条连接（单机审批台，无需连接池）。"""

    def __init__(self, path: str | Path = ":memory:") -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.init_schema()

    def init_schema(self) -> None:
        self.conn.executescript(SCHEMA_SQL)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "ApprovalDB":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # -- 录波 ---------------------------------------------------------------

    def insert_recording(
        self,
        *,
        feeder_id: str,
        version: int,
        peak_current_a: float,
        insulation_mohm: float,
        station_id: int | None = None,
        seq: int | None = None,
        sample_count: int = 0,
        payload_sha256: str | None = None,
    ) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO recordings
              (feeder_id, station_id, seq, version, peak_current_a,
               insulation_mohm, sample_count, payload_sha256)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (
                feeder_id, station_id, seq, version, float(peak_current_a),
                float(insulation_mohm), int(sample_count), payload_sha256,
            ),
        )
        self.conn.commit()
        return int(cur.lastrowid)

    def get_recording(self, recording_id: int) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM recordings WHERE id=?", (recording_id,)
        ).fetchone()

    def latest_recording(self, feeder_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM recordings WHERE feeder_id=? ORDER BY id DESC LIMIT 1",
            (feeder_id,),
        ).fetchone()

    def list_recordings(self, feeder_id: str | None = None) -> list[sqlite3.Row]:
        if feeder_id is None:
            return self.conn.execute(
                "SELECT * FROM recordings ORDER BY id"
            ).fetchall()
        return self.conn.execute(
            "SELECT * FROM recordings WHERE feeder_id=? ORDER BY id", (feeder_id,)
        ).fetchall()

    # -- 片区配额 / 馈线归属 -------------------------------------------------

    def upsert_area(
        self, area_id: str, area_name: str, quota_total_kw: float,
        quota_used_kw: float = 0.0,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO areas(area_id, area_name, quota_total_kw, quota_used_kw)
            VALUES (?,?,?,?)
            ON CONFLICT(area_id) DO UPDATE SET
              area_name=excluded.area_name,
              quota_total_kw=excluded.quota_total_kw
            """,
            (area_id, area_name, float(quota_total_kw), float(quota_used_kw)),
        )
        self.conn.commit()

    def assign_feeder_area(self, feeder_id: str, area_id: str) -> None:
        self.conn.execute(
            "INSERT INTO feeder_area(feeder_id, area_id) VALUES (?,?) "
            "ON CONFLICT(feeder_id) DO UPDATE SET area_id=excluded.area_id",
            (feeder_id, area_id),
        )
        self.conn.commit()

    def get_area(self, area_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM areas WHERE area_id=?", (area_id,)
        ).fetchone()

    def consume_quota(self, area_id: str, kw: float) -> float:
        """占用配额（模拟片区新增送电负荷），返回占用后已用值。"""
        row = self.get_area(area_id)
        if row is None:
            raise KeyError(f"未知供电片区: {area_id}")
        new_used = max(0.0, row["quota_used_kw"] + float(kw))
        self.conn.execute(
            "UPDATE areas SET quota_used_kw=? WHERE area_id=?", (new_used, area_id)
        )
        self.conn.commit()
        return new_used

    def set_quota_used(self, area_id: str, used_kw: float) -> float:
        self.conn.execute(
            "UPDATE areas SET quota_used_kw=? WHERE area_id=?",
            (float(used_kw), area_id),
        )
        self.conn.commit()
        return float(used_kw)

    def feeder_context(self, feeder_id: str) -> sqlite3.Row | None:
        """馈线归属片区及其配额的联表视图。"""
        return self.conn.execute(
            """
            SELECT fa.feeder_id, fa.area_id, a.area_name,
                   a.quota_total_kw, a.quota_used_kw
            FROM feeder_area fa
            JOIN areas a ON a.area_id = fa.area_id
            WHERE fa.feeder_id=?
            """,
            (feeder_id,),
        ).fetchone()

    # -- 接地锁 -------------------------------------------------------------

    def set_ground_lock(
        self, feeder_id: str, locked: bool, lock_no: str | None = None
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO ground_locks(feeder_id, locked, lock_no, updated_at)
            VALUES (?,?,?,datetime('now','localtime'))
            ON CONFLICT(feeder_id) DO UPDATE SET
              locked=excluded.locked,
              lock_no=COALESCE(excluded.lock_no, ground_locks.lock_no),
              updated_at=datetime('now','localtime')
            """,
            (feeder_id, 1 if locked else 0, lock_no),
        )
        self.conn.commit()

    def get_ground_lock(self, feeder_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM ground_locks WHERE feeder_id=?", (feeder_id,)
        ).fetchone()

    # -- 操作票（只插 / 只读） ----------------------------------------------

    def insert_ticket(self, ticket: dict[str, Any]) -> None:
        self.conn.execute(
            """
            INSERT INTO tickets(
              ticket_no, feeder_id, recording_id, version, peak_current_a,
              insulation_mohm, ground_locked, area_id, quota_total_kw,
              quota_used_kw, decision, reason)
            VALUES (:ticket_no,:feeder_id,:recording_id,:version,:peak_current_a,
              :insulation_mohm,:ground_locked,:area_id,:quota_total_kw,
              :quota_used_kw,:decision,:reason)
            """,
            ticket,
        )
        self.conn.commit()

    def get_ticket(self, ticket_no: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM tickets WHERE ticket_no=?", (ticket_no,)
        ).fetchone()

    def list_tickets(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM tickets ORDER BY issued_at, ticket_no"
        ).fetchall()

    # -- 杂项 ---------------------------------------------------------------

    def execute_raw(self, sql: str, params: Iterable[Any] = ()) -> sqlite3.Cursor:
        """供验收台直接验证只读触发器等引擎行为。"""
        cur = self.conn.execute(sql, tuple(params))
        self.conn.commit()
        return cur

    def table_names(self) -> list[str]:
        return [
            r[0]
            for r in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
            )
        ]
