#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
本地合成巡检 —— 目标服务（零第三方依赖，Python 标准库）

模拟一次"服务变更"后的探测处理管线，刻意复现三类现场：
  1. 系统异常        : 变更后的 analyze 阶段抛错（可注入 raise / crash）
  2. 已成功但未确认  : 管线全部成功、原始响应已入归档，但投递确认环节丢包（连接级 drop）
  3. 拿到旧结果      : 相同 probe_id 命中变更前版本(2.2.9)写入的缓存

关键机制：
  - CacheGate   : 按 probe:<probe_id> 缓存"已确认投递"的响应；HIT 时本请求不执行任何阶段
  - StageLedger : 4 个点式阶段 validate -> collect -> analyze -> deliver，逐阶段提交检查点
  - 后台 worker : execution=background 时线程执行，可在阶段间崩溃，留下部分检查点
  - Archive     : 每次产出的原始响应（成功/失败）原样落库，供界面"追回原始响应"
  - Pointwise   : /api/probes/<id>/rerun 支持 mode=pointwise / from_stage，只重跑失败/未确认阶段

所有故障均由 /control/* 显式注入，属于合成演练的一部分。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import socket
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

BASE_DIR = Path(__file__).resolve().parent
UI_DIR = BASE_DIR / "ui"
CN_TZ = timezone(timedelta(hours=8))

CURRENT_VERSION = "2.3.0-pointwise"
LEGACY_VERSION = "2.2.9"
STAGES = ["validate", "collect", "analyze", "deliver"]
STAGE_CN = {
    "validate": "校验",
    "collect": "采集",
    "analyze": "分析(变更点)",
    "deliver": "投递/确认",
}
ATTEMPT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")


def iso_now() -> str:
    return datetime.now(CN_TZ).isoformat(timespec="seconds")


def short_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canonical_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class StageFault(Exception):
    """阶段内可注入的业务异常（系统异常）。"""

    def __init__(self, stage: str, kind: str, message: str):
        super().__init__(message)
        self.stage = stage
        self.kind = kind


class SimulatedWorkerCrash(Exception):
    """模拟后台 worker 进程在阶段执行中崩溃（线程终止，遗留 running 检查点）。"""


# --------------------------------------------------------------------------- #
# 服务核心：状态库 + 管线 + 缓存 + 归档 + 故障控制
# --------------------------------------------------------------------------- #
class SynthService:
    def __init__(self, runtime_dir: Path):
        self.runtime_dir = Path(runtime_dir)
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.runtime_dir / "state.db"
        self.lock = threading.RLock()
        self.db = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL;")
        self.db.execute("PRAGMA busy_timeout=5000;")
        self._init_schema()
        # 合成故障规则（内存态）：{probe_id: [ {at, kind, once, consumed} ]}
        self.faults: dict[str, list[dict]] = {}
        self.version_override: str | None = None
        self._write_pid()

    # ---- 存储 ------------------------------------------------------------- #
    def _init_schema(self) -> None:
        with self.lock:
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta(
                    key TEXT PRIMARY KEY, value TEXT
                );
                CREATE TABLE IF NOT EXISTS attempts(
                    attempt_id TEXT PRIMARY KEY,
                    probe_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    parent_attempt_id TEXT,
                    trigger TEXT NOT NULL,              -- dispatch | rerun | baseline-seed
                    channel TEXT NOT NULL DEFAULT 'sync', -- sync | background
                    rerun_from_stage TEXT,
                    bypass_cache INTEGER DEFAULT 0,
                    payload_json TEXT,
                    service_version TEXT,
                    started_at REAL,
                    finished_at REAL,
                    client_seen TEXT,                   -- http_200 | http_500 | transport_drop | accepted_202 | ...
                    http_status INTEGER,
                    scope_json TEXT,                    -- 本次请求真实处理范围（含 reused 标记）
                    executed_stages TEXT,
                    reused_stages TEXT,
                    cache_event TEXT,                   -- HIT | MISS | BYPASS | RERUN
                    cache_key TEXT,
                    cache_producer_attempt TEXT,        -- 本次 HIT 时缓存条目的产出尝试（时点快照）
                    cache_producer_version TEXT,        -- 本次 HIT 时缓存条目的产出版本（时点快照）
                    produced_body TEXT,                 -- 服务端产出的响应体（即使未送达）
                    response_headers_json TEXT,
                    note TEXT
                );
                CREATE TABLE IF NOT EXISTS stage_runs(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    probe_id TEXT, attempt_id TEXT, stage TEXT,
                    status TEXT,                        -- running | succeeded | failed
                    started_at REAL, finished_at REAL, ms INTEGER,
                    detail TEXT, output_hash TEXT, output_ref TEXT
                );
                CREATE TABLE IF NOT EXISTS stage_outputs(
                    probe_id TEXT, stage TEXT,
                    attempt_id TEXT,
                    output_json TEXT,
                    output_hash TEXT,
                    updated_at REAL,
                    PRIMARY KEY(probe_id, stage)
                );
                CREATE TABLE IF NOT EXISTS checkpoints(
                    probe_id TEXT, stage TEXT,
                    status TEXT,                        -- running | succeeded | failed
                    updated_at REAL, produced_by_attempt TEXT,
                    output_hash TEXT, output_ref TEXT,
                    PRIMARY KEY(probe_id, stage)
                );
                CREATE TABLE IF NOT EXISTS cache_entries(
                    cache_key TEXT PRIMARY KEY,
                    probe_id TEXT,
                    status_code INTEGER,
                    body TEXT,
                    headers_json TEXT,
                    produced_by_attempt TEXT,
                    produced_by_version TEXT,
                    produced_at REAL,
                    delivered INTEGER DEFAULT 1,
                    hit_count INTEGER DEFAULT 0,
                    last_hit_at REAL
                );
                CREATE TABLE IF NOT EXISTS cache_events(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL, probe_id TEXT, attempt_id TEXT,
                    event TEXT, detail TEXT
                );
                CREATE TABLE IF NOT EXISTS archives(
                    archive_id TEXT PRIMARY KEY,
                    probe_id TEXT, attempt_id TEXT,
                    kind TEXT,                          -- success | error
                    status_code INTEGER,
                    headers_json TEXT,
                    body TEXT,
                    body_hash TEXT,
                    produced_at REAL,
                    delivered INTEGER DEFAULT 0,
                    redelivered_by TEXT
                );
                CREATE TABLE IF NOT EXISTS jobs(
                    job_id TEXT PRIMARY KEY,
                    probe_id TEXT, attempt_id TEXT,
                    status TEXT,                        -- queued | running | succeeded | failed
                    created_at REAL, updated_at REAL, message TEXT
                );
                CREATE TABLE IF NOT EXISTS events(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL, probe_id TEXT, attempt_id TEXT,
                    kind TEXT, message TEXT, data_json TEXT
                );
                """
            )
            self.db.commit()

    def _write_pid(self) -> None:
        try:
            (self.runtime_dir / "server.pid").write_text(str(os.getpid()), encoding="utf-8")
        except OSError:
            pass

    def now(self) -> float:
        return time.time()

    def event(self, probe_id: str | None, attempt_id: str | None, kind: str,
              message: str, data: dict | None = None) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO events(ts,probe_id,attempt_id,kind,message,data_json) VALUES(?,?,?,?,?,?)",
                (self.now(), probe_id, attempt_id, kind, message,
                 json.dumps(data, ensure_ascii=False) if data is not None else None),
            )
            self.db.commit()

    def reset_all(self) -> None:
        with self.lock:
            for t in ("attempts", "stage_runs", "stage_outputs", "checkpoints", "cache_entries",
                      "cache_events", "archives", "jobs", "events", "meta"):
                self.db.execute(f"DELETE FROM {t}")
            self.db.commit()
        self.faults.clear()
        self.version_override = None
        self.event(None, None, "control.reset", "运行态已清空，故障规则与版本覆盖已复位")

    def effective_version(self) -> str:
        return self.version_override or CURRENT_VERSION

    # ---- 故障控制 --------------------------------------------------------- #
    def set_faults(self, probe_id: str, rules: list[dict]) -> None:
        norm = []
        for r in rules or []:
            norm.append({
                "at": r.get("at", "analyze"),
                "kind": r.get("kind", "raise"),
                "once": bool(r.get("once", True)),
                "consumed": False,
                "message": r.get("message"),
            })
        self.faults[probe_id] = norm
        self.event(probe_id, None, "control.fault_armed",
                   f"注入故障规则 {len(norm)} 条: " + json.dumps(norm, ensure_ascii=False))

    def clear_faults(self, probe_id: str | None = None) -> None:
        if probe_id is None:
            n = sum(len(v) for v in self.faults.values())
            self.faults.clear()
            self.event(None, None, "control.fault_clear_all", f"清除全部故障规则（{n} 条）")
        else:
            self.faults.pop(probe_id, None)
            self.event(probe_id, None, "control.fault_clear", f"清除 {probe_id} 的故障规则")

    def take_fault(self, probe_id: str, at: str) -> dict | None:
        """取出并（若 once）消费一条匹配阶段/环节的故障规则。"""
        rules = self.faults.get(probe_id)
        if not rules:
            return None
        for r in rules:
            if r.get("at") == at and not r.get("consumed"):
                if r.get("once"):
                    r["consumed"] = True
                return r
        return None

    def control_state(self) -> dict:
        return {"version": self.effective_version(),
                "version_override": self.version_override,
                "faults": self.faults}

    # ---- 尝试记录 --------------------------------------------------------- #
    def next_seq(self, probe_id: str) -> int:
        with self.lock:
            row = self.db.execute(
                "SELECT COALESCE(MAX(seq),0)+1 AS s FROM attempts WHERE probe_id=?",
                (probe_id,)).fetchone()
            return int(row["s"])

    def create_attempt(self, *, attempt_id: str, probe_id: str, trigger: str,
                       channel: str, payload: dict, parent_attempt_id: str | None,
                       rerun_from_stage: str | None, bypass_cache: bool) -> dict:
        seq = self.next_seq(probe_id)
        with self.lock:
            self.db.execute((
                "INSERT INTO attempts(attempt_id,probe_id,seq,parent_attempt_id,trigger,channel,"
                "rerun_from_stage,bypass_cache,payload_json,service_version,started_at,"
                "client_seen) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)"
            ), (attempt_id, probe_id, seq, parent_attempt_id, trigger, channel,
                rerun_from_stage, 1 if bypass_cache else 0,
                json.dumps(payload, ensure_ascii=False), self.effective_version(),
                self.now(), "pending"))
            self.db.commit()
        return self.get_attempt(attempt_id)

    def get_attempt(self, attempt_id: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT * FROM attempts WHERE attempt_id=?",
                                   (attempt_id,)).fetchone()
        return self._attempt_dict(row) if row else None

    @staticmethod
    def _attempt_dict(row: sqlite3.Row) -> dict:
        d = dict(row)
        for k in ("scope_json", "response_headers_json"):
            if d.get(k):
                try:
                    d[k.replace("_json", "")] = json.loads(d.pop(k))
                except json.JSONDecodeError:
                    d.pop(k, None)
            else:
                d.pop(k, None)
        for k in ("executed_stages", "reused_stages"):
            if isinstance(d.get(k), str):
                try:
                    d[k] = json.loads(d[k])
                except json.JSONDecodeError:
                    d[k] = []
            elif d.get(k) is None:
                d[k] = []
        d["bypass_cache"] = bool(d.get("bypass_cache"))
        return d

    def update_attempt(self, attempt_id: str, **fields) -> None:
        if not fields:
            return
        if "scope" in fields:
            fields["scope_json"] = json.dumps(fields.pop("scope"), ensure_ascii=False)
        if "response_headers" in fields:
            fields["response_headers_json"] = json.dumps(fields.pop("response_headers"),
                                                        ensure_ascii=False)
        for k in ("executed_stages", "reused_stages"):
            if k in fields and isinstance(fields[k], (list, dict)):
                fields[k] = json.dumps(fields[k], ensure_ascii=False)
        cols = ", ".join(f"{k}=?" for k in fields)
        vals = list(fields.values()) + [attempt_id]
        with self.lock:
            self.db.execute(f"UPDATE attempts SET {cols} WHERE attempt_id=?", vals)
            self.db.commit()

    # ---- 检查点 / 阶段运行 ----------------------------------------------- #
    def upsert_checkpoint(self, probe_id: str, stage: str, status: str,
                          attempt_id: str, output_hash: str | None = None,
                          output_ref: str | None = None) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO checkpoints(probe_id,stage,status,updated_at,produced_by_attempt,"
                "output_hash,output_ref) VALUES(?,?,?,?,?,?,?) "
                "ON CONFLICT(probe_id,stage) DO UPDATE SET status=excluded.status,"
                "updated_at=excluded.updated_at,produced_by_attempt=excluded.produced_by_attempt,"
                "output_hash=excluded.output_hash,output_ref=excluded.output_ref",
                (probe_id, stage, status, self.now(), attempt_id, output_hash, output_ref))
            self.db.commit()

    def get_checkpoints(self, probe_id: str) -> list[dict]:
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM checkpoints WHERE probe_id=? ORDER BY "
                "CASE stage " + " ".join(f"WHEN '{s}' THEN {i}" for i, s in enumerate(STAGES)) + " END",
                (probe_id,)).fetchall()
        return [dict(r) for r in rows]

    def add_stage_run(self, *, probe_id: str, attempt_id: str, stage: str,
                       status: str, started: float, finished: float | None,
                       detail: str | None = None, output_hash: str | None = None,
                       output_ref: str | None = None) -> None:
        ms = None if finished is None else max(0, int((finished - started) * 1000))
        with self.lock:
            # 终态：把该 (尝试,阶段) 最近一条 running 行更新为终态，保证每阶段一行
            if status in ("succeeded", "failed"):
                row = self.db.execute(
                    "SELECT id FROM stage_runs WHERE probe_id=? AND attempt_id=? AND stage=? "
                    "AND status='running' ORDER BY id DESC LIMIT 1",
                    (probe_id, attempt_id, stage)).fetchone()
                if row is not None:
                    self.db.execute(
                        "UPDATE stage_runs SET status=?, finished_at=?, ms=?, "
                        "detail=COALESCE(?, detail), output_hash=?, output_ref=? WHERE id=?",
                        (status, finished, ms, detail, output_hash, output_ref, row["id"]))
                    self.db.commit()
                    return
            if status == "running":
                # 崩溃标注等二次 running 记录：同一 (尝试,阶段) 已有在途行时只补记
                # detail，不插入重复 running 行（保证每阶段执行在账本上只有一行）。
                row = self.db.execute(
                    "SELECT id FROM stage_runs WHERE probe_id=? AND attempt_id=? AND stage=? "
                    "AND status='running' ORDER BY id DESC LIMIT 1",
                    (probe_id, attempt_id, stage)).fetchone()
                if row is not None:
                    self.db.execute(
                        "UPDATE stage_runs SET detail=COALESCE(?, detail) WHERE id=?",
                        (detail, row["id"]))
                    self.db.commit()
                    return
            self.db.execute(
                "INSERT INTO stage_runs(probe_id,attempt_id,stage,status,started_at,finished_at,"
                "ms,detail,output_hash,output_ref) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (probe_id, attempt_id, stage, status, started, finished, ms, detail,
                 output_hash, output_ref))
            self.db.commit()

    def save_stage_output(self, probe_id: str, stage: str, attempt_id: str,
                           output: dict, output_hash: str) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO stage_outputs(probe_id,stage,attempt_id,output_json,output_hash,"
                "updated_at) VALUES(?,?,?,?,?,?) "
                "ON CONFLICT(probe_id,stage) DO UPDATE SET attempt_id=excluded.attempt_id,"
                "output_json=excluded.output_json,output_hash=excluded.output_hash,"
                "updated_at=excluded.updated_at",
                (probe_id, stage, attempt_id, json.dumps(output, ensure_ascii=False),
                 output_hash, self.now()))
            self.db.commit()

    def load_stage_outputs(self, probe_id: str, reused: dict[str, dict]) -> dict[str, dict]:
        """按复用检查点取回各阶段产物，供点式重跑的下游阶段使用。"""
        out: dict[str, dict] = {}
        with self.lock:
            for stage, cp in reused.items():
                row = self.db.execute(
                    "SELECT output_json FROM stage_outputs WHERE probe_id=? AND stage=?",
                    (probe_id, stage)).fetchone()
                if row and row["output_json"]:
                    try:
                        out[stage] = json.loads(row["output_json"])
                    except json.JSONDecodeError:
                        pass
                elif cp.get("output_ref"):
                    # 兜底：检查点引用存在但输出表缺失时不留空（下游会显式报错而非静默）
                    out[stage] = {"_ref": cp["output_ref"]}
        return out

    def stage_runs_for_attempt(self, attempt_id: str) -> list[dict]:
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM stage_runs WHERE attempt_id=? ORDER BY id", (attempt_id,)).fetchall()
        return [dict(r) for r in rows]

    # ---- 缓存 ------------------------------------------------------------- #
    def cache_key(self, probe_id: str) -> str:
        return f"probe:{probe_id}"

    def get_cache(self, key: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT * FROM cache_entries WHERE cache_key=?",
                                  (key,)).fetchone()
        return dict(row) if row else None

    def cache_event(self, probe_id: str, attempt_id: str | None, event: str,
                    detail: str = "") -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO cache_events(ts,probe_id,attempt_id,event,detail) VALUES(?,?,?,?,?)",
                (self.now(), probe_id, attempt_id, event, detail))
            self.db.commit()

    def record_cache_hit(self, key: str) -> None:
        with self.lock:
            self.db.execute(
                "UPDATE cache_entries SET hit_count=hit_count+1, last_hit_at=? WHERE cache_key=?",
                (self.now(), key))
            self.db.commit()

    def put_cache(self, *, probe_id: str, attempt_id: str, status_code: int,
                  body: str, headers: dict, version: str) -> None:
        key = self.cache_key(probe_id)
        with self.lock:
            self.db.execute(
                "INSERT INTO cache_entries(cache_key,probe_id,status_code,body,headers_json,"
                "produced_by_attempt,produced_by_version,produced_at,delivered,hit_count,last_hit_at)"
                " VALUES(?,?,?,?,?,?,?,?,1,0,NULL) "
                "ON CONFLICT(cache_key) DO UPDATE SET status_code=excluded.status_code,"
                "body=excluded.body,headers_json=excluded.headers_json,"
                "produced_by_attempt=excluded.produced_by_attempt,"
                "produced_by_version=excluded.produced_by_version,produced_at=excluded.produced_at,"
                "delivered=1,last_hit_at=NULL",
                (key, probe_id, status_code, body, json.dumps(headers, ensure_ascii=False),
                 attempt_id, version, self.now()))
            self.db.commit()

    # ---- 归档 ------------------------------------------------------------- #
    def archive_response(self, *, probe_id: str, attempt_id: str, kind: str,
                         status_code: int, headers: dict, body: str,
                         delivered: int = 0, archive_id: str | None = None) -> dict:
        # 优先复用响应产出时已写入报文/响应头的 archive_id，保证
        # “响应内嵌标识 == 归档行主键”，证据链可逐 ID 对应。
        aid = archive_id or short_id("arc")
        h = sha256_text(body)
        with self.lock:
            self.db.execute(
                "INSERT INTO archives(archive_id,probe_id,attempt_id,kind,status_code,"
                "headers_json,body,body_hash,produced_at,delivered) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (aid, probe_id, attempt_id, kind, status_code,
                 json.dumps(headers, ensure_ascii=False), body, h, self.now(), delivered))
            self.db.commit()
        return self.get_archive(aid)

    def get_archive(self, aid: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT * FROM archives WHERE archive_id=?", (aid,)).fetchone()
        return dict(row) if row else None

    def latest_archive(self, probe_id: str, kind: str | None = None,
                       prefer_undelivered: bool = False) -> dict | None:
        sql = "SELECT * FROM archives WHERE probe_id=?"
        args: list = [probe_id]
        if kind:
            sql += " AND kind=?"
            args.append(kind)
        if prefer_undelivered:
            sql += " ORDER BY delivered ASC, produced_at DESC LIMIT 1"
        else:
            sql += " ORDER BY produced_at DESC LIMIT 1"
        with self.lock:
            row = self.db.execute(sql, args).fetchone()
        return dict(row) if row else None

    def mark_archive_delivered(self, aid: str, by_attempt: str) -> None:
        with self.lock:
            self.db.execute(
                "UPDATE archives SET delivered=1, redelivered_by=? WHERE archive_id=?",
                (by_attempt, aid))
            self.db.commit()

    def list_archives(self, probe_id: str) -> list[dict]:
        with self.lock:
            rows = self.db.execute(
                "SELECT archive_id,probe_id,attempt_id,kind,status_code,body_hash,"
                "produced_at,delivered,redelivered_by FROM archives "
                "WHERE probe_id=? ORDER BY produced_at", (probe_id,)).fetchall()
        return [dict(r) for r in rows]

    # ---- 任务 ------------------------------------------------------------- #
    def create_job(self, job_id: str, probe_id: str, attempt_id: str) -> None:
        with self.lock:
            self.db.execute(
                "INSERT INTO jobs(job_id,probe_id,attempt_id,status,created_at,updated_at,message)"
                " VALUES(?,?,?,'queued',?,?,?)",
                (job_id, probe_id, attempt_id, self.now(), self.now(), "已入队"))
            self.db.commit()

    def update_job(self, job_id: str, status: str, message: str | None = None) -> None:
        with self.lock:
            self.db.execute("UPDATE jobs SET status=?, updated_at=?, message=COALESCE(?,message) "
                            "WHERE job_id=?", (status, self.now(), message, job_id))
            self.db.commit()

    def get_job(self, job_id: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        return dict(row) if row else None

    # ---- 探测状态聚合（界面/巡检驱动用） ---------------------------------- #
    def probe_state(self, probe_id: str) -> dict:
        with self.lock:
            attempts = [self._attempt_dict(r) for r in self.db.execute(
                "SELECT * FROM attempts WHERE probe_id=? ORDER BY seq", (probe_id,)).fetchall()]
            checkpoints = [dict(r) for r in self.db.execute(
                "SELECT * FROM checkpoints WHERE probe_id=? ORDER BY updated_at", (probe_id,)).fetchall()]
            stage_runs = [dict(r) for r in self.db.execute(
                "SELECT * FROM stage_runs WHERE probe_id=? ORDER BY id", (probe_id,)).fetchall()]
            cache_events = [dict(r) for r in self.db.execute(
                "SELECT * FROM cache_events WHERE probe_id=? ORDER BY id", (probe_id,)).fetchall()]
            archives = self.list_archives(probe_id)
            jobs = [dict(r) for r in self.db.execute(
                "SELECT * FROM jobs WHERE probe_id=? ORDER BY created_at", (probe_id,)).fetchall()]
            events = [dict(r) for r in self.db.execute(
                "SELECT id,ts,kind,message,data_json FROM events WHERE probe_id=? ORDER BY id",
                (probe_id,)).fetchall()]
            crow = self.db.execute("SELECT * FROM cache_entries WHERE probe_id=? "
                                   "ORDER BY produced_at DESC LIMIT 1", (probe_id,)).fetchone()
            cache = dict(crow) if crow else None
        return {"probe_id": probe_id, "version": self.effective_version(),
                "attempts": attempts, "checkpoints": checkpoints, "stage_runs": stage_runs,
                "cache": cache, "cache_events": cache_events, "archives": archives,
                "jobs": jobs, "events": events}

    def list_probes(self) -> list[dict]:
        with self.lock:
            rows = self.db.execute(
                "SELECT probe_id, COUNT(*) AS attempt_count, MAX(seq) AS max_seq, "
                "MAX(started_at) AS last_activity FROM attempts GROUP BY probe_id "
                "ORDER BY last_activity DESC").fetchall()
            out = []
            for r in rows:
                pid = r["probe_id"]
                last_att = self.db.execute(
                    "SELECT client_seen,http_status,trigger FROM attempts WHERE probe_id=? "
                    "ORDER BY seq DESC LIMIT 1", (pid,)).fetchone()
                cp = self.db.execute(
                    "SELECT stage,status FROM checkpoints WHERE probe_id=?", (pid,)).fetchall()
                ca = self.db.execute(
                    "SELECT produced_by_version,produced_by_attempt,hit_count FROM cache_entries "
                    "WHERE probe_id=?", (pid,)).fetchone()
                ar = self.db.execute(
                    "SELECT COUNT(*) AS n, SUM(delivered) AS delivered_n FROM archives "
                    "WHERE probe_id=?", (pid,)).fetchone()
                jb = self.db.execute(
                    "SELECT status FROM jobs WHERE probe_id=? ORDER BY created_at DESC LIMIT 1",
                    (pid,)).fetchone()
                out.append({
                    "probe_id": pid,
                    "attempt_count": r["attempt_count"],
                    "last_activity": r["last_activity"],
                    "latest_client_seen": last_att["client_seen"] if last_att else None,
                    "latest_http_status": last_att["http_status"] if last_att else None,
                    "latest_trigger": last_att["trigger"] if last_att else None,
                    "checkpoints": [dict(x) for x in cp],
                    "cache": dict(ca) if ca else None,
                    "archives_total": ar["n"] if ar else 0,
                    "archives_delivered": ar["delivered_n"] if ar else 0,
                    "latest_job_status": jb["status"] if jb else None,
                })
        return out


# --------------------------------------------------------------------------- #
# 管线
# --------------------------------------------------------------------------- #
def derive_metrics(seed: str) -> dict:
    h = hashlib.sha256(f"collect::{seed}".encode("utf-8")).digest()
    vals = [int.from_bytes(h[i:i + 2], "big") / 65535 for i in range(0, 8, 2)]
    return {
        "samples": 128,
        "latency_p50_ms": round(18 + vals[0] * 40, 1),
        "latency_p95_ms": round(60 + vals[1] * 120, 1),
        "error_rate": round(vals[2] * 0.04, 4),
        "throughput_qps": round(200 + vals[3] * 800, 1),
    }


def analyze_payload(version: str, seed: str, metrics: dict) -> dict:
    h = hashlib.sha256(f"analyze::{seed}".encode("utf-8")).digest()
    score = int.from_bytes(h[0:2], "big") / 65535
    if version.startswith("2.3"):
        # 变更后的 analyzer-v2：输出新结构与特征
        features = [
            {"name": "latency_budget", "value": round(metrics["latency_p95_ms"] / 200, 3)},
            {"name": "error_pressure", "value": round(metrics["error_rate"] * 25, 3)},
            {"name": "throughput_headroom", "value": round(metrics["throughput_qps"] / 1000, 3)},
            {"name": "seed_signal", "value": round(score, 3)},
        ]
        verdict = "review" if score > 0.72 else "normal"
        return {"analyzer": "analyzer-v2", "verdict": verdict, "score": round(score, 4),
                "features": features, "mode": "pointwise-delivery"}
    # 变更前 rules-v1：旧响应结构
    return {"analyzer": "rules-v1", "verdict": "normal" if score < 0.9 else "review",
            "score": round(score * 0.5, 4), "rule_hits": [seed[:8]], "legacy": True}


def build_success_body(*, probe_id: str, attempt_id: str, payload: dict,
                       version: str, outputs: dict, archive_id: str) -> dict:
    seed = str(payload.get("seed", probe_id))
    analysis = outputs["analyze"]
    body = {
        "probe_id": probe_id,
        "request_id": attempt_id,
        "service": "probe-inspection-synth",
        "service_version": version,
        "seed": seed,
        "stages": STAGES,
        "validate": outputs["validate"],
        "collect": outputs["collect"],
        "analysis": analysis,
        "archive_id": archive_id,
        "generated_at": iso_now(),
    }
    if not version.startswith("2.3"):
        # 旧版对外响应形态（字段名与新栈不同），便于缓存旧结果一眼可辨
        body = {
            "probe_id": probe_id,
            "request_id": attempt_id,
            "service_version": LEGACY_VERSION,
            "analyzer": analysis["analyzer"],
            "verdict": analysis["verdict"],
            "score": analysis["score"],
            "seed": seed,
            "legacy_result": {"rule_hits": analysis.get("rule_hits", []),
                              "metrics": outputs["collect"]["metrics"]},
            "generated_at": iso_now(),
        }
    return body


class Pipeline:
    """一次尝试的点式阶段执行器。scope 记录本次真实处理范围。"""

    def __init__(self, svc: SynthService, *, attempt_id: str, probe_id: str,
                 payload: dict, plan_stages: list[str], reused: dict[str, dict],
                 reuse_archive: dict | None, background: bool,
                 reused_outputs: dict[str, dict] | None = None):
        self.svc = svc
        self.aid = attempt_id
        self.pid = probe_id
        self.payload = payload or {}
        self.plan_stages = plan_stages
        self.reused = reused            # stage -> checkpoint row（跳过、复用）
        self.reuse_archive = reuse_archive
        self.background = background
        self.scope: list[dict] = []
        # 复用阶段的产物预先灌入，使被重跑的下游阶段（如 analyze/deliver）可消费
        self.outputs: dict[str, dict] = dict(reused_outputs or {})
        self.archive: dict | None = None
        self.drop_requested = False

    def run(self) -> dict:
        svc = self.svc
        # 先把复用阶段写入 scope（不执行、不产生新 stage_runs）
        for stage in STAGES:
            if stage in self.reused:
                cp = self.reused[stage]
                self.scope.append({"stage": stage, "name_cn": STAGE_CN[stage],
                                   "executed": False, "status": "reused",
                                   "reused_from_attempt": cp.get("produced_by_attempt"),
                                   "output_ref": cp.get("output_ref"),
                                   "ms": 0})
                svc.event(self.pid, self.aid, "stage.reuse",
                           f"阶段 {stage} 复用检查点（来自 {cp.get('produced_by_attempt')}）")
        for stage in self.plan_stages:
            self._run_stage(stage)
            if self._failed:
                return self._error_result()
        return self._success_result()

    _failed = False
    _error: dict | None = None

    def _run_stage(self, stage: str) -> None:
        svc = self.svc
        started = time.time()
        svc.upsert_checkpoint(self.pid, stage, "running", self.aid)
        svc.add_stage_run(probe_id=self.pid, attempt_id=self.aid, stage=stage,
                          status="running", started=started, finished=None)
        svc.event(self.pid, self.aid, "stage.start", f"阶段 {stage} 开始执行")
        time.sleep(0.10)  # 让检查点/后台部分写窗口可观测

        # 故障注入（按阶段匹配）
        fault = svc.take_fault(self.pid, stage)
        if fault and fault.get("kind") == "raise":
            msg = fault.get("message") or f"{STAGE_CN[stage]}({stage}) 注入异常：服务变更后回归"
            fin = time.time()
            detail = f"{type(fault).__name__ if False else 'StageFault'}: {msg}"
            svc.add_stage_run(probe_id=self.pid, attempt_id=self.aid, stage=stage,
                              status="failed", started=started, finished=fin, detail=msg)
            svc.upsert_checkpoint(self.pid, stage, "failed", self.aid)
            svc.event(self.pid, self.aid, "stage.failed", f"阶段 {stage} 失败: {msg}",
                      {"fault": fault})
            self._failed = True
            self._error = {"stage": stage, "kind": "STAGE_EXCEPTION", "message": msg}
            self.scope.append({"stage": stage, "name_cn": STAGE_CN[stage],
                               "executed": True, "status": "failed",
                               "ms": int((fin - started) * 1000), "detail": msg})
            return
        if fault and fault.get("kind") == "crash":
            # 模拟后台 worker 崩溃：阶段停在 running，不写终态
            svc.add_stage_run(probe_id=self.pid, attempt_id=self.aid, stage=stage,
                              status="running", started=started, finished=None,
                              detail="worker 崩溃（模拟），阶段未写出终态")
            svc.event(self.pid, self.aid, "worker.crash",
                      f"后台 worker 在阶段 {stage} 崩溃，检查点停留在 running", {"fault": fault})
            raise SimulatedWorkerCrash(f"worker crashed at stage {stage}")

        try:
            out = STAGE_FUNCS[stage](self)
        except SimulatedWorkerCrash:
            raise
        except Exception as e:  # 管线自身意外错误也按系统异常处理
            fin = time.time()
            msg = f"{type(e).__name__}: {e}"
            svc.add_stage_run(probe_id=self.pid, attempt_id=self.aid, stage=stage,
                              status="failed", started=started, finished=fin, detail=msg)
            svc.upsert_checkpoint(self.pid, stage, "failed", self.aid)
            svc.event(self.pid, self.aid, "stage.failed", f"阶段 {stage} 异常: {msg}")
            self._failed = True
            self._error = {"stage": stage, "kind": "STAGE_EXCEPTION", "message": msg}
            self.scope.append({"stage": stage, "name_cn": STAGE_CN[stage],
                               "executed": True, "status": "failed",
                               "ms": int((fin - started) * 1000), "detail": msg})
            return

        fin = time.time()
        out_text = canonical_json(out)
        oh = sha256_text(out_text)
        ref = f"artifact:{self.pid}/{stage}/{oh[:12]}"
        self.outputs[stage] = out
        svc.save_stage_output(self.pid, stage, self.aid, out, oh)
        svc.add_stage_run(probe_id=self.pid, attempt_id=self.aid, stage=stage,
                          status="succeeded", started=started, finished=fin,
                          output_hash=oh, output_ref=ref)
        svc.upsert_checkpoint(self.pid, stage, "succeeded", self.aid,
                              output_hash=oh, output_ref=ref)
        svc.event(self.pid, self.aid, "stage.ok",
                  f"阶段 {stage} 成功（{int((fin-started)*1000)}ms）", {"output_hash": oh})
        self.scope.append({"stage": stage, "name_cn": STAGE_CN[stage],
                           "executed": True, "status": "succeeded",
                           "ms": int((fin - started) * 1000),
                           "output_hash": oh, "output_ref": ref})

    # -- 各阶段实现 --------------------------------------------------------- #
    def stage_validate(self) -> dict:
        payload = self.payload
        if not isinstance(payload, dict):
            raise ValueError("payload 必须是对象")
        seed = str(payload.get("seed", self.pid))
        raw = canonical_json(payload)
        return {"valid": True, "payload_sha256": sha256_text(raw), "seed": seed,
                "has_seed": "seed" in payload}

    def stage_collect(self) -> dict:
        seed = self.outputs["validate"]["seed"]
        return {"metrics": derive_metrics(seed), "source": "synthetic-telemetry"}

    def stage_analyze(self) -> dict:
        seed = self.outputs["validate"]["seed"]
        metrics = self.outputs["collect"]["metrics"]
        return analyze_payload(self.svc.effective_version(), seed, metrics)

    def stage_deliver(self) -> dict:
        svc = self.svc
        version = svc.effective_version()
        if self.reuse_archive is not None:
            # 点式重跑 deliver：直接取回上次归档的原始响应，原样重新投递
            arc = self.reuse_archive
            body_text = arc["body"]
            headers = json.loads(arc["headers_json"] or "{}")
            self.archive = arc
            return {"reused_archive_id": arc["archive_id"],
                    "reused_attempt_id": arc["attempt_id"],
                    "body_hash": arc["body_hash"], "redelivery": True}
        archive_id = short_id("arc")
        body_obj = build_success_body(probe_id=self.pid, attempt_id=self.aid,
                                      payload=self.payload, version=version,
                                      outputs=self.outputs, archive_id=archive_id)
        body_text = json.dumps(body_obj, ensure_ascii=False, indent=2)
        headers = {
            "Content-Type": "application/json; charset=utf-8",
            "X-Service-Version": version,
            "X-Probe-Id": self.pid,
            "X-Archive-Id": archive_id,
        }
        arc = svc.archive_response(probe_id=self.pid, attempt_id=self.aid, kind="success",
                                   status_code=200, headers=headers, body=body_text,
                                   delivered=0, archive_id=archive_id)
        self.archive = arc
        return {"archive_id": archive_id, "body_hash": arc["body_hash"], "delivered_pending": True}

    # -- 结果组装 ----------------------------------------------------------- #
    def _success_result(self) -> dict:
        svc = self.svc
        if self.reuse_archive is not None:
            arc = self.archive
            body_text = arc["body"]
            base_headers = json.loads(arc["headers_json"] or "{}")
            status = arc["status_code"]
        else:
            arc = self.archive
            body_text = arc["body"]
            base_headers = json.loads(arc["headers_json"] or "{}")
            status = 200
        executed = [s["stage"] for s in self.scope if s.get("executed")]
        reused = [s["stage"] for s in self.scope if s.get("status") == "reused"]
        headers = dict(base_headers)
        headers["X-Stage-Scope"] = ",".join(executed) if executed else "-"
        headers["X-Reused-Stages"] = ",".join(reused) if reused else "-"
        # 投递传输环节故障（ack 丢失）——在归档之后、确认/缓存之前
        fault = svc.take_fault(self.pid, "deliver_transport")
        drop = bool(fault and fault.get("kind") == "drop_ack")
        return {"ok": True, "status": status, "body_text": body_text, "headers": headers,
                "scope": self.scope, "executed_stages": executed, "reused_stages": reused,
                "archive_id": self.archive["archive_id"], "drop_requested": drop,
                "reused_archive": self.reuse_archive is not None}

    def _error_result(self) -> dict:
        svc = self.svc
        err = self._error or {"stage": "unknown", "message": "unknown"}
        version = svc.effective_version()
        body_obj = {
            "error": {"code": "STAGE_EXCEPTION", "stage": err["stage"],
                      "stage_cn": STAGE_CN.get(err["stage"], err["stage"]),
                      "type": err.get("kind", "StageFault"), "message": err["message"]},
            "probe_id": self.pid, "request_id": self.aid,
            "service_version": version, "generated_at": iso_now(),
        }
        body_text = json.dumps(body_obj, ensure_ascii=False, indent=2)
        headers = {"Content-Type": "application/json; charset=utf-8",
                   "X-Service-Version": version, "X-Probe-Id": self.pid}
        arc = svc.archive_response(probe_id=self.pid, attempt_id=self.aid, kind="error",
                                   status_code=500, headers=headers, body=body_text, delivered=1)
        executed = [s["stage"] for s in self.scope if s.get("executed")]
        reused = [s["stage"] for s in self.scope if s.get("status") == "reused"]
        headers["X-Stage-Scope"] = ",".join(executed)
        headers["X-Reused-Stages"] = ",".join(reused) if reused else "-"
        return {"ok": False, "status": 500, "body_text": body_text, "headers": headers,
                "scope": self.scope, "executed_stages": executed, "reused_stages": reused,
                "archive_id": arc["archive_id"], "drop_requested": False,
                "error": err}


STAGE_FUNCS = {
    "validate": Pipeline.stage_validate,
    "collect": Pipeline.stage_collect,
    "analyze": Pipeline.stage_analyze,
    "deliver": Pipeline.stage_deliver,
}


def plan_pointwise(svc: SynthService, probe_id: str, explicit_from: str | None,
                   latest_attempt: dict | None) -> tuple[list[str], dict[str, dict], dict | None, str]:
    """决定本次重跑要执行哪些阶段、复用哪些检查点、是否复用未送达归档。

    返回 (plan_stages, reused_checkpoints, reuse_archive, chosen_from)。
    """
    cps = {c["stage"]: c for c in svc.get_checkpoints(probe_id)}
    if explicit_from:
        idx = STAGES.index(explicit_from) if explicit_from in STAGES else 0
        chosen = explicit_from
    else:
        # 自动点式规划：优先找第一个未成功的检查点（failed/running/missing）
        chosen = None
        for s in STAGES:
            cp = cps.get(s)
            if cp is None or cp["status"] != "succeeded":
                chosen = s
                break
        if chosen is None:
            # 所有阶段检查点都成功：若最近一次尝试未确认（投递丢包），只补 deliver
            if latest_attempt and latest_attempt.get("client_seen") == "transport_drop":
                chosen = "deliver"
            elif latest_attempt and latest_attempt.get("http_status") == 200:
                chosen = "deliver"  # 显式点式重跑的兜底：重新确认投递
            else:
                chosen = "deliver"
        idx = STAGES.index(chosen)

    plan_stages = STAGES[idx:]
    reused = {s: cps[s] for s in STAGES[:idx]
              if s in cps and cps[s]["status"] == "succeeded"}
    reuse_archive = None
    if chosen == "deliver":
        # 存在未送达的成功归档时，deliver 原样复用它（追回原始响应的再投递）
        arc = svc.latest_archive(probe_id, kind="success", prefer_undelivered=True)
        if arc and not arc["delivered"]:
            reuse_archive = arc
    return plan_stages, reused, reuse_archive, chosen


# --------------------------------------------------------------------------- #
# HTTP 处理器
# --------------------------------------------------------------------------- #
class Handler(BaseHTTPRequestHandler):
    server_version = "SynthProbeInspect/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:  # 访问日志进 server.log
        try:
            print(f"[{iso_now()}] {self.address_string()} {fmt % args}", flush=True)
        except Exception:
            pass

    @property
    def svc(self) -> SynthService:
        return self.server.svc  # type: ignore[attr-defined]

    # -- 基础收发 ----------------------------------------------------------- #
    def _send_json(self, status: int, obj: dict, headers: dict | None = None,
                   body_text: str | None = None) -> None:
        text = body_text if body_text is not None else json.dumps(
            obj, ensure_ascii=False, indent=2)
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or {}).items():
            self.send_header(k, str(v))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _send_static(self, rel: str) -> None:
        rel = rel.lstrip("/")
        target = (UI_DIR / rel).resolve()
        try:
            target.relative_to(UI_DIR.resolve())
        except ValueError:
            self._send_json(403, {"error": "forbidden"})
            return
        if target.is_dir() or not target.exists():
            target = UI_DIR / "index.html"
        ctype = {".html": "text/html; charset=utf-8", ".js": "application/javascript; "
                 "charset=utf-8", ".css": "text/css; charset=utf-8",
                 ".svg": "image/svg+xml", ".json": "application/json; charset=utf-8"}[
            target.suffix] if target.suffix in (".html", ".js", ".css", ".svg", ".json") \
            else "application/octet-stream"
        data = target.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _read_json_body(self) -> dict:
        length = int(self.headers.get("Content-Length", 0) or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            obj = json.loads(raw.decode("utf-8"))
            return obj if isinstance(obj, dict) else {}
        except json.JSONDecodeError:
            return {}

    def _drop_connection(self) -> None:
        """模拟响应在投递环节丢失：不发任何 HTTP 响应，直接断开。"""
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.connection.close()
        except OSError:
            pass

    # -- 路由 --------------------------------------------------------------- #
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            if path in ("/", "/ui", "/ui/"):
                self._send_static("index.html")
            elif path.startswith("/ui/"):
                self._send_static(path[len("/ui/"):])
            elif path == "/healthz":
                self._send_json(200, {"ok": True, "service": "probe-inspection-synth",
                                      "version": self.svc.effective_version(),
                                      "time": iso_now()})
            elif path == "/api/probes":
                self._send_json(200, {"probes": self.svc.list_probes()})
            elif path.startswith("/api/probes/") and path.endswith("/state"):
                pid = path[len("/api/probes/"):-len("/state")]
                self._send_json(200, self.svc.probe_state(pid))
            elif path.startswith("/api/probes/") and path.endswith("/original-response"):
                pid = path[len("/api/probes/"):-len("/original-response")]
                arc = self.svc.latest_archive(pid, kind="success", prefer_undelivered=True) \
                    or self.svc.latest_archive(pid)
                if not arc:
                    self._send_json(404, {"error": "no archive for probe", "probe_id": pid})
                else:
                    self._send_json(200, self._archive_view(arc))
            elif path.startswith("/api/archives/"):
                aid = path[len("/api/archives/"):]
                arc = self.svc.get_archive(aid)
                if not arc:
                    self._send_json(404, {"error": "archive not found", "archive_id": aid})
                else:
                    self._send_json(200, self._archive_view(arc))
            elif path.startswith("/api/jobs/"):
                jid = path[len("/api/jobs/"):]
                job = self.svc.get_job(jid)
                if not job:
                    self._send_json(404, {"error": "job not found", "job_id": jid})
                else:
                    self._send_json(200, job)
            elif path == "/api/control/state":
                self._send_json(200, self.svc.control_state())
            elif path == "/favicon.ico":
                self.send_response(204)
                self.end_headers()
            else:
                self._send_json(404, {"error": "not found", "path": path})
        except Exception as e:  # 处理器兜底，避免线程静默死亡
            try:
                self._send_json(500, {"error": "handler_internal", "message": f"{type(e).__name__}: {e}"})
            except Exception:
                pass

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json_body()
            if path == "/api/probes":
                self._handle_dispatch(body)
            elif re.fullmatch(r"/api/probes/[^/]+/rerun", path):
                pid = path[len("/api/probes/"):-len("/rerun")]
                self._handle_rerun(pid, body)
            elif path == "/control/reset":
                self.svc.reset_all()
                self._send_json(200, {"ok": True, "reset_at": iso_now()})
            elif path == "/control/version":
                ver = str(body.get("version", "")).strip()
                if not ver:
                    self._send_json(400, {"error": "version required"})
                    return
                self.svc.version_override = ver
                self.svc.event(None, None, "control.version", f"服务版本覆盖为 {ver}")
                self._send_json(200, {"ok": True, "version": ver})
            elif path == "/control/faults":
                pid = body.get("probe_id")
                if body.get("clear_all"):
                    self.svc.clear_faults(None)
                elif body.get("clear") and pid:
                    self.svc.clear_faults(str(pid))
                elif pid and isinstance(body.get("rules"), list):
                    self.svc.set_faults(str(pid), body["rules"])
                else:
                    self._send_json(400, {"error": "need probe_id+rules or clear/clear_all"})
                    return
                self._send_json(200, {"ok": True, "control": self.svc.control_state()})
            else:
                self._send_json(404, {"error": "not found", "path": path})
        except Exception as e:
            try:
                self._send_json(500, {"error": "handler_internal",
                                     "message": f"{type(e).__name__}: {e}"})
            except Exception:
                pass

    # -- 归档视图（界面"原始响应"与 API 共用） ------------------------------ #
    @staticmethod
    def _archive_view(arc: dict) -> dict:
        headers = {}
        try:
            headers = json.loads(arc.get("headers_json") or "{}")
        except json.JSONDecodeError:
            pass
        try:
            parsed_body = json.loads(arc["body"])
        except (json.JSONDecodeError, TypeError):
            parsed_body = None
        reason = {200: "OK", 500: "Internal Server Error"}.get(arc["status_code"], "OK")
        raw_response = (f"HTTP/1.1 {arc['status_code']} {reason}\n"
                       + "".join(f"{k}: {v}\n" for k, v in headers.items())
                       + "\n" + arc["body"])
        return {"archive_id": arc["archive_id"], "probe_id": arc["probe_id"],
                "attempt_id": arc["attempt_id"], "kind": arc["kind"],
                "status_code": arc["status_code"], "headers": headers,
                "body_text": arc["body"], "body_json": parsed_body,
                "body_hash": arc["body_hash"], "produced_at": arc["produced_at"],
                "produced_at_iso": datetime.fromtimestamp(
                    arc["produced_at"], CN_TZ).isoformat(timespec="seconds"),
                "delivered": bool(arc["delivered"]),
                "redelivered_by": arc.get("redelivered_by"),
                "raw_response": raw_response}

    # -- 探测分发（带缓存闸门） --------------------------------------------- #
    def _client_attempt_id(self, body: dict) -> str:
        aid = self.headers.get("X-Attempt-Id") or body.get("attempt_id")
        if aid and ATTEMPT_ID_RE.match(str(aid)):
            return str(aid)
        return short_id("att")

    def _send_cached(self, attempt: dict, entry: dict) -> None:
        self.svc.record_cache_hit(entry["cache_key"])
        self.svc.cache_event(entry["probe_id"], attempt["attempt_id"], "HIT",
                             f"命中缓存 {entry['cache_key']}，产出尝试 "
                             f"{entry['produced_by_attempt']}@{entry['produced_by_version']}")
        headers = json.loads(entry.get("headers_json") or "{}")
        headers["X-Cache"] = "HIT"
        headers["X-Cache-Key"] = entry["cache_key"]
        headers["X-Cache-Produced-By"] = entry["produced_by_attempt"]
        headers["X-Cache-Produced-Version"] = entry["produced_by_version"]
        headers["X-Cache-Cached-At"] = datetime.fromtimestamp(
            entry["produced_at"], CN_TZ).isoformat(timespec="seconds")
        headers["X-Request-Id"] = attempt["attempt_id"]
        headers["X-Stage-Scope"] = "-"
        headers["X-Processing-Scope"] = "cache-short-circuit"
        self.svc.update_attempt(attempt["attempt_id"], finished_at=self.svc.now(),
                                client_seen="http_200", http_status=200,
                                scope=[], executed_stages=[], reused_stages=[],
                                cache_event="HIT", cache_key=entry["cache_key"],
                                cache_producer_attempt=entry["produced_by_attempt"],
                                cache_producer_version=entry["produced_by_version"],
                                produced_body=entry["body"],
                                response_headers=headers)
        self._send_json(200, None, headers=headers, body_text=entry["body"])

    def _handle_dispatch(self, body: dict) -> None:
        svc = self.svc
        pid = str(body.get("probe_id") or self.headers.get("X-Probe-Id") or "").strip()
        if not pid or not ATTEMPT_ID_RE.match(pid):
            self._send_json(400, {"error": "probe_id required (letters/digits/._-)"})
            return
        payload = body.get("payload") if isinstance(body.get("payload"), dict) else {"seed": pid}
        aid = self._client_attempt_id(body)
        execution = str(body.get("execution") or self.headers.get("X-Execution")
                        or "sync").lower()
        bypass = str(self.headers.get("X-Cache-Bypass", "")).lower() in ("1", "true", "yes") \
            or bool(body.get("bypass_cache"))

        attempt = svc.create_attempt(attempt_id=aid, probe_id=pid, trigger="dispatch",
                                     channel=execution, payload=payload,
                                     parent_attempt_id=None, rerun_from_stage=None,
                                     bypass_cache=bypass)
        svc.event(pid, aid, "request.received",
                  f"收到探测请求 execution={execution} bypass={bypass}")

        key = svc.cache_key(pid)
        entry = None if bypass else svc.get_cache(key)
        if entry is not None:
            self._send_cached(attempt, entry)
            return
        svc.cache_event(pid, aid, "BYPASS" if bypass else "MISS",
                        "绕过缓存" if bypass else f"缓存未命中 {key}，进入阶段管线")

        if execution == "background":
            job_id = short_id("job")
            svc.create_job(job_id, pid, aid)
            svc.update_attempt(aid, client_seen="accepted_202", http_status=202,
                               cache_event="BYPASS" if bypass else "MISS", cache_key=key)
            t = threading.Thread(target=self._background_worker,
                                 args=(job_id, aid, pid, payload, bypass),
                                 name=f"probe-worker-{pid}", daemon=True)
            t.start()
            self._send_json(202, {"accepted": True, "probe_id": pid, "attempt_id": aid,
                                  "job_id": job_id, "status": "queued",
                                  "state_url": f"/api/probes/{pid}/state",
                                  "job_url": f"/api/jobs/{job_id}"},
                            headers={"X-Request-Id": aid, "X-Job-Id": job_id})
            return

        self._run_sync_and_respond(aid, pid, payload, plan_stages=list(STAGES),
                                    reused={}, reuse_archive=None,
                                    reused_outputs={},
                                    trigger="dispatch", bypass=bypass, key=key)

    def _handle_rerun(self, pid: str, body: dict) -> None:
        svc = self.svc
        if not ATTEMPT_ID_RE.match(pid):
            self._send_json(400, {"error": "bad probe_id"})
            return
        aid = self._client_attempt_id(body)
        mode = str(body.get("mode") or "pointwise").lower()
        explicit_from = body.get("from_stage")
        if explicit_from is not None:
            explicit_from = str(explicit_from)
            if explicit_from not in STAGES:
                self._send_json(400, {"error": f"from_stage must be one of {STAGES}"})
                return
        bypass = bool(body.get("bypass_cache")) or \
            str(self.headers.get("X-Cache-Bypass", "")).lower() in ("1", "true", "yes")
        execution = str(body.get("execution") or "sync").lower()

        state = svc.probe_state(pid)
        latest = state["attempts"][-1] if state["attempts"] else None
        parent = body.get("parent_attempt_id") or (latest["attempt_id"] if latest else None)
        plan_stages, reused, reuse_archive, chosen = plan_pointwise(
            svc, pid, explicit_from if mode == "pointwise" else None, latest)
        if mode == "full":
            plan_stages, reused, reuse_archive, chosen = list(STAGES), {}, None, None
        reused_outputs = svc.load_stage_outputs(pid, reused)

        payload = {}
        if latest and latest.get("payload_json"):
            try:
                payload = json.loads(latest["payload_json"])
            except json.JSONDecodeError:
                payload = {}
        if isinstance(body.get("payload"), dict):
            payload = body["payload"]

        svc.create_attempt(attempt_id=aid, probe_id=pid, trigger="rerun",
                           channel=execution, payload=payload or {"seed": pid},
                           parent_attempt_id=parent, rerun_from_stage=chosen,
                           bypass_cache=bypass)
        svc.event(pid, aid, "rerun.planned",
                  f"点式重跑 from={chosen} 执行={plan_stages} 复用={list(reused)} "
                  f"复用归档={bool(reuse_archive)} mode={mode}",
                  {"plan": plan_stages, "reused": list(reused), "from_stage": chosen})

        key = svc.cache_key(pid)
        if execution == "background":
            job_id = short_id("job")
            svc.create_job(job_id, pid, aid)
            svc.update_attempt(aid, client_seen="accepted_202", http_status=202,
                               cache_event="RERUN", cache_key=key)
            t = threading.Thread(target=self._background_worker,
                                 args=(job_id, aid, pid, payload or {"seed": pid}, bypass,
                                       plan_stages, reused, reuse_archive, reused_outputs),
                                 name=f"probe-rerun-worker-{pid}", daemon=True)
            t.start()
            self._send_json(202, {"accepted": True, "probe_id": pid, "attempt_id": aid,
                                  "job_id": job_id, "from_stage": chosen,
                                  "plan_stages": plan_stages, "reused_stages": list(reused),
                                  "job_url": f"/api/jobs/{job_id}"},
                            headers={"X-Request-Id": aid, "X-Job-Id": job_id,
                                     "X-Rerun-From-Stage": chosen or "-"})
            return

        self._run_sync_and_respond(aid, pid, payload or {"seed": pid},
                                   plan_stages=plan_stages, reused=reused,
                                   reuse_archive=reuse_archive,
                                   reused_outputs=reused_outputs,
                                   trigger="rerun",
                                   bypass=bypass, key=key, chosen=chosen)

    # -- 同步执行并回写 HTTP 响应 ------------------------------------------ #
    def _run_sync_and_respond(self, aid: str, pid: str, payload: dict, *,
                              plan_stages: list[str], reused: dict,
                              reuse_archive: dict | None, trigger: str,
                              bypass: bool, key: str, chosen: str | None = None,
                              reused_outputs: dict | None = None) -> None:
        svc = self.svc
        pipeline = Pipeline(svc, attempt_id=aid, probe_id=pid, payload=payload,
                            plan_stages=plan_stages, reused=reused,
                            reuse_archive=reuse_archive, background=False,
                            reused_outputs=reused_outputs)
        try:
            result = pipeline.run()
        except SimulatedWorkerCrash as e:
            # 同步路径下的 crash 也按系统异常落账（正常不会用于同步场景）
            svc.update_attempt(aid, finished_at=svc.now(), client_seen="http_500",
                                http_status=500,
                                scope=pipeline.scope, executed_stages=pipeline.plan_stages,
                                reused_stages=list(reused), cache_event="MISS", cache_key=key,
                                note=f"worker crash: {e}")
            self._send_json(500, {"error": {"code": "WORKER_CRASH", "message": str(e)},
                                  "probe_id": pid, "request_id": aid})
            return

        svc.update_attempt(aid, finished_at=svc.now(), scope=result["scope"],
                            executed_stages=result["executed_stages"],
                            reused_stages=result["reused_stages"],
                            cache_event=("BYPASS" if bypass else
                                         ("RERUN" if trigger == "rerun" else "MISS")),
                            cache_key=key, produced_body=result["body_text"],
                            response_headers=result["headers"])

        if not result["ok"]:
            svc.update_attempt(aid, client_seen="http_500", http_status=500)
            self._send_json(500, None, headers=result["headers"], body_text=result["body_text"])
            return

        # 成功产出：检查投递丢包故障
        if result["drop_requested"]:
            svc.update_attempt(aid, client_seen="transport_drop", http_status=None,
                                note="响应在投递环节丢失（注入 drop_ack）；原始响应已归档")
            svc.event(pid, aid, "delivery.drop",
                      "投递确认丢失：客户端无响应；归档保留原始响应，缓存未写入")
            # 连接级丢包：不发 HTTP 响应
            self._drop_connection()
            return

        # 正常确认投递：归档置 delivered，写缓存
        arc_id = result["archive_id"]
        if result.get("reused_archive"):
            svc.mark_archive_delivered(arc_id, aid)
        else:
            arc = svc.get_archive(arc_id)
            if arc:
                svc.mark_archive_delivered(arc_id, aid)
        cache_headers = {k: v for k, v in result["headers"].items()
                         if k not in ("X-Cache", "X-Request-Id")}
        cache_headers["X-Request-Id"] = aid
        svc.put_cache(probe_id=pid, attempt_id=aid, status_code=result["status"],
                       body=result["body_text"], headers=cache_headers,
                       version=svc.effective_version())
        svc.cache_event(pid, aid, "SET",
                        f"确认投递并写入缓存 {key}（版本 {svc.effective_version()}）")
        svc.update_attempt(aid, client_seen="http_200", http_status=result["status"])
        out_headers = dict(result["headers"])
        out_headers["X-Cache"] = "MISS" if trigger == "dispatch" and not bypass else (
            "BYPASS" if bypass else "RERUN")
        out_headers["X-Request-Id"] = aid
        if chosen:
            out_headers["X-Rerun-From-Stage"] = chosen
        self._send_json(result["status"], None, headers=out_headers,
                        body_text=result["body_text"])

    # -- 后台 worker --------------------------------------------------------- #
    def _background_worker(self, job_id: str, aid: str, pid: str, payload: dict,
                           bypass: bool, plan_stages: list[str] | None = None,
                           reused: dict | None = None,
                           reuse_archive: dict | None = None,
                           reused_outputs: dict | None = None) -> None:
        svc = self.svc
        svc.update_job(job_id, "running", "worker 开始执行")
        if plan_stages is None:
            # 首次后台分发：全量阶段
            plan_stages, reused, reuse_archive = list(STAGES), {}, None
        pipeline = Pipeline(svc, attempt_id=aid, probe_id=pid, payload=payload,
                            plan_stages=plan_stages, reused=reused or {},
                            reuse_archive=reuse_archive, background=True,
                            reused_outputs=reused_outputs)
        try:
            result = pipeline.run()
        except SimulatedWorkerCrash as e:
            svc.update_job(job_id, "failed", f"worker 崩溃: {e}")
            svc.update_attempt(aid, finished_at=svc.now(), scope=pipeline.scope,
                                executed_stages=[s["stage"] for s in pipeline.scope
                                                 if s.get("executed")],
                                reused_stages=[s["stage"] for s in pipeline.scope
                                               if s.get("status") == "reused"],
                                client_seen="background_failed", http_status=None,
                                note=f"后台 worker 崩溃: {e}")
            svc.event(pid, aid, "job.failed", f"任务 {job_id} 失败（部分状态已写出）")
            return
        if not result["ok"]:
            svc.update_job(job_id, "failed",
                           f"阶段 {result['error']['stage']} 异常: {result['error']['message']}")
            svc.update_attempt(aid, finished_at=svc.now(), scope=result["scope"],
                                executed_stages=result["executed_stages"],
                                reused_stages=result["reused_stages"],
                                client_seen="background_failed", http_status=500,
                                produced_body=result["body_text"],
                                response_headers=result["headers"])
            return
        # 后台成功：归档确认 + 写缓存（轮询方通过 state/archive 取结果）
        arc_id = result["archive_id"]
        svc.mark_archive_delivered(arc_id, aid)
        cache_headers = {k: v for k, v in result["headers"].items()
                         if k not in ("X-Cache", "X-Request-Id")}
        cache_headers["X-Request-Id"] = aid
        svc.put_cache(probe_id=pid, attempt_id=aid, status_code=200,
                       body=result["body_text"], headers=cache_headers,
                       version=svc.effective_version())
        svc.cache_event(pid, aid, "SET", f"后台任务完成并写缓存 {svc.cache_key(pid)}")
        svc.update_job(job_id, "succeeded", "全部阶段完成，结果已归档并写缓存")
        svc.update_attempt(aid, finished_at=svc.now(), scope=result["scope"],
                            executed_stages=result["executed_stages"],
                            reused_stages=result["reused_stages"],
                            client_seen="background_succeeded", http_status=200,
                            produced_body=result["body_text"],
                            response_headers=result["headers"])


def main() -> None:
    ap = argparse.ArgumentParser(description="本地合成巡检目标服务")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=18080)
    ap.add_argument("--runtime-dir", default=str(BASE_DIR / "runtime"))
    args = ap.parse_args()

    runtime_dir = Path(args.runtime_dir)
    svc = SynthService(runtime_dir)
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    httpd.daemon_threads = True
    httpd.svc = svc  # Handler.svc 属性读取 self.server.svc
    print(f"[synth-service] UI      : http://{args.host}:{args.port}/ui/index.html", flush=True)
    print(f"[synth-service] health  : http://{args.host}:{args.port}/healthz", flush=True)
    print(f"[synth-service] runtime : {runtime_dir}", flush=True)
    print(f"[synth-service] version : {CURRENT_VERSION}", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
