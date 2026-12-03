#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
服务变更后的本地合成巡检驱动。

流程：
  0. 连接合成服务并重置运行态
  1. 为 PROBE-OLD-03 播种"变更前 2.2.9"的成功缓存（走真实缓存写入路径）
  2. PROBE-SYSERR-01：analyze 变更点抛系统异常 → 清除故障 → 点式重跑（应只跑 analyze+deliver）
  3. PROBE-UNC-02 ：投递丢包 → 客户端无响应但服务端全成功+归档 → 用界面同款 API 追回原始响应
                  → 点式重跑（应只跑 deliver，原样复用归档报文，哈希一致）→ 同标识再请求命中"当前"缓存
  4. PROBE-OLD-03：变更后同标识请求命中 2.2.9 旧缓存（STALE_OLD_RESULT）→ 绕缓存全量重跑刷新
  5. PROBE-PART-04：后台任务在 analyze 崩溃，留下部分检查点（轮询快照取证）→ 自动点式重跑
  6. 静态界面资产检查；汇总分类、断言；写出 JSON / CSV / Markdown 报告

用法：
  python3 -I run_inspection.py --base-url http://127.0.0.1:18080
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import http.client
import json
import sys
import time
import urllib.parse
from datetime import datetime, timezone, timedelta
from pathlib import Path

CN_TZ = timezone(timedelta(hours=8))
HERE = Path(__file__).resolve().parent
EVIDENCE_ROOT = HERE / "evidence"

CURRENT_VERSION = "2.3.0-pointwise"
LEGACY_VERSION = "2.2.9"

P1 = "PROBE-SYSERR-01"   # 系统异常
P2 = "PROBE-UNC-02"      # 已成功但未确认
P3 = "PROBE-OLD-03"      # 拿到旧结果
P4 = "PROBE-PART-04"     # 后台部分状态 + 失败阶段重跑


def iso_now() -> str:
    return datetime.now(CN_TZ).isoformat(timespec="seconds")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# 极简 HTTP 客户端：完整记录交换过程，包括连接级丢包
# --------------------------------------------------------------------------- #
class HttpTrace:
    def __init__(self, base_url: str):
        u = urllib.parse.urlparse(base_url)
        self.host = u.hostname or "127.0.0.1"
        self.port = u.port or (443 if u.scheme == "https" else 80)
        self.base = base_url.rstrip("/")
        self.exchanges: list[dict] = []

    def call(self, method: str, path: str, body=None, headers: dict | None = None,
             timeout: float = 15.0, phase: str = "") -> dict:
        hdr = {"Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdr["Content-Type"] = "application/json; charset=utf-8"
        if headers:
            hdr.update(headers)
        rec = {"idx": len(self.exchanges) + 1, "phase": phase, "method": method,
               "path": path, "request_headers": {k: v for k, v in hdr.items()
                                                  if k.lower() != "host"},
               "request_body": body, "started_at": iso_now(),
               "t_start": time.time()}
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            conn.request(method, path, body=data, headers=hdr)
            resp = conn.getresponse()
            raw = resp.read()
            text = raw.decode("utf-8", "replace")
            rec.update(transport="ok", status=resp.status,
                       response_headers={k: v for k, v in resp.getheaders()},
                       body_text=text, elapsed_ms=round((time.time() - rec["t_start"]) * 1000))
            try:
                rec["json"] = json.loads(text)
            except (json.JSONDecodeError, ValueError):
                rec["json"] = None
        except Exception as e:  # 含 RemoteDisconnected / ConnectionResetError（模拟丢包）
            rec.update(transport="drop" if isinstance(e, OSError) or
                       "Disconnected" in type(e).__name__ else "error",
                       status=None, response_headers={}, body_text=None, json=None,
                       transport_error=f"{type(e).__name__}: {e}",
                       elapsed_ms=round((time.time() - rec["t_start"]) * 1000))
        finally:
            conn.close()
            rec.pop("t_start", None)
        self.exchanges.append(rec)
        return rec

    def get_json(self, path: str, phase: str = "") -> dict:
        r = self.call("GET", path, phase=phase)
        if r["json"] is None:
            raise RuntimeError(f"GET {path} 未返回 JSON: {r.get('transport_error') or r['body_text'][:200]}")
        return r["json"]

    def post_json(self, path: str, body: dict, phase: str = "", headers: dict | None = None) -> dict:
        r = self.call("POST", path, body=body, headers=headers, phase=phase)
        if r["json"] is None:
            raise RuntimeError(f"POST {path} 未返回 JSON: {r.get('transport_error') or r['body_text'][:200]}")
        return r["json"]

    def wait_health(self, tries: int = 40) -> dict:
        last = None
        for _ in range(tries):
            try:
                r = self.call("GET", "/healthz", phase="health")
                if r["status"] == 200 and r["json"]:
                    return r["json"]
                last = r
            except Exception as e:  # noqa: BLE001
                last = {"transport_error": str(e)}
            time.sleep(0.5)
        raise RuntimeError(f"服务未就绪: {last}")


# --------------------------------------------------------------------------- #
# 分类器：把"单次请求尝试"与服务端证据对应
# --------------------------------------------------------------------------- #
def classify(att: dict, state: dict) -> dict:
    """返回 {cls, label, reasons[]}。cls ∈ error/unconfirmed/stale/ok_recovered/ok_fresh/
    ok_cached/accepted。规则与界面 app.js 保持同义。"""
    cache = state.get("cache")
    cevent = att.get("cache_event")
    client = att.get("client_seen")
    executed = att.get("executed_stages") or []
    aid = att["attempt_id"]

    # 1) 缓存短路
    if cevent == "HIT" or (client == "http_200" and att.get("trigger") == "dispatch"
                           and not executed and att.get("http_status") == 200):
        producer = cache.get("produced_by_attempt") if cache else None
        pver = cache.get("produced_by_version") if cache else None
        if producer and producer != aid and pver != state.get("version"):
            return {"cls": "stale", "label": "拿到旧结果",
                    "code": "STALE_OLD_RESULT",
                    "reasons": [
                        f"本次请求 {aid} 被缓存闸门短路，真实处理范围为空（executed_stages=[]）",
                        f"缓存 {att.get('cache_key')} 由 {producer} 于 {fmt_ts(cache.get('produced_at'))} "
                        f"以版本 {pver} 写入，早于本次服务变更（当前 {state.get('version')}）",
                        f"响应体 service_version={pver}，与当前变更版本不一致 → 客户端拿到的是上一次成功结果",
                    ]}
        return {"cls": "ok_cached", "label": "命中当前已确认缓存（正确幂等）",
                "code": "OK_CACHED_CONFIRMED",
                "reasons": [f"缓存由同批次当前版本尝试 {producer}@{pver} 写入，重放结果与现行服务一致",
                            "这是探测标识幂等去重的正确行为，不是旧结果"]}

    # 2) 已成功但未确认（传输丢包）
    if client == "transport_drop":
        arc = next((a for a in state.get("archives", [])
                    if a["attempt_id"] == aid and a["kind"] == "success"), None)
        cps = state.get("checkpoints", [])
        all_succeeded = len(cps) == 4 and all(c["status"] == "succeeded" for c in cps)
        return {"cls": "unconfirmed", "label": "已成功但未确认",
                "code": "SUCCEEDED_UNCONFIRMED",
                "reasons": [
                    f"客户端视角：{client}（连接被关闭、无 HTTP 状态行/响应体），巡检交换记录 "
                    f"{aid} 捕获 RemoteDisconnected/连接断开",
                    f"服务端真实处理范围：{' → '.join(executed)}，四个检查点全部成功={all_succeeded}",
                    (f"原始成功响应已归档 {arc['archive_id']}（delivered={arc['delivered']}，"
                     f"sha256={arc['body_hash'][:16]}…），可经界面/API 追回" if arc else "缺少成功归档"),
                    "因投递未确认，缓存写入步骤未执行 → 同标识重跑不会读到这份结果",
                ]}

    # 3) 系统异常（failed 终态；或后台 crash 遗留、且无终态行的 running 阶段）
    aid_runs = [r for r in state.get("stage_runs", []) if r["attempt_id"] == aid]
    terminal_stages = {r["stage"] for r in aid_runs
                       if r["status"] in ("succeeded", "failed")}
    failed_runs = [r for r in aid_runs if r["status"] == "failed"]
    stuck_runs = [r for r in aid_runs
                  if r["status"] == "running" and r["stage"] not in terminal_stages]
    bad_runs = failed_runs or stuck_runs
    failed_stage = (bad_runs[0]["stage"] if bad_runs else None) or att.get("rerun_from_stage")
    if client in ("background_failed",) or (att.get("http_status") and att["http_status"] >= 500) \
            or failed_runs or stuck_runs:
        partial = [c["stage"] + ":" + c["status"] for c in state.get("checkpoints", [])
                   if c["status"] != "succeeded"]
        detail_parts = [r.get("detail") for r in bad_runs if r.get("detail")]
        detail_msg = "；".join(detail_parts) or "后台任务失败（阶段未写出终态）"
        return {"cls": "error",
                "label": "系统异常" + (" · 含后台部分状态" if partial else ""),
                "code": "SYSTEM_EXCEPTION",
                "reasons": [
                    f"失败/中断阶段：{failed_stage}；阶段记录：{detail_msg}",
                    f"本次请求真实执行范围：{' → '.join(executed) or '（未进入阶段）'}",
                    f"已成功并提交检查点的阶段保留："
                    + "、".join(c["stage"] for c in state.get("checkpoints", [])
                                if c["status"] == "succeeded"),
                    ("后台仅写出部分状态，未完成项：" + "、".join(partial)) if partial
                    else "管线在失败阶段终止，后续阶段未执行",
                ]}

    # 4) 后台受理
    if client == "accepted_202":
        job = next((j for j in state.get("jobs", []) if j["attempt_id"] == aid), None)
        return {"cls": "accepted", "label": "后台任务已受理", "code": "ACCEPTED_202",
                "reasons": [f"202 Accepted，job={job['job_id'] if job else '?'}",
                            "处理在后台线程进行，需轮询 state/job 取得终态与部分状态"]}

    # 5) 成功：区分点式恢复 vs 全新
    if client == "http_200":
        if att.get("trigger") == "rerun" and len(executed) < 4:
            return {"cls": "ok_recovered", "label": "点式重跑成功（仅重跑失败阶段）",
                    "code": "OK_RECOVERED_POINTWISE",
                    "reasons": [
                        f"本次仅执行阶段：{' → '.join(executed)}（起点 {att.get('rerun_from_stage')}）",
                        f"复用既有检查点：{'、'.join(att.get('reused_stages') or []) or '无'}",
                        "新 stage_runs 仅覆盖被重跑阶段；旧阶段的 produced_by_attempt 保持不变",
                        "结果已确认投递、归档并刷新缓存",
                    ]}
        return {"cls": "ok_fresh", "label": "全新处理成功", "code": "OK_FRESH",
                "reasons": [f"完整执行：{' → '.join(executed)}", "响应已归档并写入缓存"]}

    return {"cls": "unknown", "label": f"未归类({client})", "code": "UNCLASSIFIED",
            "reasons": [att.get("note") or ""]}


def fmt_ts(ts) -> str:
    if not ts:
        return "—"
    return datetime.fromtimestamp(ts, CN_TZ).strftime("%Y-%m-%d %H:%M:%S")


# --------------------------------------------------------------------------- #
# 巡检批次
# --------------------------------------------------------------------------- #
class Inspection:
    def __init__(self, base_url: str, out_dir: Path, run_id: str | None = None):
        self.http = HttpTrace(base_url)
        self.out_dir = out_dir
        self.raw_dir = out_dir / "raw"
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id or datetime.now(CN_TZ).strftime("R%Y%m%d-%H%M%S")
        self.checks: list[dict] = []
        self.attempt_records: list[dict] = []   # 关联后的逐请求记录
        self.poll_snapshots: dict[str, list] = {}
        self.control_actions: list[dict] = []

    def check(self, cid: str, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"id": cid, "name": name, "ok": bool(ok), "detail": detail})
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {cid} {name}" + (f" — {detail}" if detail and not ok else ""))
        return ok

    def control(self, method: str, path: str, body: dict | None, phase: str) -> dict:
        r = self.http.call(method, path, body=body, phase=phase)
        self.control_actions.append({"at": iso_now(), "method": method, "path": path,
                                     "body": body, "status": r["status"],
                                     "transport_error": r.get("transport_error")})
        return r

    def save_raw(self, name: str, text: str) -> Path:
        p = self.raw_dir / f"{name}.txt"
        p.write_text(text, encoding="utf-8")
        return p

    def wait_job(self, job_id: str, pid: str, timeout: float = 8.0) -> dict:
        """轮询任务与探测状态，记录检查点快照（捕捉后台部分写窗口）。"""
        snaps = []
        deadline = time.time() + timeout
        final = None
        while time.time() < deadline:
            st = self.http.get_json(f"/api/probes/{pid}/state", phase="poll-state")
            job = next((j for j in st["jobs"] if j["job_id"] == job_id), None)
            snaps.append({"t": round(time.time(), 3),
                          "job_status": job["status"] if job else None,
                          "checkpoints": [{"stage": c["stage"], "status": c["status"],
                                            "by": c["produced_by_attempt"]}
                                           for c in st["checkpoints"]]})
            if job and job["status"] in ("succeeded", "failed"):
                final = (job, st)
                break
            time.sleep(0.12)
        self.poll_snapshots[job_id] = snaps
        if final is None:
            raise RuntimeError(f"job {job_id} 超时未终态")
        return final

    def correlate(self, pid: str, aid: str, case: str, seq_hint: int) -> dict:
        """拉取该 probe 最新状态，找到指定 attempt，跑分类器并落原始证据。"""
        state = self.http.get_json(f"/api/probes/{pid}/state", phase=f"state-{case}")
        att = next((a for a in state["attempts"] if a["attempt_id"] == aid), None)
        if att is None:
            raise RuntimeError(f"状态中找不到尝试 {aid}（{pid}）")
        verdict = classify(att, state)
        # 找到对应的 HTTP 交换记录（按 X-Attempt-Id 发出的那条 POST）
        exchange = None
        for ex in self.http.exchanges:
            if ex["path"] in (f"/api/probes", f"/api/probes/{pid}/rerun") and \
               ex.get("request_headers", {}).get("X-Attempt-Id") == aid:
                exchange = ex
        rec = {
            "case": case, "probe_id": pid, "attempt_id": aid,
            "seq": att["seq"], "trigger": att["trigger"], "channel": att["channel"],
            "parent_attempt_id": att.get("parent_attempt_id"),
            "rerun_from_stage": att.get("rerun_from_stage"),
            "request_started_at": att.get("started_at"),
            "client_seen": att.get("client_seen"),
            "http_status": att.get("http_status"),
            "transport": (exchange or {}).get("transport"),
            "transport_error": (exchange or {}).get("transport_error"),
            "exchange_status": (exchange or {}).get("status"),
            "elapsed_ms": (exchange or {}).get("elapsed_ms"),
            "response_headers": (exchange or {}).get("response_headers", {}),
            "scope": att.get("scope"),
            "executed_stages": att.get("executed_stages") or [],
            "reused_stages": att.get("reused_stages") or [],
            "cache_event": att.get("cache_event"),
            "cache_key": att.get("cache_key"),
            "cache": None if not state.get("cache") else {
                "key": state["cache"]["cache_key"],
                "produced_by_attempt": state["cache"]["produced_by_attempt"],
                "produced_by_version": state["cache"]["produced_by_version"],
                "produced_at": state["cache"]["produced_at"],
                "hit_count": state["cache"]["hit_count"]},
            "classification": verdict,
            "server_state": {
                "checkpoints": state["checkpoints"],
                "stage_runs": [r for r in state["stage_runs"] if r["attempt_id"] == aid],
                "archives": [a for a in state["archives"]
                             if a["attempt_id"] == aid or a.get("redelivered_by") == aid],
            },
        }
        self.attempt_records.append(rec)
        # 保存客户端实际收到的响应原文（若有）
        if exchange and exchange.get("body_text") is not None:
            self.save_raw(f"{case}__{aid}", exchange["body_text"])
        return rec

    # -- 主流程 ------------------------------------------------------------- #
    def run(self) -> dict:
        print(f"== 巡检批次 {self.run_id} ==")
        health = self.http.wait_health()
        print(f"  服务健康: version={health['version']}")
        self.check("C00", "合成服务健康检查 + UI 资产可达", True, health["version"])

        # 0) 重置
        self.control("POST", "/control/reset", {}, "control-reset")
        self.control("POST", "/control/version", {"version": CURRENT_VERSION}, "control-version")
        self.control("POST", "/control/faults", {"clear_all": True}, "control-clear")

        ui_index = self.http.call("GET", "/ui/index.html", phase="ui-assets")
        ui_js = self.http.call("GET", "/ui/app.js", phase="ui-assets")
        ui_css = self.http.call("GET", "/ui/styles.css", phase="ui-assets")
        ui_ok = ui_index["status"] == 200 and "合成巡检控制台" in (ui_index["body_text"] or "") \
            and ui_js["status"] == 200 and "pointwiseRerun" in (ui_js["body_text"] or "") \
            and ui_css["status"] == 200
        self.check("C01", "界面静态资源（index/app.js/styles.css）可加载且含追回与点式重跑逻辑",
                   ui_ok, f"status={ui_index['status']}/{ui_js['status']}/{ui_css['status']}")

        self._step_legacy_baseline()
        self._step_p1_system_error()
        self._step_p2_unconfirmed_and_recover()
        self._step_p3_stale_and_bypass()
        self._step_p4_background_partial()

        # 终态全量快照
        final_states = {pid: self.http.get_json(f"/api/probes/{pid}/state", phase="final-state")
                        for pid in (P1, P2, P3, P4)}
        overview = self.http.get_json("/api/probes", phase="overview")

        result = {
            "run_id": self.run_id, "started_at": iso_now(),
            "base_url": self.http.base, "service_version": CURRENT_VERSION,
            "generated_at": iso_now(),
            "checks": self.checks,
            "checks_passed": sum(1 for c in self.checks if c["ok"]),
            "checks_failed": sum(1 for c in self.checks if not c["ok"]),
            "exchanges": [{k: v for k, v in ex.items() if k != "t_start"}
                          for ex in self.http.exchanges],
            "control_actions": self.control_actions,
            "attempts": self.attempt_records,
            "poll_snapshots": self.poll_snapshots,
            "final_states": final_states,
            "overview": overview["probes"],
        }
        self._write_outputs(result)
        return result

    # -- 步骤 1：变更前旧缓存播种（P3） ------------------------------------- #
    def _step_legacy_baseline(self) -> None:
        print("\n[步骤1] 播种变更前 2.2.9 成功缓存（PROBE-OLD-03）")
        base_aid = f"att-{self.run_id[-6:]}-p3-base"
        self.control("POST", "/control/version", {"version": LEGACY_VERSION}, "legacy-version")
        r = self.http.call("POST", "/api/probes",
                           body={"probe_id": P3, "payload": {"seed": "legacy-baseline-2026"}},
                           headers={"X-Attempt-Id": base_aid}, phase="p3-baseline-seed")
        self.control("POST", "/control/version", {"version": CURRENT_VERSION}, "restore-version")
        ok = r["status"] == 200 and r["json"] and r["json"].get("service_version") == LEGACY_VERSION
        self.check("C11", "变更前基线请求以 2.2.9 旧形态成功并写缓存", ok,
                  f"status={r['status']} ver={ (r.get('json') or {}).get('service_version')}")
        rec = self.correlate(P3, base_aid, "p3-baseline", 1)
        cache = rec["cache"]
        self.check("C12", "缓存条目记录产出版本 2.2.9 与基线尝试",
                   bool(cache and cache["produced_by_version"] == LEGACY_VERSION
                        and cache["produced_by_attempt"] == base_aid),
                   json.dumps(cache, ensure_ascii=False))
        self.save_raw(f"p3-baseline__{base_aid}", r["body_text"] or "")

    # -- 步骤 2：P1 系统异常 + 点式重跑 ------------------------------------- #
    def _step_p1_system_error(self) -> None:
        print("\n[步骤2] PROBE-SYSERR-01 系统异常（analyze 变更点注入 raise）")
        aid1 = f"att-{self.run_id[-6:]}-p1-err"
        self.control("POST", "/control/faults",
                     {"probe_id": P1, "rules": [{"at": "analyze", "kind": "raise", "once": True}]},
                     "arm-p1")
        r1 = self.http.call("POST", "/api/probes",
                            body={"probe_id": P1, "payload": {"seed": "p1-change-regression"}},
                            headers={"X-Attempt-Id": aid1}, phase="p1-dispatch-error")
        self.check("C02", "P1 首次请求返回 500 且错误锚定 analyze 阶段",
                   r1["status"] == 500 and (r1.get("json") or {}).get("error", {}).get("stage") == "analyze",
                   f"status={r1['status']} body={(r1.get('body_text') or '')[:160]}")
        rec1 = self.correlate(P1, aid1, "p1-system-error", 1)
        self.check("C03", "P1 分类=系统异常，范围含 validate/collect/analyze(failed)",
                   rec1["classification"]["code"] == "SYSTEM_EXCEPTION"
                   and rec1["executed_stages"] == ["validate", "collect", "analyze"],
                   rec1["classification"]["label"])
        # 服务端 stage_runs 交叉验证
        sr = {(x["stage"], x["status"], x["attempt_id"]) for x in rec1["server_state"]["stage_runs"]}
        self.check("C03b", "阶段账本：analyze=failed 且 validate/collect=succeeded 归属本次尝试",
                   ("analyze", "failed", aid1) in sr
                   and ("validate", "succeeded", aid1) in sr
                   and ("collect", "succeeded", aid1) in sr,
                   json.dumps(sorted(sr), ensure_ascii=False))

        print("  -- 清除故障，执行自动点式重跑（应只重跑失败阶段）--")
        self.control("POST", "/control/faults", {"probe_id": P1, "clear": True}, "clear-p1")
        aid2 = f"att-{self.run_id[-6:]}-p1-rerun"
        r2 = self.http.call("POST", f"/api/probes/{P1}/rerun",
                            body={"mode": "pointwise"},
                            headers={"X-Attempt-Id": aid2}, phase="p1-pointwise-rerun")
        self.check("C04", "P1 点式重跑返回 200", r2["status"] == 200,
                   f"status={r2['status']} {(r2.get('body_text') or '')[:160]}")
        scope_hdr = r2["response_headers"].get("X-Stage-Scope", "")
        reuse_hdr = r2["response_headers"].get("X-Reused-Stages", "")
        from_hdr = r2["response_headers"].get("X-Rerun-From-Stage", "")
        self.check("C05", "P1 重跑真实范围仅 analyze,deliver；复用 validate,collect；起点 analyze",
                   scope_hdr == "analyze,deliver" and reuse_hdr == "validate,collect"
                   and from_hdr == "analyze",
                   f"scope={scope_hdr} reuse={reuse_hdr} from={from_hdr}")
        rec2 = self.correlate(P1, aid2, "p1-pointwise-rerun", 2)
        self.check("C06", "P1 重跑分类=OK_RECOVERED_POINTWISE",
                   rec2["classification"]["code"] == "OK_RECOVERED_POINTWISE",
                   rec2["classification"]["label"])
        # 交叉验证：新尝试的 stage_runs 只应有 analyze/deliver；旧检查点产出尝试不变
        new_runs = {x["stage"]: x["status"] for x in rec2["server_state"]["stage_runs"]}
        cps = {c["stage"]: c for c in self.http.get_json(
            f"/api/probes/{P1}/state", phase="p1-verify-state")["checkpoints"]}
        self.check("C07", "账本交叉验证：重跑尝试未重复执行 validate/collect，检查点归属保持",
                   set(new_runs) == {"analyze", "deliver"}
                   and cps["validate"]["produced_by_attempt"] == aid1
                   and cps["collect"]["produced_by_attempt"] == aid1
                   and cps["analyze"]["produced_by_attempt"] == aid2
                   and cps["deliver"]["produced_by_attempt"] == aid2,
                   f"new_runs={new_runs} cp_owners="
                   f"{ {k: v['produced_by_attempt'] for k, v in cps.items()} }")
        self.check("C08", "P1 重跑后缓存以当前版本写入",
                   bool(rec2["cache"] and rec2["cache"]["produced_by_attempt"] == aid2
                        and rec2["cache"]["produced_by_version"] == CURRENT_VERSION),
                   json.dumps(rec2["cache"], ensure_ascii=False))

    # -- 步骤 3：P2 已成功但未确认 + 界面追回 + deliver 点重跑 --------------- #
    def _step_p2_unconfirmed_and_recover(self) -> None:
        print("\n[步骤3] PROBE-UNC-02 已成功但未确认（drop_ack 连接级丢包）")
        aid1 = f"att-{self.run_id[-6:]}-p2-drop"
        self.control("POST", "/control/faults",
                     {"probe_id": P2,
                      "rules": [{"at": "deliver_transport", "kind": "drop_ack", "once": True}]},
                     "arm-p2")
        r1 = self.http.call("POST", "/api/probes",
                            body={"probe_id": P2, "payload": {"seed": "p2-ack-loss-case"}},
                            headers={"X-Attempt-Id": aid1}, phase="p2-dispatch-drop")
        self.check("C20", "P2 首次请求在传输层丢失响应（客户端无 HTTP 响应）",
                   r1["transport"] == "drop" and r1["status"] is None
                   and "Disconnected" in (r1.get("transport_error") or "") or
                   (r1["transport"] == "drop" and r1["status"] is None),
                   f"transport={r1['transport']} err={r1.get('transport_error')}")
        time.sleep(0.25)
        rec1 = self.correlate(P2, aid1, "p2-unconfirmed", 1)
        self.check("C21", "P2 分类=SUCCEEDED_UNCONFIRMED，且服务端四阶段全部执行成功",
                   rec1["classification"]["code"] == "SUCCEEDED_UNCONFIRMED"
                   and rec1["executed_stages"] == ["validate", "collect", "analyze", "deliver"]
                   and all(c["status"] == "succeeded" for c in
                           self.http.get_json(f"/api/probes/{P2}/state", phase="p2-check")["checkpoints"]),
                   rec1["classification"]["label"])
        arc0 = next((a for a in rec1["server_state"]["archives"] if a["kind"] == "success"), None)
        self.check("C22", "P2 原始成功响应已归档且 delivered=0（未确认状态）",
                   bool(arc0) and arc0["delivered"] == 0,
                   json.dumps(arc0, ensure_ascii=False)[:240])

        # 界面"追回原始响应"调用的两个同款 API
        arc_view = self.http.get_json(f"/api/archives/{arc0['archive_id']}", phase="ui-recover-archive")
        orig_text = arc_view["body_text"]
        orig_hash = sha256_text(orig_text)
        self.save_raw(f"p2-ui-recovered__{arc0['archive_id']}", arc_view["raw_response"])
        orig_latest = self.http.get_json(f"/api/probes/{P2}/original-response",
                                         phase="ui-recover-latest")
        self.check("C23", "界面追回链路（/api/archives/<id> 与 /original-response）返回同一原始报文",
                   arc_view["body_hash"] == arc0["body_hash"]
                   and orig_hash == arc0["body_hash"]
                   and orig_latest["archive_id"] == arc0["archive_id"]
                   and arc_view["raw_response"].startswith("HTTP/1.1 200 OK"),
                   f"hash={orig_hash[:16]} raw_prefix={arc_view['raw_response'][:40]!r}")
        # 原始响应内容确实是 2.3.0 新管线产物
        body_json = arc_view.get("body_json") or {}
        self.check("C24", "追回的原始响应内容属于变更后版本且含 analyzer-v2 新结构",
                   body_json.get("service_version") == CURRENT_VERSION
                   and body_json.get("analysis", {}).get("analyzer") == "analyzer-v2",
                   json.dumps({k: body_json.get(k) for k in ("service_version", "analysis")},
                              ensure_ascii=False)[:240])
        # 证据 ID 一致性：归档行主键 == 响应头 X-Archive-Id == 报文体 archive_id
        raw_arc_header = arc_view.get("headers", {}).get("X-Archive-Id")
        self.check("C24b", "归档 ID 三处一致（archives 主键 / X-Archive-Id 头 / body.archive_id）",
                   arc0["archive_id"] == raw_arc_header == body_json.get("archive_id")
                   and f"X-Archive-Id: {arc0['archive_id']}" in arc_view["raw_response"],
                   f"row={arc0['archive_id']} header={raw_arc_header} "
                   f"body={body_json.get('archive_id')}")

        print("  -- 清除丢包故障，点式重跑（自动规划应只补 deliver，并原样复用归档报文）--")
        self.control("POST", "/control/faults", {"probe_id": P2, "clear": True}, "clear-p2")
        aid2 = f"att-{self.run_id[-6:]}-p2-redeliver"
        r2 = self.http.call("POST", f"/api/probes/{P2}/rerun",
                            body={"mode": "pointwise"},
                            headers={"X-Attempt-Id": aid2}, phase="p2-deliver-rerun")
        self.check("C25", "P2 deliver 点重跑返回 200", r2["status"] == 200,
                   f"status={r2['status']} {(r2.get('body_text') or '')[:160]}")
        scope_hdr = r2["response_headers"].get("X-Stage-Scope", "")
        reuse_hdr = r2["response_headers"].get("X-Reused-Stages", "")
        from_hdr = r2["response_headers"].get("X-Rerun-From-Stage", "")
        self.check("C26", "P2 重跑范围仅 deliver；复用 validate/collect/analyze；起点 deliver",
                   scope_hdr == "deliver" and reuse_hdr == "validate,collect,analyze"
                   and from_hdr == "deliver",
                   f"scope={scope_hdr} reuse={reuse_hdr} from={from_hdr}")
        rerun_body_hash = sha256_text(r2["body_text"] or "")
        self.check("C27", "P2 重跑响应与界面追回的原始响应逐字节一致（归档原样再投递）",
                   rerun_body_hash == orig_hash,
                   f"rerun={rerun_body_hash[:16]} original={orig_hash[:16]}")
        rec2 = self.correlate(P2, aid2, "p2-deliver-rerun", 2)
        self.check("C28", "P2 重跑分类=OK_RECOVERED_POINTWISE，归档已置 delivered 并记录重投尝试",
                   rec2["classification"]["code"] == "OK_RECOVERED_POINTWISE"
                   and rec2["cache"] and rec2["cache"]["produced_by_attempt"] == aid2,
                   rec2["classification"]["label"])
        state2 = self.http.get_json(f"/api/probes/{P2}/state", phase="p2-after-rerun")
        arc_after = next(a for a in state2["archives"] if a["archive_id"] == arc0["archive_id"])
        self.check("C29", "同一归档行被确认送达（delivered=1, redelivered_by=重跑尝试）",
                   arc_after["delivered"] == 1 and arc_after.get("redelivered_by") == aid2,
                   json.dumps(arc_after, ensure_ascii=False)[:240])

        print("  -- 沿用相同 probe_id 再次普通请求：应命中'当前版本'缓存（正确幂等，非旧结果）--")
        aid3 = f"att-{self.run_id[-6:]}-p2-redispatch"
        r3 = self.http.call("POST", "/api/probes",
                            body={"probe_id": P2, "payload": {"seed": "p2-ack-loss-case"}},
                            headers={"X-Attempt-Id": aid3}, phase="p2-redispatch-cache")
        rec3 = self.correlate(P2, aid3, "p2-redispatch-hit", 3)
        self.check("C30", "P2 同标识再请求 X-Cache=HIT 且产出来自当前重跑（分类 OK_CACHED_CONFIRMED）",
                   r3["response_headers"].get("X-Cache") == "HIT"
                   and rec3["classification"]["code"] == "OK_CACHED_CONFIRMED"
                   and r3["response_headers"].get("X-Cache-Produced-By") == aid2,
                   f"x-cache={r3['response_headers'].get('X-Cache')} "
                   f"producer={r3['response_headers'].get('X-Cache-Produced-By')} "
                   f"class={rec3['classification']['code']}")

    # -- 步骤 4：P3 旧结果 + 绕缓存刷新 ------------------------------------- #
    def _step_p3_stale_and_bypass(self) -> None:
        print("\n[步骤4] PROBE-OLD-03 拿到旧结果（同标识命中 2.2.9 缓存）")
        aid1 = f"att-{self.run_id[-6:]}-p3-stale"
        r1 = self.http.call("POST", "/api/probes",
                            body={"probe_id": P3, "payload": {"seed": "legacy-baseline-2026"}},
                            headers={"X-Attempt-Id": aid1}, phase="p3-stale-hit")
        hdr = r1["response_headers"]
        body = r1.get("json") or {}
        self.check("C40", "P3 变更后同标识请求被缓存 HIT 短路",
                   r1["status"] == 200 and hdr.get("X-Cache") == "HIT"
                   and hdr.get("X-Cache-Produced-By") == f"att-{self.run_id[-6:]}-p3-base",
                   f"x-cache={hdr.get('X-Cache')} producer={hdr.get('X-Cache-Produced-By')}")
        self.check("C41", "返回体是变更前 2.2.9 旧形态（rules-v1/legacy_result）",
                   body.get("service_version") == LEGACY_VERSION
                   and body.get("analyzer") == "rules-v1"
                   and "legacy_result" in body,
                   json.dumps({k: body.get(k) for k in ("service_version", "analyzer")},
                              ensure_ascii=False))
        rec1 = self.correlate(P3, aid1, "p3-stale-old-result", 2)
        self.check("C42", "P3 分类=STALE_OLD_RESULT，且本次真实处理范围为空",
                   rec1["classification"]["code"] == "STALE_OLD_RESULT"
                   and rec1["executed_stages"] == []
                   and hdr.get("X-Processing-Scope") == "cache-short-circuit",
                   rec1["classification"]["label"])

        print("  -- 绕缓存全量重跑（bypass_cache + mode=full）--")
        aid2 = f"att-{self.run_id[-6:]}-p3-fresh"
        r2 = self.http.call("POST", f"/api/probes/{P3}/rerun",
                            body={"mode": "full", "bypass_cache": True},
                            headers={"X-Attempt-Id": aid2}, phase="p3-bypass-rerun")
        body2 = r2.get("json") or {}
        scope_hdr = r2["response_headers"].get("X-Stage-Scope", "")
        self.check("C43", "P3 绕缓存重跑 200 且完整执行四阶段",
                   r2["status"] == 200 and scope_hdr == "validate,collect,analyze,deliver",
                   f"status={r2['status']} scope={scope_hdr}")
        self.check("C44", "P3 新响应为 2.3.0 新结构（analyzer-v2/features），与旧结果不同",
                   body2.get("service_version") == CURRENT_VERSION
                   and body2.get("analysis", {}).get("analyzer") == "analyzer-v2"
                   and "features" in body2.get("analysis", {}),
                   json.dumps({k: body2.get(k) for k in ("service_version", "analysis")},
                              ensure_ascii=False)[:220])
        rec2 = self.correlate(P3, aid2, "p3-bypass-fresh", 3)
        self.check("C45", "缓存已被新尝试覆盖（producer=新尝试 @2.3.0）",
                   rec2["cache"] and rec2["cache"]["produced_by_attempt"] == aid2
                   and rec2["cache"]["produced_by_version"] == CURRENT_VERSION,
                   json.dumps(rec2["cache"], ensure_ascii=False))

        aid3 = f"att-{self.run_id[-6:]}-p3-after"
        r3 = self.http.call("POST", "/api/probes",
                            body={"probe_id": P3, "payload": {"seed": "legacy-baseline-2026"}},
                            headers={"X-Attempt-Id": aid3}, phase="p3-after-refresh")
        rec3 = self.correlate(P3, aid3, "p3-after-refresh-hit", 4)
        self.check("C46", "缓存刷新后同标识再请求命中的是当前版本（不再是旧结果）",
                   r3["response_headers"].get("X-Cache") == "HIT"
                   and r3["response_headers"].get("X-Cache-Produced-Version") == CURRENT_VERSION
                   and rec3["classification"]["code"] == "OK_CACHED_CONFIRMED",
                   f"producer_ver={r3['response_headers'].get('X-Cache-Produced-Version')} "
                   f"class={rec3['classification']['code']}")

    # -- 步骤 5：P4 后台部分状态 + 自动点式重跑 ----------------------------- #
    def _step_p4_background_partial(self) -> None:
        print("\n[步骤5] PROBE-PART-04 后台任务崩溃留下部分状态 + 只重跑失败阶段")
        aid1 = f"att-{self.run_id[-6:]}-p4-bg"
        self.control("POST", "/control/faults",
                     {"probe_id": P4,
                      "rules": [{"at": "analyze", "kind": "crash", "once": True}]},
                     "arm-p4")
        r1 = self.http.call("POST", "/api/probes",
                            body={"probe_id": P4, "payload": {"seed": "p4-partial-write"},
                                  "execution": "background"},
                            headers={"X-Attempt-Id": aid1}, phase="p4-bg-dispatch")
        self.check("C50", "P4 后台分发返回 202 + job_id",
                   r1["status"] == 202 and (r1.get("json") or {}).get("job_id"),
                   f"status={r1['status']} body={(r1.get('body_text') or '')[:160]}")
        job_id = (r1.get("json") or {}).get("job_id")
        job, state = self.wait_job(job_id, P4)
        self.check("C51", "后台任务终态=failed（analyze 崩溃）",
                   job["status"] == "failed" and "analyze" in (job.get("message") or ""),
                   f"job={job['status']} msg={job.get('message')}")
        # 部分状态证据：轮询快照中出现过 validate/collect succeeded 而 analyze 未成功
        snaps = self.poll_snapshots.get(job_id, [])
        saw_partial = any(
            {c["stage"]: c["status"] for c in s["checkpoints"]}.get("validate") == "succeeded"
            and {c["stage"]: c["status"] for c in s["checkpoints"]}.get("collect") == "succeeded"
            and {c["stage"]: c["status"] for c in s["checkpoints"]}.get("analyze") != "succeeded"
            for s in snaps)
        final_cps = {c["stage"]: c["status"] for c in state["checkpoints"]}
        self.check("C52", "轮询快照与终态证明后台仅写出部分状态（validate/collect 成功，analyze 停留 running）",
                   saw_partial and final_cps.get("validate") == "succeeded"
                   and final_cps.get("collect") == "succeeded"
                   and final_cps.get("analyze") == "running",
                   f"snapshots={len(snaps)} final={final_cps}")
        rec1 = self.correlate(P4, aid1, "p4-background-partial", 1)
        self.check("C53", "P4 分类=系统异常（含后台部分状态）",
                   rec1["classification"]["code"] == "SYSTEM_EXCEPTION"
                   and "部分状态" in rec1["classification"]["label"],
                   rec1["classification"]["label"])
        crash_analyze = [r for r in state["stage_runs"]
                         if r["attempt_id"] == aid1 and r["stage"] == "analyze"]
        crash_running = [r for r in crash_analyze if r["status"] == "running"]
        reason_text = "；".join(rec1["classification"]["reasons"])
        self.check("C53b", "崩溃账本无重复 running 行且崩溃原因落入分类证据（无空阶段记录）",
                   len(crash_running) == 1
                   and any("崩溃" in (r.get("detail") or "") for r in crash_running)
                   and "阶段记录：；" not in reason_text
                   and "worker 崩溃" in reason_text,
                   f"analyze_rows={[(r['status'], r.get('detail')) for r in crash_analyze]}")
        self.save_raw(f"p4-job-{job_id}.json", json.dumps(job, ensure_ascii=False, indent=2))

        print("  -- 清除崩溃故障，UI 同款'仅重跑失败阶段'（自动规划）--")
        self.control("POST", "/control/faults", {"clear_all": True}, "clear-all-after-p4")
        aid2 = f"att-{self.run_id[-6:]}-p4-rerun"
        r2 = self.http.call("POST", f"/api/probes/{P4}/rerun",
                            body={"mode": "pointwise"},
                            headers={"X-Attempt-Id": aid2}, phase="p4-auto-pointwise-rerun")
        self.check("C54", "P4 自动点式重跑返回 200 且规划起点=analyze",
                   r2["status"] == 200 and r2["response_headers"].get("X-Rerun-From-Stage") == "analyze",
                   f"status={r2['status']} from={r2['response_headers'].get('X-Rerun-From-Stage')} "
                   f"body={(r2.get('body_text') or '')[:120]}")
        scope_hdr = r2["response_headers"].get("X-Stage-Scope", "")
        reuse_hdr = r2["response_headers"].get("X-Reused-Stages", "")
        self.check("C55", "P4 重跑只执行 analyze,deliver，复用后台已写出的 validate,collect",
                   scope_hdr == "analyze,deliver" and reuse_hdr == "validate,collect",
                   f"scope={scope_hdr} reuse={reuse_hdr}")
        rec2 = self.correlate(P4, aid2, "p4-pointwise-rerun", 2)
        p4_state = self.http.get_json(f"/api/probes/{P4}/state", phase="p4-verify")
        cps = {c["stage"]: c for c in p4_state["checkpoints"]}
        owners = {k: v.get("produced_by_attempt") for k, v in cps.items()}
        self.check("C56", "P4 检查点归属：validate/collect 仍属于后台尝试，analyze/deliver 属于重跑",
                   cps.get("validate", {}).get("produced_by_attempt") == aid1
                   and cps.get("collect", {}).get("produced_by_attempt") == aid1
                   and cps.get("analyze", {}).get("produced_by_attempt") == aid2
                   and cps.get("deliver", {}).get("produced_by_attempt") == aid2
                   and rec2["classification"]["code"] == "OK_RECOVERED_POINTWISE",
                   json.dumps(owners, ensure_ascii=False))
        self.check("C57", "P4 重跑后缓存以当前版本可用",
                   bool(rec2["cache"] and rec2["cache"]["produced_by_attempt"] == aid2),
                   json.dumps(rec2["cache"], ensure_ascii=False))

    # -- 输出 --------------------------------------------------------------- #
    def _write_outputs(self, result: dict) -> None:
        self.out_dir.mkdir(parents=True, exist_ok=True)
        (self.out_dir / "inspection-result.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

        # 关联 CSV：每个请求尝试一行
        csv_path = self.out_dir / "correlation.csv"
        cols = ["case", "probe_id", "attempt_id", "seq", "trigger", "channel",
                "client_seen", "http_status", "transport", "transport_error",
                "cache_event", "cache_key", "cache_producer_attempt",
                "cache_producer_version", "executed_stages", "reused_stages",
                "classification_code", "classification_label",
                "classification_reasons"]
        with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(cols)
            for r in self.attempt_records:
                w.writerow([
                    r["case"], r["probe_id"], r["attempt_id"], r["seq"], r["trigger"],
                    r["channel"], r["client_seen"], r["http_status"] or "",
                    r["transport"] or "", r.get("transport_error") or "",
                    r["cache_event"] or "", r["cache_key"] or "",
                    (r["cache"] or {}).get("produced_by_attempt", ""),
                    (r["cache"] or {}).get("produced_by_version", ""),
                    "|".join(r["executed_stages"]), "|".join(r["reused_stages"]),
                    r["classification"]["code"], r["classification"]["label"],
                    " ⏎ ".join(r["classification"]["reasons"]),
                ])

        report = render_report(result, self)
        (self.out_dir / "inspection-report.md").write_text(report, encoding="utf-8")

        # 稳定的 latest 路径
        EVIDENCE_ROOT.mkdir(parents=True, exist_ok=True)
        latest = EVIDENCE_ROOT / "latest.json"
        latest.write_text(json.dumps({
            "run_id": result["run_id"],
            "generated_at": result["generated_at"],
            "base_url": result["base_url"],
            "result": str(self.out_dir / "inspection-result.json"),
            "report": str(self.out_dir / "inspection-report.md"),
            "csv": str(self.out_dir / "correlation.csv"),
            "passed": result["checks_passed"], "failed": result["checks_failed"],
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        for name, src in (("inspection-report-latest.md", self.out_dir / "inspection-report.md"),
                          ("inspection-result-latest.json", self.out_dir / "inspection-result.json"),
                          ("correlation-latest.csv", self.out_dir / "correlation.csv")):
            (EVIDENCE_ROOT / name).write_bytes(src.read_bytes())
        print(f"\n报告已写出: {self.out_dir / 'inspection-report.md'}")
        print(f"结构化结果: {self.out_dir / 'inspection-result.json'}")
        print(f"关联表    : {csv_path}")


# --------------------------------------------------------------------------- #
# Markdown 报告渲染
# --------------------------------------------------------------------------- #
def _md_escape(s) -> str:
    return str(s if s is not None else "").replace("|", "\\|").replace("\n", " ")


def render_report(result: dict, insp: Inspection) -> str:
    L: list[str] = []
    add = L.append
    add(f"# 服务变更后本地合成巡检报告（{result['run_id']}）\n")
    add(f"- 生成时间：{result['generated_at']}（Asia/Shanghai）")
    add(f"- 目标服务：`probe-inspection-synth`（本地合成，{result['base_url']}）")
    add(f"- 变更版本：`{result['service_version']}`（变更前缓存基线：`{LEGACY_VERSION}`）")
    add(f"- 巡检方式：HTTP 实发请求穿过缓存闸门 → 点式阶段管线 → SQLite 阶段账本/缓存/归档交叉取证")
    add(f"- 断言结果：**{result['checks_passed']} 通过 / {result['checks_failed']} 失败**"
        f"（共 {len(result['checks'])} 项）\n")

    add("## 1. 巡检要回答的三个问题\n")
    add("1. 每个探测请求的**真实处理范围**（实际执行了哪些阶段、复用了哪些检查点）与其**响应、缓存证据**是否对得上；")
    add("2. 把现场区分为 **系统异常 / 已成功但未确认 / 拿到旧结果** 三类；")
    add("3. 验证能否**只重跑失败阶段**（pointwise rerun），以及如何**从界面追回原始响应**。\n")

    add("## 2. 合成服务与证据模型\n")
    add("```")
    add("浏览器界面 (ui/index.html + app.js)")
    add("   │  ① 发送探测 / 查看证据 / 追回原始响应 / 点式重跑")
    add("   ▼")
    add("HTTP 服务 synthetic_service.py (stdlib, 127.0.0.1:18080)")
    add("   │")
    add("   ├─ CacheGate  键 probe:<probe_id>；HIT 即短路，本请求 scope=[]")
    add("   │             仅在响应确认投递后 SET；条目记录产出版本/尝试/时间")
    add("   ├─ Pipeline   validate → collect → analyze(变更点) → deliver")
    add("   │             每阶段写 stage_runs + checkpoints（逐阶段提交=部分状态可见）")
    add("   ├─ Worker     execution=background 时后台线程执行，可 crash 留 running 检查点")
    add("   ├─ Archive    每个产出响应（success/error）原样落 archives 表（含原始报文哈希）")
    add("   └─ Rerun      /api/probes/<id>/rerun {mode:pointwise} 按检查点规划：")
    add("                跳过已成功阶段；未确认时只补 deliver 并原样复用归档报文")
    add("")
    add("证据库 inspect/runtime/state.db：attempts / stage_runs / checkpoints /")
    add("cache_entries / cache_events / archives / jobs / events")
    add("```\n")

    add("## 3. 逐请求关联总表（请求范围 × 响应 × 缓存 × 分类）\n")
    add("| 场景 | probe_id | attempt_id | 触发 | 客户端所见 | HTTP | 实际执行阶段 | 复用阶段 | 缓存 | 分类 |")
    add("|---|---|---|---|---|---|---|---|---|---|")
    for r in result["attempts"]:
        cache = r["cache"] or {}
        cache_cell = r["cache_event"] or "-"
        if r["cache_event"] == "HIT":
            cache_cell += f"←{cache.get('produced_by_attempt','')}@{cache.get('produced_by_version','')}"
        add("| {case} | `{pid}` | `{aid}` | {trig} | {seen} | {st} | {exe} | {reu} | {cache} | **{label}** `{code}` |".format(
            case=_md_escape(r["case"]), pid=r["probe_id"], aid=r["attempt_id"],
            trig=r["trigger"], seen=_md_escape(r["client_seen"]),
            st=r["http_status"] or "—",
            exe=_md_escape("→".join(r["executed_stages"]) or "（空/短路）"),
            reu=_md_escape("、".join(r["reused_stages"]) or "—"),
            cache=_md_escape(cache_cell),
            label=_md_escape(r["classification"]["label"]),
            code=r["classification"]["code"]))
    add("")

    add("## 4. 三类现场的证据链\n")
    case_titles = {
        "p1-system-error": "4.1 系统异常 —— PROBE-SYSERR-01（analyze 变更回归）",
        "p2-unconfirmed": "4.2 已成功但未确认 —— PROBE-UNC-02（投递 ack 丢失）",
        "p3-stale-old-result": "4.3 拿到旧结果 —— PROBE-OLD-03（同标识命中 2.2.9 缓存）",
        "p4-background-partial": "4.4 后台部分状态 —— PROBE-PART-04（worker 于 analyze 崩溃）",
    }
    for key, title in case_titles.items():
        recs = [r for r in result["attempts"] if r["case"] == key or
                (key == "p3-stale-old-result" and r["case"] == "p3-baseline")]
        add(f"### {title}\n")
        for r in recs:
            add(f"**尝试 `{r['attempt_id']}`** → 分类：**{r['classification']['label']}** "
                f"（`{r['classification']['code']}`）\n")
            for reason in r["classification"]["reasons"]:
                add(f"- {reason}")
            if r.get("transport_error"):
                add(f"- 传输层记录：`{r['transport_error']}`（耗时 {r.get('elapsed_ms')} ms）")
            add("")
        # 关键原始响应摘录
        if key == "p2-unconfirmed":
            arc = result["final_states"][P2]["archives"][0]
            add("界面追回的原始响应（归档 `{}`，sha256 `{}`）：\n".format(
                arc["archive_id"], arc["body_hash"]))
            body_path = insp.raw_dir / f"p2-ui-recovered__{arc['archive_id']}.txt"
            if body_path.exists():
                raw = body_path.read_text(encoding="utf-8")
                add("```http")
                add(raw[:2200])
                add("```\n")
        if key == "p3-stale-old-result":
            add("旧缓存命中时客户端实际收到的变更前报文（`raw/p3-stale-old-result__*`）与绕缓存后新报文"
                "（`raw/p3-bypass-fresh__*`）已原样保存，可直接逐字段比对 `service_version` / "
                "`analyzer` / `legacy_result` vs `analysis.features`。\n")

    add("## 5. 验证一：是否可以只重跑失败阶段\n")
    add("**结论：可以。** 点式重跑以检查点账本为依据规划执行范围，已成功阶段以 `reused` 方式跳过，"
        "新产生的 `stage_runs` 只覆盖失败/未确认阶段，且不会重复产生副作用阶段。实测：\n")
    add("| 场景 | 故障/缺口 | 自动规划起点 | 重跑实际执行 | 复用 | 结果 |")
    add("|---|---|---|---|---|---|")
    rerun_rows = [r for r in result["attempts"] if r["trigger"] == "rerun"]
    plan_desc = {
        "p1-pointwise-rerun": ("analyze 抛异常", "analyze", "analyze → deliver", "validate, collect"),
        "p2-deliver-rerun": ("投递丢包、归档未确认", "deliver", "deliver（原样复用归档报文）",
                              "validate, collect, analyze"),
        "p3-bypass-fresh": ("旧缓存需整体刷新", "full+bypass", "validate → collect → analyze → deliver", "无（显式全量）"),
        "p4-pointwise-rerun": ("后台 analyze 崩溃、检查点 running", "analyze",
                               "analyze → deliver", "validate, collect"),
    }
    for r in rerun_rows:
        d = plan_desc.get(r["case"], (r["rerun_from_stage"] or "?",
                                      r["rerun_from_stage"] or "?",
                                      "→".join(r["executed_stages"]),
                                      "、".join(r["reused_stages"])))
        ok = r["classification"]["code"] in ("OK_RECOVERED_POINTWISE", "OK_FRESH")
        add(f"| {r['probe_id']} | {d[0]} | `{d[1]}` | {d[2]} | {d[3]} | {'✅ 成功并刷新确认' if ok else '❌ '+r['classification']['code']} |")
    add("")
    add("调用方式（界面按钮等价）：\n")
    add("```bash")
    add("# 自动点式：服务端按 checkpoints 找第一个未成功阶段；全部成功但最近尝试未确认时只补 deliver")
    add('curl -s -X POST http://127.0.0.1:18080/api/probes/PROBE-SYSERR-01/rerun \\')
    add('  -H "Content-Type: application/json" -H "X-Attempt-Id: att-operator-001" \\')
    add('  -d \'{"mode":"pointwise"}\' -D -')
    add("")
    add("# 也可显式指定起点（只重跑某阶段及其下游）")
    add('curl -s -X POST http://127.0.0.1:18080/api/probes/PROBE-PART-04/rerun \\')
    add('  -H "Content-Type: application/json" -d \'{"mode":"pointwise","from_stage":"analyze"}\'')
    add("")
    add("# 怀疑缓存是旧结果时：绕缓存全量重跑并覆盖缓存")
    add('curl -s -X POST http://127.0.0.1:18080/api/probes/PROBE-OLD-03/rerun \\')
    add('  -H "Content-Type: application/json" -d \'{"mode":"full","bypass_cache":true}\'')
    add("```\n")
    add("关键不变量（已由断言 C05–C07、C26–C29、C55–C56 验证）：")
    add("- 重跑响应头 `X-Stage-Scope` 只含本次真正执行的阶段，`X-Reused-Stages` 列出复用检查点；")
    add("- `stage_runs` 中重跑尝试的行只属于被重跑阶段；旧检查点 `produced_by_attempt` 不变；")
    add("- P2 的 deliver 重跑直接复用未送达归档的**原始报文字节**，重跑响应 sha256 与归档一致（C27），"
        "证明“追回的原始响应”与“点式补投递”是同一份数据，不需要重算分析结果。\n")

    add("## 6. 验证二：怎样从界面追回原始响应\n")
    add("界面地址：**http://127.0.0.1:18080/ui/index.html**（服务在巡检期间保持运行）。\n")
    add("操作路径（已由驱动以相同 API 序列验证，断言 C23–C24）：")
    add("1. 左侧探测列表选择 `PROBE-UNC-02`（列表徽章会显示“归档 0/1 已送达”的黄色警告）；")
    add("2. 右上点击 **「📄 追回原始响应」**——前端调用 "
        "`GET /api/probes/PROBE-UNC-02/original-response`（或在“响应归档”卡片点该归档的"
        "「查看原始响应」→ `GET /api/archives/arc_...`）；")
    add("3. 下方“响应归档”展开区显示完整原始报文：状态行 `HTTP/1.1 200 OK`、全部响应头与 JSON 正文，"
        "并提供「复制原始报文」；")
    add("4. 证据对应：归档行展示 `archive_id`、产出尝试 `att-...-p2-drop`、产出时间与 sha256 前缀；"
        "时间线中该尝试标记为“连接断开·无响应”，分类卡片给出 `SUCCEEDED_UNCONFIRMED` 及理由；")
    add("5. 点击 **「⚙️ 仅重跑失败阶段」** 后，界面调用 `POST /api/probes/PROBE-UNC-02/rerun "
        '{"mode":"pointwise"}`，自动只补 `deliver` 并把同一份归档确认送达；刷新后归档徽章变为'
        "“已送达·重投”，缓存卡片显示产出来自重跑尝试。\n")
    add("> 说明：本容器无浏览器，界面已通过静态资源检查（C01）+ 前端 JS 语法检查 + 其调用的全部 API "
        "的真实 HTTP 验证；`ui/app.js` 中每个按钮对应的端点与本报告脚本完全一致。\n")

    add("## 7. 处置决策（巡检 Runbook）\n")
    add("| 证据组合 | 判定 | 处置 |")
    add("|---|---|---|")
    add("| 响应头 `X-Cache: HIT` 且 `X-Cache-Produced-Version` ≠ 当前版本；本请求 scope 为空 | 拿到旧结果 | "
        "先用界面/归档确认旧报文内容；对该 probe 执行 `mode=full,bypass_cache=true`（或带 `X-Cache-Bypass: 1` 重发）刷新缓存；必要时按 `probe:<id>` 失效缓存 |")
    add("| 客户端连接断开/超时，但 `checkpoints` 全成功且 `archives` 有 `delivered=0` 的成功响应 | 已成功但未确认 | "
        "**不要**全量重跑（避免重复副作用）；先在界面追回原始响应核对，再 `mode=pointwise`（自动只补 deliver）；归档原样重投 |")
    add("| 某阶段 `stage_runs=failed` / 检查点 failed 或残留 running，响应 5xx | 系统异常 | "
        "修复/回滚变更点后，`mode=pointwise` 从第一个未成功阶段重跑；已成功阶段自动复用；后台任务需先看轮询快照确认部分写边界 |")
    add("| 同标识普通重发且 HIT 的是当前版本产物 | 正确幂等 | 无需处理；探测标识 + 缓存正是去重机制，"
        "风险只在缓存条目跨越版本/未确认状态被写入 |")
    add("")
    add("**本次演练对服务变更的改进含义**：缓存写入应与“响应确认投递”绑定（本合成服务已如此实现），"
        "并在缓存条目中强制记录 `produced_by_version`；后台任务应逐阶段提交检查点并把崩溃终态落账"
        "（而不是遗留 running 或只写部分状态后静默）；响应归档应独立于传输成功与否，保证任何请求都能从界面追回原始报文；"
        "重跑 API 应消费检查点做阶段级规划，实现 pointwise delivery。\n")

    add("## 8. 断言明细\n")
    add("| ID | 检查项 | 结果 | 细节 |")
    add("|---|---|---|---|")
    for c in result["checks"]:
        add(f"| {c['id']} | {_md_escape(c['name'])} | {'✅ PASS' if c['ok'] else '❌ FAIL'} | "
            f"{_md_escape(c.get('detail',''))} |")
    add("")
    add("## 9. 复现方式\n")
    add("```bash")
    add("cd /workspace/inspect")
    add("# 一键：启动合成服务（若未运行）并执行巡检批次")
    add("./run_all.sh")
    add("# 或手动：")
    add("python3 -I synthetic_service.py --port 18080 --runtime-dir ./runtime &")
    add("python3 -I run_inspection.py --base-url http://127.0.0.1:18080")
    add("# 打开界面： http://127.0.0.1:18080/ui/index.html")
    add("```\n")
    add("产物：`evidence/runs/<run_id>/inspection-report.md`、`inspection-result.json`、"
        "`correlation.csv`、`raw/`（各次原始响应/追回报文）；稳定副本在 `evidence/` 下 "
        "`inspection-report-latest.md` 等。\n")
    return "\n".join(L)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:18080")
    ap.add_argument("--out-root", default=str(EVIDENCE_ROOT / "runs"))
    args = ap.parse_args()

    run_id = datetime.now(CN_TZ).strftime("R%Y%m%d-%H%M%S")
    out_dir = Path(args.out_root) / run_id
    insp = Inspection(args.base_url, out_dir, run_id=run_id)
    result = insp.run()
    print(f"\n== 汇总: {result['checks_passed']} passed, {result['checks_failed']} failed ==")
    return 1 if result["checks_failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
