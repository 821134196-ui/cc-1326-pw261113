# 服务变更后本地合成巡检报告（R20261203-111104）

- 生成时间：2026-12-03T11:11:11+08:00（Asia/Shanghai）
- 目标服务：`probe-inspection-synth`（本地合成，http://127.0.0.1:18080）
- 变更版本：`2.3.0-pointwise`（变更前缓存基线：`2.2.9`）
- 巡检方式：HTTP 实发请求穿过缓存闸门 → 点式阶段管线 → SQLite 阶段账本/缓存/归档交叉取证
- 断言结果：**40 通过 / 0 失败**（共 40 项）

## 1. 巡检要回答的三个问题

1. 每个探测请求的**真实处理范围**（实际执行了哪些阶段、复用了哪些检查点）与其**响应、缓存证据**是否对得上；
2. 把现场区分为 **系统异常 / 已成功但未确认 / 拿到旧结果** 三类；
3. 验证能否**只重跑失败阶段**（pointwise rerun），以及如何**从界面追回原始响应**。

## 2. 合成服务与证据模型

```
浏览器界面 (ui/index.html + app.js)
   │  ① 发送探测 / 查看证据 / 追回原始响应 / 点式重跑
   ▼
HTTP 服务 synthetic_service.py (stdlib, 127.0.0.1:18080)
   │
   ├─ CacheGate  键 probe:<probe_id>；HIT 即短路，本请求 scope=[]
   │             仅在响应确认投递后 SET；条目记录产出版本/尝试/时间
   ├─ Pipeline   validate → collect → analyze(变更点) → deliver
   │             每阶段写 stage_runs + checkpoints（逐阶段提交=部分状态可见）
   ├─ Worker     execution=background 时后台线程执行，可 crash 留 running 检查点
   ├─ Archive    每个产出响应（success/error）原样落 archives 表（含原始报文哈希）
   └─ Rerun      /api/probes/<id>/rerun {mode:pointwise} 按检查点规划：
                跳过已成功阶段；未确认时只补 deliver 并原样复用归档报文

证据库 inspect/runtime/state.db：attempts / stage_runs / checkpoints /
cache_entries / cache_events / archives / jobs / events
```

## 3. 逐请求关联总表（请求范围 × 响应 × 缓存 × 分类）

| 场景 | probe_id | attempt_id | 触发 | 客户端所见 | HTTP | 实际执行阶段 | 复用阶段 | 缓存 | 分类 |
|---|---|---|---|---|---|---|---|---|---|
| p3-baseline | `PROBE-OLD-03` | `att-111104-p3-base` | dispatch | http_200 | 200 | validate→collect→analyze→deliver | — | MISS | **全新处理成功** `OK_FRESH` |
| p1-system-error | `PROBE-SYSERR-01` | `att-111104-p1-err` | dispatch | http_500 | 500 | validate→collect→analyze | — | MISS | **系统异常 · 含后台部分状态** `SYSTEM_EXCEPTION` |
| p1-pointwise-rerun | `PROBE-SYSERR-01` | `att-111104-p1-rerun` | rerun | http_200 | 200 | analyze→deliver | validate、collect | RERUN | **点式重跑成功（仅重跑失败阶段）** `OK_RECOVERED_POINTWISE` |
| p2-unconfirmed | `PROBE-UNC-02` | `att-111104-p2-drop` | dispatch | transport_drop | — | validate→collect→analyze→deliver | — | MISS | **已成功但未确认** `SUCCEEDED_UNCONFIRMED` |
| p2-deliver-rerun | `PROBE-UNC-02` | `att-111104-p2-redeliver` | rerun | http_200 | 200 | deliver | validate、collect、analyze | RERUN | **点式重跑成功（仅重跑失败阶段）** `OK_RECOVERED_POINTWISE` |
| p2-redispatch-hit | `PROBE-UNC-02` | `att-111104-p2-redispatch` | dispatch | http_200 | 200 | （空/短路） | — | HIT←att-111104-p2-redeliver@2.3.0-pointwise | **命中当前已确认缓存（正确幂等）** `OK_CACHED_CONFIRMED` |
| p3-stale-old-result | `PROBE-OLD-03` | `att-111104-p3-stale` | dispatch | http_200 | 200 | （空/短路） | — | HIT←att-111104-p3-base@2.2.9 | **拿到旧结果** `STALE_OLD_RESULT` |
| p3-bypass-fresh | `PROBE-OLD-03` | `att-111104-p3-fresh` | rerun | http_200 | 200 | validate→collect→analyze→deliver | — | BYPASS | **全新处理成功** `OK_FRESH` |
| p3-after-refresh-hit | `PROBE-OLD-03` | `att-111104-p3-after` | dispatch | http_200 | 200 | （空/短路） | — | HIT←att-111104-p3-fresh@2.3.0-pointwise | **命中当前已确认缓存（正确幂等）** `OK_CACHED_CONFIRMED` |
| p4-background-partial | `PROBE-PART-04` | `att-111104-p4-bg` | dispatch | background_failed | — | validate→collect | — | MISS | **系统异常 · 含后台部分状态** `SYSTEM_EXCEPTION` |
| p4-pointwise-rerun | `PROBE-PART-04` | `att-111104-p4-rerun` | rerun | http_200 | 200 | analyze→deliver | validate、collect | RERUN | **点式重跑成功（仅重跑失败阶段）** `OK_RECOVERED_POINTWISE` |

## 4. 三类现场的证据链

### 4.1 系统异常 —— PROBE-SYSERR-01（analyze 变更回归）

**尝试 `att-111104-p1-err`** → 分类：**系统异常 · 含后台部分状态** （`SYSTEM_EXCEPTION`）

- 失败/中断阶段：analyze；阶段记录：分析(变更点)(analyze) 注入异常：服务变更后回归
- 本次请求真实执行范围：validate → collect → analyze
- 已成功并提交检查点的阶段保留：validate、collect
- 后台仅写出部分状态，未完成项：analyze:failed

### 4.2 已成功但未确认 —— PROBE-UNC-02（投递 ack 丢失）

**尝试 `att-111104-p2-drop`** → 分类：**已成功但未确认** （`SUCCEEDED_UNCONFIRMED`）

- 客户端视角：transport_drop（连接被关闭、无 HTTP 状态行/响应体），巡检交换记录 att-111104-p2-drop 捕获 RemoteDisconnected/连接断开
- 服务端真实处理范围：validate → collect → analyze → deliver，四个检查点全部成功=True
- 原始成功响应已归档 arc_e015bcc0f43b（delivered=0，sha256=f6d7b0c94c938f22…），可经界面/API 追回
- 因投递未确认，缓存写入步骤未执行 → 同标识重跑不会读到这份结果
- 传输层记录：`RemoteDisconnected: Remote end closed connection without response`（耗时 881 ms）

界面追回的原始响应（归档 `arc_e015bcc0f43b`，sha256 `f6d7b0c94c938f2269447bf3389e563006577ffeb4f85ed992e62390f46da2f5`）：

```http
HTTP/1.1 200 OK
Content-Type: application/json; charset=utf-8
X-Service-Version: 2.3.0-pointwise
X-Probe-Id: PROBE-UNC-02
X-Archive-Id: arc_e015bcc0f43b

{
  "probe_id": "PROBE-UNC-02",
  "request_id": "att-111104-p2-drop",
  "service": "probe-inspection-synth",
  "service_version": "2.3.0-pointwise",
  "seed": "p2-ack-loss-case",
  "stages": [
    "validate",
    "collect",
    "analyze",
    "deliver"
  ],
  "validate": {
    "valid": true,
    "payload_sha256": "0dce203c15636c6f7f0c0605a71aa704036bc4e09fbc5ca2d43393a2f9979d27",
    "seed": "p2-ack-loss-case",
    "has_seed": true
  },
  "collect": {
    "metrics": {
      "samples": 128,
      "latency_p50_ms": 50.7,
      "latency_p95_ms": 106.0,
      "error_rate": 0.0375,
      "throughput_qps": 925.4
    },
    "source": "synthetic-telemetry"
  },
  "analysis": {
    "analyzer": "analyzer-v2",
    "verdict": "normal",
    "score": 0.1636,
    "features": [
      {
        "name": "latency_budget",
        "value": 0.53
      },
      {
        "name": "error_pressure",
        "value": 0.938
      },
      {
        "name": "throughput_headroom",
        "value": 0.925
      },
      {
        "name": "seed_signal",
        "value": 0.164
      }
    ],
    "mode": "pointwise-delivery"
  },
  "archive_id": "arc_e015bcc0f43b",
  "generated_at": "2026-12-03T11:11:08+08:00"
}
```

### 4.3 拿到旧结果 —— PROBE-OLD-03（同标识命中 2.2.9 缓存）

**尝试 `att-111104-p3-base`** → 分类：**全新处理成功** （`OK_FRESH`）

- 完整执行：validate → collect → analyze → deliver
- 响应已归档并写入缓存

**尝试 `att-111104-p3-stale`** → 分类：**拿到旧结果** （`STALE_OLD_RESULT`）

- 本次请求 att-111104-p3-stale 被缓存闸门短路，真实处理范围为空（executed_stages=[]）
- 缓存 probe:PROBE-OLD-03 由 att-111104-p3-base 于 2026-12-03 11:11:05 以版本 2.2.9 写入，早于本次服务变更（当前 2.3.0-pointwise）
- 响应体 service_version=2.2.9，与当前变更版本不一致 → 客户端拿到的是上一次成功结果

旧缓存命中时客户端实际收到的变更前报文（`raw/p3-stale-old-result__*`）与绕缓存后新报文（`raw/p3-bypass-fresh__*`）已原样保存，可直接逐字段比对 `service_version` / `analyzer` / `legacy_result` vs `analysis.features`。

### 4.4 后台部分状态 —— PROBE-PART-04（worker 于 analyze 崩溃）

**尝试 `att-111104-p4-bg`** → 分类：**系统异常 · 含后台部分状态** （`SYSTEM_EXCEPTION`）

- 失败/中断阶段：analyze；阶段记录：worker 崩溃（模拟），阶段未写出终态
- 本次请求真实执行范围：validate → collect
- 已成功并提交检查点的阶段保留：validate、collect
- 后台仅写出部分状态，未完成项：analyze:running

## 5. 验证一：是否可以只重跑失败阶段

**结论：可以。** 点式重跑以检查点账本为依据规划执行范围，已成功阶段以 `reused` 方式跳过，新产生的 `stage_runs` 只覆盖失败/未确认阶段，且不会重复产生副作用阶段。实测：

| 场景 | 故障/缺口 | 自动规划起点 | 重跑实际执行 | 复用 | 结果 |
|---|---|---|---|---|---|
| PROBE-SYSERR-01 | analyze 抛异常 | `analyze` | analyze → deliver | validate, collect | ✅ 成功并刷新确认 |
| PROBE-UNC-02 | 投递丢包、归档未确认 | `deliver` | deliver（原样复用归档报文） | validate, collect, analyze | ✅ 成功并刷新确认 |
| PROBE-OLD-03 | 旧缓存需整体刷新 | `full+bypass` | validate → collect → analyze → deliver | 无（显式全量） | ✅ 成功并刷新确认 |
| PROBE-PART-04 | 后台 analyze 崩溃、检查点 running | `analyze` | analyze → deliver | validate, collect | ✅ 成功并刷新确认 |

调用方式（界面按钮等价）：

```bash
# 自动点式：服务端按 checkpoints 找第一个未成功阶段；全部成功但最近尝试未确认时只补 deliver
curl -s -X POST http://127.0.0.1:18080/api/probes/PROBE-SYSERR-01/rerun \
  -H "Content-Type: application/json" -H "X-Attempt-Id: att-operator-001" \
  -d '{"mode":"pointwise"}' -D -

# 也可显式指定起点（只重跑某阶段及其下游）
curl -s -X POST http://127.0.0.1:18080/api/probes/PROBE-PART-04/rerun \
  -H "Content-Type: application/json" -d '{"mode":"pointwise","from_stage":"analyze"}'

# 怀疑缓存是旧结果时：绕缓存全量重跑并覆盖缓存
curl -s -X POST http://127.0.0.1:18080/api/probes/PROBE-OLD-03/rerun \
  -H "Content-Type: application/json" -d '{"mode":"full","bypass_cache":true}'
```

关键不变量（已由断言 C05–C07、C26–C29、C55–C56 验证）：
- 重跑响应头 `X-Stage-Scope` 只含本次真正执行的阶段，`X-Reused-Stages` 列出复用检查点；
- `stage_runs` 中重跑尝试的行只属于被重跑阶段；旧检查点 `produced_by_attempt` 不变；
- P2 的 deliver 重跑直接复用未送达归档的**原始报文字节**，重跑响应 sha256 与归档一致（C27），证明“追回的原始响应”与“点式补投递”是同一份数据，不需要重算分析结果。

## 6. 验证二：怎样从界面追回原始响应

界面地址：**http://127.0.0.1:18080/ui/index.html**（服务在巡检期间保持运行）。

操作路径（已由驱动以相同 API 序列验证，断言 C23–C24）：
1. 左侧探测列表选择 `PROBE-UNC-02`（列表徽章会显示“归档 0/1 已送达”的黄色警告）；
2. 右上点击 **「📄 追回原始响应」**——前端调用 `GET /api/probes/PROBE-UNC-02/original-response`（或在“响应归档”卡片点该归档的「查看原始响应」→ `GET /api/archives/arc_...`）；
3. 下方“响应归档”展开区显示完整原始报文：状态行 `HTTP/1.1 200 OK`、全部响应头与 JSON 正文，并提供「复制原始报文」；
4. 证据对应：归档行展示 `archive_id`、产出尝试 `att-...-p2-drop`、产出时间与 sha256 前缀；时间线中该尝试标记为“连接断开·无响应”，分类卡片给出 `SUCCEEDED_UNCONFIRMED` 及理由；
5. 点击 **「⚙️ 仅重跑失败阶段」** 后，界面调用 `POST /api/probes/PROBE-UNC-02/rerun {"mode":"pointwise"}`，自动只补 `deliver` 并把同一份归档确认送达；刷新后归档徽章变为“已送达·重投”，缓存卡片显示产出来自重跑尝试。

> 说明：本容器无浏览器，界面已通过静态资源检查（C01）+ 前端 JS 语法检查 + 其调用的全部 API 的真实 HTTP 验证；`ui/app.js` 中每个按钮对应的端点与本报告脚本完全一致。

## 7. 处置决策（巡检 Runbook）

| 证据组合 | 判定 | 处置 |
|---|---|---|
| 响应头 `X-Cache: HIT` 且 `X-Cache-Produced-Version` ≠ 当前版本；本请求 scope 为空 | 拿到旧结果 | 先用界面/归档确认旧报文内容；对该 probe 执行 `mode=full,bypass_cache=true`（或带 `X-Cache-Bypass: 1` 重发）刷新缓存；必要时按 `probe:<id>` 失效缓存 |
| 客户端连接断开/超时，但 `checkpoints` 全成功且 `archives` 有 `delivered=0` 的成功响应 | 已成功但未确认 | **不要**全量重跑（避免重复副作用）；先在界面追回原始响应核对，再 `mode=pointwise`（自动只补 deliver）；归档原样重投 |
| 某阶段 `stage_runs=failed` / 检查点 failed 或残留 running，响应 5xx | 系统异常 | 修复/回滚变更点后，`mode=pointwise` 从第一个未成功阶段重跑；已成功阶段自动复用；后台任务需先看轮询快照确认部分写边界 |
| 同标识普通重发且 HIT 的是当前版本产物 | 正确幂等 | 无需处理；探测标识 + 缓存正是去重机制，风险只在缓存条目跨越版本/未确认状态被写入 |

**本次演练对服务变更的改进含义**：缓存写入应与“响应确认投递”绑定（本合成服务已如此实现），并在缓存条目中强制记录 `produced_by_version`；后台任务应逐阶段提交检查点并把崩溃终态落账（而不是遗留 running 或只写部分状态后静默）；响应归档应独立于传输成功与否，保证任何请求都能从界面追回原始报文；重跑 API 应消费检查点做阶段级规划，实现 pointwise delivery。

## 8. 断言明细

| ID | 检查项 | 结果 | 细节 |
|---|---|---|---|
| C00 | 合成服务健康检查 + UI 资产可达 | ✅ PASS | 2.3.0-pointwise |
| C01 | 界面静态资源（index/app.js/styles.css）可加载且含追回与点式重跑逻辑 | ✅ PASS | status=200/200/200 |
| C11 | 变更前基线请求以 2.2.9 旧形态成功并写缓存 | ✅ PASS | status=200 ver=2.2.9 |
| C12 | 缓存条目记录产出版本 2.2.9 与基线尝试 | ✅ PASS | {"key": "probe:PROBE-OLD-03", "produced_by_attempt": "att-111104-p3-base", "produced_by_version": "2.2.9", "produced_at": 1796267465.9898014, "hit_count": 0} |
| C02 | P1 首次请求返回 500 且错误锚定 analyze 阶段 | ✅ PASS | status=500 body={   "error": {     "code": "STAGE_EXCEPTION",     "stage": "analyze",     "stage_cn": "分析(变更点)",     "type": "STAGE_EXCEPTION",     "message": "分析(变更点)(analyze) |
| C03 | P1 分类=系统异常，范围含 validate/collect/analyze(failed) | ✅ PASS | 系统异常 · 含后台部分状态 |
| C03b | 阶段账本：analyze=failed 且 validate/collect=succeeded 归属本次尝试 | ✅ PASS | [["analyze", "failed", "att-111104-p1-err"], ["collect", "succeeded", "att-111104-p1-err"], ["validate", "succeeded", "att-111104-p1-err"]] |
| C04 | P1 点式重跑返回 200 | ✅ PASS | status=200 {   "probe_id": "PROBE-SYSERR-01",   "request_id": "att-111104-p1-rerun",   "service": "probe-inspection-synth",   "service_version": "2.3.0-pointwise",   "seed |
| C05 | P1 重跑真实范围仅 analyze,deliver；复用 validate,collect；起点 analyze | ✅ PASS | scope=analyze,deliver reuse=validate,collect from=analyze |
| C06 | P1 重跑分类=OK_RECOVERED_POINTWISE | ✅ PASS | 点式重跑成功（仅重跑失败阶段） |
| C07 | 账本交叉验证：重跑尝试未重复执行 validate/collect，检查点归属保持 | ✅ PASS | new_runs={'analyze': 'succeeded', 'deliver': 'succeeded'} cp_owners={'validate': 'att-111104-p1-err', 'collect': 'att-111104-p1-err', 'analyze': 'att-111104-p1-rerun', 'deliver': 'att-111104-p1-rerun'} |
| C08 | P1 重跑后缓存以当前版本写入 | ✅ PASS | {"key": "probe:PROBE-SYSERR-01", "produced_by_attempt": "att-111104-p1-rerun", "produced_by_version": "2.3.0-pointwise", "produced_at": 1796267467.3116431, "hit_count": 0} |
| C20 | P2 首次请求在传输层丢失响应（客户端无 HTTP 响应） | ✅ PASS | transport=drop err=RemoteDisconnected: Remote end closed connection without response |
| C21 | P2 分类=SUCCEEDED_UNCONFIRMED，且服务端四阶段全部执行成功 | ✅ PASS | 已成功但未确认 |
| C22 | P2 原始成功响应已归档且 delivered=0（未确认状态） | ✅ PASS | {"archive_id": "arc_e015bcc0f43b", "probe_id": "PROBE-UNC-02", "attempt_id": "att-111104-p2-drop", "kind": "success", "status_code": 200, "body_hash": "f6d7b0c94c938f2269447bf3389e563006577ffeb4f85ed992e62390f46da2f5", "produced_at": 179626 |
| C23 | 界面追回链路（/api/archives/<id> 与 /original-response）返回同一原始报文 | ✅ PASS | hash=f6d7b0c94c938f22 raw_prefix='HTTP/1.1 200 OK\nContent-Type: applicatio' |
| C24 | 追回的原始响应内容属于变更后版本且含 analyzer-v2 新结构 | ✅ PASS | {"service_version": "2.3.0-pointwise", "analysis": {"analyzer": "analyzer-v2", "verdict": "normal", "score": 0.1636, "features": [{"name": "latency_budget", "value": 0.53}, {"name": "error_pressure", "value": 0.938}, {"name": "throughput_he |
| C24b | 归档 ID 三处一致（archives 主键 / X-Archive-Id 头 / body.archive_id） | ✅ PASS | row=arc_e015bcc0f43b header=arc_e015bcc0f43b body=arc_e015bcc0f43b |
| C25 | P2 deliver 点重跑返回 200 | ✅ PASS | status=200 {   "probe_id": "PROBE-UNC-02",   "request_id": "att-111104-p2-drop",   "service": "probe-inspection-synth",   "service_version": "2.3.0-pointwise",   "seed": " |
| C26 | P2 重跑范围仅 deliver；复用 validate/collect/analyze；起点 deliver | ✅ PASS | scope=deliver reuse=validate,collect,analyze from=deliver |
| C27 | P2 重跑响应与界面追回的原始响应逐字节一致（归档原样再投递） | ✅ PASS | rerun=f6d7b0c94c938f22 original=f6d7b0c94c938f22 |
| C28 | P2 重跑分类=OK_RECOVERED_POINTWISE，归档已置 delivered 并记录重投尝试 | ✅ PASS | 点式重跑成功（仅重跑失败阶段） |
| C29 | 同一归档行被确认送达（delivered=1, redelivered_by=重跑尝试） | ✅ PASS | {"archive_id": "arc_e015bcc0f43b", "probe_id": "PROBE-UNC-02", "attempt_id": "att-111104-p2-drop", "kind": "success", "status_code": 200, "body_hash": "f6d7b0c94c938f2269447bf3389e563006577ffeb4f85ed992e62390f46da2f5", "produced_at": 179626 |
| C30 | P2 同标识再请求 X-Cache=HIT 且产出来自当前重跑（分类 OK_CACHED_CONFIRMED） | ✅ PASS | x-cache=HIT producer=att-111104-p2-redeliver class=OK_CACHED_CONFIRMED |
| C40 | P3 变更后同标识请求被缓存 HIT 短路 | ✅ PASS | x-cache=HIT producer=att-111104-p3-base |
| C41 | 返回体是变更前 2.2.9 旧形态（rules-v1/legacy_result） | ✅ PASS | {"service_version": "2.2.9", "analyzer": "rules-v1"} |
| C42 | P3 分类=STALE_OLD_RESULT，且本次真实处理范围为空 | ✅ PASS | 拿到旧结果 |
| C43 | P3 绕缓存重跑 200 且完整执行四阶段 | ✅ PASS | status=200 scope=validate,collect,analyze,deliver |
| C44 | P3 新响应为 2.3.0 新结构（analyzer-v2/features），与旧结果不同 | ✅ PASS | {"service_version": "2.3.0-pointwise", "analysis": {"analyzer": "analyzer-v2", "verdict": "review", "score": 0.9685, "features": [{"name": "latency_budget", "value": 0.625}, {"name": "error_pressure", "value": 0.115}, {" |
| C45 | 缓存已被新尝试覆盖（producer=新尝试 @2.3.0） | ✅ PASS | {"key": "probe:PROBE-OLD-03", "produced_by_attempt": "att-111104-p3-fresh", "produced_by_version": "2.3.0-pointwise", "produced_at": 1796267470.0605688, "hit_count": 1} |
| C46 | 缓存刷新后同标识再请求命中的是当前版本（不再是旧结果） | ✅ PASS | producer_ver=2.3.0-pointwise class=OK_CACHED_CONFIRMED |
| C50 | P4 后台分发返回 202 + job_id | ✅ PASS | status=202 body={   "accepted": true,   "probe_id": "PROBE-PART-04",   "attempt_id": "att-111104-p4-bg",   "job_id": "job_0249dad644ec",   "status": "queued",   "state_url": "/ |
| C51 | 后台任务终态=failed（analyze 崩溃） | ✅ PASS | job=failed msg=worker 崩溃: worker crashed at stage analyze |
| C52 | 轮询快照与终态证明后台仅写出部分状态（validate/collect 成功，analyze 停留 running） | ✅ PASS | snapshots=6 final={'validate': 'succeeded', 'collect': 'succeeded', 'analyze': 'running'} |
| C53 | P4 分类=系统异常（含后台部分状态） | ✅ PASS | 系统异常 · 含后台部分状态 |
| C53b | 崩溃账本无重复 running 行且崩溃原因落入分类证据（无空阶段记录） | ✅ PASS | analyze_rows=[('running', 'worker 崩溃（模拟），阶段未写出终态')] |
| C54 | P4 自动点式重跑返回 200 且规划起点=analyze | ✅ PASS | status=200 from=analyze body={   "probe_id": "PROBE-PART-04",   "request_id": "att-111104-p4-rerun",   "service": "probe-inspection-synth",   "servic |
| C55 | P4 重跑只执行 analyze,deliver，复用后台已写出的 validate,collect | ✅ PASS | scope=analyze,deliver reuse=validate,collect |
| C56 | P4 检查点归属：validate/collect 仍属于后台尝试，analyze/deliver 属于重跑 | ✅ PASS | {"validate": "att-111104-p4-bg", "collect": "att-111104-p4-bg", "analyze": "att-111104-p4-rerun", "deliver": "att-111104-p4-rerun"} |
| C57 | P4 重跑后缓存以当前版本可用 | ✅ PASS | {"key": "probe:PROBE-PART-04", "produced_by_attempt": "att-111104-p4-rerun", "produced_by_version": "2.3.0-pointwise", "produced_at": 1796267471.3459787, "hit_count": 0} |

## 9. 复现方式

```bash
cd /workspace/inspect
# 一键：启动合成服务（若未运行）并执行巡检批次
./run_all.sh
# 或手动：
python3 -I synthetic_service.py --port 18080 --runtime-dir ./runtime &
python3 -I run_inspection.py --base-url http://127.0.0.1:18080
# 打开界面： http://127.0.0.1:18080/ui/index.html
```

产物：`evidence/runs/<run_id>/inspection-report.md`、`inspection-result.json`、`correlation.csv`、`raw/`（各次原始响应/追回报文）；稳定副本在 `evidence/` 下 `inspection-report-latest.md` 等。
