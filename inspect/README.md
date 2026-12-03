# 服务变更后的本地合成巡检（pointwise-delivery）

针对命题「测试请求穿过缓存、后台任务可能只写出部分状态、沿用相同探测标识重跑可能读到上一次成功结果」，
本目录是一套**零外部依赖、可离线复跑**的本地合成巡检栈：

- `synthetic_service.py`：忠实模拟「服务变更后」的目标服务（Python 3.11 标准库 + SQLite），
  内含缓存闸门、四阶段点式管线、逐阶段账本/检查点/产物、响应归档、后台 worker 与故障注入；
- `run_inspection.py`：真实发 HTTP 请求的巡检驱动，把**每次请求的真实处理范围 × 响应 × 缓存/账本证据**
  关联起来，独立分类并执行 40 项机器断言，产出中文报告、关联 CSV、结构化 JSON 与原始报文；
- `ui/`：原生 JS 单页控制台（无构建），可查看证据、**从界面追回原始响应**、**仅重跑失败阶段**、绕缓存全量重跑、注入故障。

最近一次完整批次：**`R20261203-111104` → 40 通过 / 0 失败**（2026-12-03，Asia/Shanghai）。

## 快速开始

```bash
cd /workspace/inspect
./run_all.sh                 # 若 18080 未占用则后台启动服务，然后执行整批巡检
# 可选：./run_all.sh 18090  或  PORT=18090 ./run_all.sh
./stop.sh                    # 停止服务（按 runtime/server.pid，兜底 pkill）
```

- 巡检控制台：<http://127.0.0.1:18080/ui/index.html>
- 健康检查：<http://127.0.0.1:18080/healthz> （返回 `version: 2.3.0-pointwise`）
- 最新报告：[`evidence/inspection-report-latest.md`](evidence/inspection-report-latest.md)
- 关联表：[`evidence/correlation-latest.csv`](evidence/correlation-latest.csv)（utf-8-sig，Excel 可直接打开）
- 结构化结果：[`evidence/inspection-result-latest.json`](evidence/inspection-result-latest.json)（含全部 HTTP 交换、断言、轮询快照）

环境要求：Python ≥ 3.11（仅标准库；脚本一律以 `python3 -I` 运行）、`curl`、`bash`。
界面为原生静态资源，无需 Node 构建；本容器无浏览器，界面已通过资源可达性检查（C01）、
`node --check ui/app.js` 以及其调用的全部 REST API 的真实 HTTP 验证。

## 场景与判定映射（一批 11 次请求 / 4 个探测）

| 探测 | 场景 | 关键尝试（R20261203-111104） | 客户端所见 | 真实处理范围 | 缓存/归档证据 | 分类 |
|---|---|---|---|---|---|---|
| `PROBE-SYSERR-01` | 变更点 analyze 注入 `raise` | `...-p1-err` | HTTP 500（STAGE_EXCEPTION@analyze） | validate→collect→**analyze(failed)** | stage_runs/检查点：validate、collect 归属本尝试且成功 | **系统异常** `SYSTEM_EXCEPTION` |
| `PROBE-SYSERR-01` | 自动点式重跑 | `...-p1-rerun` | HTTP 200 | 仅 **analyze→deliver**；复用 validate、collect | 新 stage_runs 只覆盖 2 阶段；旧检查点 `produced_by_attempt` 不变；缓存刷新为 2.3.0 | 点式恢复 `OK_RECOVERED_POINTWISE` |
| `PROBE-UNC-02` | `drop_ack@deliver_transport`：服务端成功归档后关闭 socket | `...-p2-drop` | **transport_drop**（RemoteDisconnected，无响应） | validate→collect→analyze→deliver 全成功 | 归档 `arc_e015bcc0f43b`（delivered=0，sha256 `f6d7b0c9…`）；缓存**未写** | **已成功但未确认** `SUCCEEDED_UNCONFIRMED` |
| `PROBE-UNC-02` | 界面追回 + 点式补投递 | `...-p2-redeliver` | HTTP 200 | 仅 **deliver**；复用前三阶段 | 重跑响应体与追回归档**逐字节同哈希**；归档置 delivered，`redelivered_by=...-p2-redeliver` | 点式恢复 `OK_RECOVERED_POINTWISE` |
| `PROBE-UNC-02` | 同标识再次普通请求 | `...-p2-redispatch` | HTTP 200 `X-Cache: HIT` | 空（短路） | HIT 产出来自重跑尝试 @2.3.0 | 正确幂等 `OK_CACHED_CONFIRMED` |
| `PROBE-OLD-03` | 变更前以 2.2.9 播种成功缓存 | `...-p3-base` | HTTP 200（`analyzer: rules-v1`） | 四阶段全执行 | 缓存 `probe:PROBE-OLD-03` 记录 `produced_by_version=2.2.9` | `OK_FRESH`（基线） |
| `PROBE-OLD-03` | 变更后沿用同标识重放 | `...-p3-stale` | HTTP 200，体为 2.2.9 旧形态 | **空（缓存短路）** | HIT←`...-p3-base@2.2.9` ≠ 当前 2.3.0 | **拿到旧结果** `STALE_OLD_RESULT` |
| `PROBE-OLD-03` | 绕缓存全量重跑 | `...-p3-fresh` | HTTP 200（analyzer-v2/features） | 四阶段全执行（BYPASS） | 缓存被覆盖为 `...-p3-fresh@2.3.0` | `OK_FRESH` |
| `PROBE-OLD-03` | 刷新后同标识再请求 | `...-p3-after` | HTTP 200 HIT | 空 | HIT←新尝试 @2.3.0 | `OK_CACHED_CONFIRMED` |
| `PROBE-PART-04` | 后台执行 `crash@analyze`，worker 死亡 | `...-p4-bg` | 202→job failed；轮询见部分写 | validate→collect；analyze 检查点残留 `running` | 4 次轮询快照证明边界；账本仅 1 条 analyze running 且带崩溃原因 | **系统异常·含后台部分状态** `SYSTEM_EXCEPTION` |
| `PROBE-PART-04` | 自动点式重跑 | `...-p4-rerun` | HTTP 200，`X-Rerun-From-Stage: analyze` | 仅 **analyze→deliver**；复用后台已写 validate、collect | 检查点归属：validate/collect 仍属 `...-p4-bg`，analyze/deliver 属重跑 | 点式恢复 `OK_RECOVERED_POINTWISE` |

## 命题两个验证问题的结论

1. **能否只重跑失败阶段？——可以，且已被断言证明。**
   重跑规划 `plan_pointwise` 以 `checkpoints` 账本为准：显式 `from_stage` 优先；否则取第一个非 succeeded 阶段
   （failed/running/missing）；四阶段全成功但最近尝试为传输丢包/200 未确认时，只补 `deliver`。
   已成功阶段的产物持久化在 `stage_outputs`，重跑时注入 `Pipeline.outputs` 供下游消费；
   响应头 `X-Stage-Scope` / `X-Reused-Stages` 如实声明本次范围；`stage_runs` 终态更新同一在途行（每阶段执行一行），
   旧检查点的 `produced_by_attempt` 不被改写。P1/P4 只跑 2 个阶段、P2 只跑 1 个阶段，均有 C05/C07、C26/C27、C55/C56 交叉验证。

2. **怎样从界面追回原始响应？——归档独立于传输成功，一键查看原始 HTTP 报文。**
   每个成功/错误响应在产出时即原样写入 `archives`（原始 body + 响应头 + sha256），丢包场景归档 `delivered=0`。
   界面路径：打开控制台 → 左侧选 `PROBE-UNC-02`（列表徽章提示「归档 0/1 已送达」）→
   右上 **「📄 追回原始响应」**（或在「响应归档」卡片点某归档的「查看原始响应」）→
   下方展示完整原始报文（状态行 + 头 + JSON 体）并可复制。
   对应 API：`GET /api/probes/PROBE-UNC-02/original-response` 与 `GET /api/archives/arc_...`，
   两者返回同一报文（C23），且归档主键、`X-Archive-Id` 头、body `archive_id` 三处一致（C24b）。
   随后点 **「⚙️ 仅重跑失败阶段」**，服务端只补 deliver 并**原样复用归档字节**再投递（C27 哈希逐字节一致），
   归档翻为已送达并记录 `redelivered_by`，缓存写入当前版本。

## 界面操作手册（<http://127.0.0.1:18080/ui/index.html>）

- **左栏**：探测列表（每个 probe 的检查点芯片、缓存版本、归档送达 `n/m`、最近 job 状态）；
  顶部可填新 `probe_id` / `seed` / 执行方式（同步/后台）发起探测；
  「故障注入」折叠面板可选 probe 与故障（`raise@analyze` 500、`crash@analyze` 后台崩溃、
  `drop_ack@deliver_transport` 投递丢包），规则一次性消费、可一键清除。
- **右栏详情**：服务版本与连接状态；最近关键尝试的分类卡片（与驱动同一套分类规则）；
  缓存卡片（键/命中数/产出尝试/产出版本/写入时间/响应哈希）；尝试时间线（每条尝试的阶段 pill、
  HTTP/传输徽章、缓存事件、分类）；检查点表；响应归档列表 + 原始报文 `<pre>`（含复制）；事件流。
- **动作按钮**：`📄 追回原始响应`、`⚙️ 仅重跑失败阶段`（`POST /api/probes/<pid>/rerun {"mode":"pointwise"}`）、
  `↻ 绕缓存全量重跑`（`{"mode":"full","bypass_cache":true}`）；页面每 4 秒自动刷新。

## 手动 API 复验示例

```bash
B=http://127.0.0.1:18080
curl -s $B/healthz

# 追回 P2 未确认的原始响应（返回 raw_response 为完整 HTTP 报文）
curl -s $B/api/probes/PROBE-UNC-02/original-response | python3 -m json.tool

# 只重跑失败阶段（自动规划）；也可显式指定起点
curl -s -X POST $B/api/probes/PROBE-SYSERR-01/rerun \
  -H 'Content-Type: application/json' -H 'X-Attempt-Id: att-operator-001' \
  -d '{"mode":"pointwise"}' -D - -o /tmp/rerun.json

# 怀疑旧缓存：绕缓存全量重跑并覆盖
curl -s -X POST $B/api/probes/PROBE-OLD-03/rerun \
  -H 'Content-Type: application/json' -d '{"mode":"full","bypass_cache":true}'

# 自行注入一次投递丢包再观察（规则一次性）
curl -s -X POST $B/control/faults -H 'Content-Type: application/json' \
  -d '{"probe_id":"PROBE-UNC-02","rules":[{"at":"deliver_transport","kind":"drop_ack","once":true}]}'
curl -s -X POST $B/api/probes -H 'Content-Type: application/json' \
  -H 'X-Attempt-Id: att-manual-drop-1' \
  -d '{"probe_id":"PROBE-UNC-02","payload":{"seed":"manual"}}'   # 客户端将看到连接断开
```

## 证据模型与分类规则

- SQLite（WAL，`runtime/state.db`，随 `.gitignore` 忽略）表：`attempts`（含 scope/headers/
  executed/reused JSON、缓存 HIT 时点快照 `cache_producer_attempt/version`、客户端所见 `client_seen`）、
  `stage_runs`（每阶段执行一行，终态更新在途行）、`checkpoints`（逐阶段提交，部分状态可见）、
  `stage_outputs`（阶段产物，供点式重跑复用）、`cache_entries`/`cache_events`（键 `probe:<id>`，
  仅在确认投递后 SET，记录产出版本）、`archives`（原始报文+哈希+delivered/redelivered_by）、
  `jobs`、`events`。
- 驱动分类（`run_inspection.py:classify`，前端 `ui/app.js:classifyAttempt` 同规则）按优先级：
  缓存 HIT 且产出版本 ≠ 当前版本且非本尝试产出 → **STALE_OLD_RESULT**；
  `transport_drop` 且服务端检查点全成功、存在 delivered=0 归档 → **SUCCEEDED_UNCONFIRMED**；
  5xx / failed 阶段行 / 无终态的 running 残留 → **SYSTEM_EXCEPTION**（检查点含未完成项时标注「含后台部分状态」）；
  202 → ACCEPTED_202；rerun 且执行阶段 < 4 → OK_RECOVERED_POINTWISE；其余 200 → OK_FRESH；
  HIT 当前版本 → OK_CACHED_CONFIRMED。
- 关键设计取舍：**缓存写入与「响应确认投递」绑定**（丢包时不写缓存，避免未确认结果被同标识重放读到）；
  缓存条目强制带 `produced_by_version`，使旧结果可被机器判定；归档独立于传输成功；
  重跑消费检查点做阶段级规划，实现 pointwise delivery。

## 目录结构

```
inspect/
├── README.md                 # 本文件
├── run_all.sh                # 一键：起服务（如需要）+ 跑巡检
├── stop.sh                   # 停服务
├── synthetic_service.py      # 合成目标服务（HTTP + SQLite + 管线 + 故障注入 + UI 静态托管）
├── run_inspection.py         # 巡检驱动 / 分类器 / 40 断言 / 报告与证据写出
├── ui/
│   ├── index.html            # 控制台骨架
│   ├── app.js                # 前端逻辑（API 调用、分类镜像、渲染、轮询）
│   └── styles.css            # 暗色主题
├── runtime/                  # 运行期：state.db、server.log、server.pid（gitignore）
└── evidence/
    ├── latest.json           # 最新运行指针（run_id / 路径 / 通过数）
    ├── inspection-report-latest.md   # 最新中文报告（9 节 + 全断言明细表）
    ├── inspection-result-latest.json # 最新结构化全量结果
    ├── correlation-latest.csv        # 最新逐请求关联表
    └── runs/<R...>/                  # 每次批次的独立归档（报告/JSON/CSV/raw 原始报文）
```

> 注：`evidence/runs/R20261203-110317` 为修复过程中的上一完整批次（38 断言）；
> 当前权威结果以 `R20261203-111104`（40 断言，含归档 ID 三处一致 C24b、崩溃账本整洁 C53b）与 `*-latest.*` 为准。
