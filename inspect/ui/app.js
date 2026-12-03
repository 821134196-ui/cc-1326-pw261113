/* 合成巡检控制台前端（原生 JS，无构建依赖）
 * 所有操作都走与巡检驱动相同的 HTTP API：
 *   GET  /api/probes                      探测列表
 *   GET  /api/probes/<pid>/state          尝试/检查点/缓存/归档/事件全量证据
 *   GET  /api/archives/<aid>              追回原始响应（原始 HTTP 报文）
 *   GET  /api/probes/<pid>/original-response
 *   POST /api/probes                     发送探测（带缓存闸门）
 *   POST /api/probes/<pid>/rerun          点式重跑 {mode:'pointwise'|'full', from_stage?}
 *   POST /control/faults                  合成故障注入
 */
"use strict";

const $ = (sel) => document.querySelector(sel);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmtTime = (ts) => ts ? new Date(ts * 1000).toLocaleString("zh-CN", { hour12: false }) : "—";
const fmtClock = () => new Date().toLocaleTimeString("zh-CN", { hour12: false });

let selectedPid = null;
let refreshTimer = null;

async function api(path, opts = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(opts.headers || {}) },
    ...opts,
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  let data = null;
  try { data = await res.json(); } catch (_) { /* 非 JSON */ }
  if (!res.ok) {
    const msg = data?.error?.message || data?.error || `HTTP ${res.status}`;
    throw new Error(typeof msg === "string" ? msg : JSON.stringify(msg));
  }
  return data;
}

function toast(msg, kind = "") {
  const t = $("#toast");
  t.textContent = msg;
  t.className = "toast " + kind;
  t.hidden = false;
  clearTimeout(t._timer);
  t._timer = setTimeout(() => { t.hidden = true; }, 6000);
}

/* ---------------- 分类（与 run_inspection.py 的规则保持一致，仅用于界面标注） ---------------- */
function classifyAttempt(att, state) {
  const cache = state.cache;
  // HIT 时点快照优先（历史尝试对应的缓存条目可能已被后续重跑覆盖）
  const hitProducer = att.cache_producer_attempt || cache?.produced_by_attempt;
  const hitVersion = att.cache_producer_version || cache?.produced_by_version;
  if (att.cache_event === "HIT" || att.client_seen === "http_200" && att.executed_stages?.length === 0
      && att.trigger === "dispatch") {
    if (hitProducer && hitProducer !== att.attempt_id && hitVersion !== att.service_version) {
      return { cls: "stale", name: "拿到旧结果（STALE_OLD_RESULT）",
        reasons: [
          `本次请求 ${att.attempt_id} 被缓存短路，真实执行阶段为空：${JSON.stringify(att.executed_stages || [])}`,
          `缓存键 ${att.cache_key} 由 ${hitProducer} 以版本 ${hitVersion} 写入（HIT 时点快照）`,
          `本次请求运行于版本 ${att.service_version} → 响应是变更前的旧结果`,
        ] };
    }
    return { cls: "ok", name: "命中已确认缓存（正确幂等重放）",
      reasons: [`缓存由当前批次 ${hitProducer}@${hitVersion} 写入，与请求时版本 ${att.service_version} 一致`] };
  }
  if (att.client_seen === "transport_drop") {
    const arc = state.archives.find((a) => a.attempt_id === att.attempt_id && a.kind === "success");
    const allOk = state.checkpoints.every((c) => c.status === "succeeded");
    return { cls: "unconfirmed", name: "已成功但未确认（SUCCEEDED_UNCONFIRMED）",
      reasons: [
        `客户端视角：连接被断开、无 HTTP 响应（${att.client_seen}）`,
        `服务端范围：${(att.executed_stages || []).join(" → ")} 全部执行；检查点全成功=${allOk}`,
        arc ? `原始成功响应已归档 ${arc.archive_id}（delivered=${arc.delivered}，哈希 ${arc.body_hash?.slice(0, 12)}…），可从下方归档追回`
            : "未找到成功归档",
        "缓存未写入（投递确认前不缓存），因此同标识重跑不会读到这份未确认结果",
      ] };
  }
  const attRuns = state.stage_runs.filter((r) => r.attempt_id === att.attempt_id);
  const terminalStages = new Set(attRuns
    .filter((r) => r.status === "succeeded" || r.status === "failed")
    .map((r) => r.stage));
  const failedRun = attRuns.find((r) => r.status === "failed")
    || attRuns.find((r) => r.status === "running" && !terminalStages.has(r.stage));
  if (att.client_seen === "background_failed" || (att.http_status && att.http_status >= 500) || failedRun) {
    const stage = failedRun?.stage || att.rerun_from_stage || "?";
    const partial = state.checkpoints.some((c) => c.status !== "succeeded");
    return { cls: "error", name: "系统异常（SYSTEM_EXCEPTION）" + (partial ? " · 含后台部分状态" : ""),
      reasons: [
        `失败/中断阶段：${stage}（${failedRun?.detail || "见阶段运行记录"}）`,
        `本次真实执行范围：${(att.executed_stages || []).join(" → ") || "（无）"}`,
        `复用阶段：${(att.reused_stages || []).join("、") || "无"}`,
        partial ? "检查点存在未完成项（failed/running），后台任务只写出了部分状态" : "管线在失败阶段终止，后续阶段未执行",
      ] };
  }
  if (att.client_seen === "accepted_202") {
    const job = state.jobs.find((j) => j.attempt_id === att.attempt_id);
    return { cls: "info", name: "已受理后台任务（202）",
      reasons: [`job=${job?.job_id || "?"} 状态=${job?.status || "?"}`, job?.message || ""] };
  }
  if (att.client_seen === "http_200") {
    const scope = att.executed_stages || [];
    if (att.trigger === "rerun" && scope.length < 4) {
      return { cls: "ok", name: "点式重跑成功（仅重跑失败/未确认阶段）",
        reasons: [
          `本次只执行：${scope.join(" → ")}`,
          `复用检查点：${(att.reused_stages || []).join("、") || "无"}`,
          `重跑起点：${att.rerun_from_stage || "自动规划"}`,
          "结果已确认投递并刷新缓存",
        ] };
    }
    return { cls: "ok", name: "全新处理成功（OK_FRESH）",
      reasons: [`完整执行 4 个阶段：${scope.join(" → ")}`, "响应已归档并写入缓存"] };
  }
  return { cls: "info", name: `未知状态：${att.client_seen}`, reasons: [att.note || ""] };
}

/* ---------------- 列表 ---------------- */
async function loadProbes() {
  try {
    const data = await api("/api/probes");
    const list = $("#probe-list");
    const fp = $("#fault-probe");
    const prevFault = fp.value;
    fp.innerHTML = data.probes.map((p) => `<option value="${esc(p.probe_id)}">${esc(p.probe_id)}</option>`).join("");
    if (prevFault) fp.value = prevFault;
    if (!data.probes.length) {
      list.innerHTML = `<div class="loading">尚无探测记录，可在上方发送一个 probe_id。</div>`;
      return;
    }
    list.innerHTML = data.probes.map((p) => {
      const chips = [];
      const cs = p.checkpoints || [];
      const failed = cs.filter((c) => c.status === "failed").map((c) => c.stage);
      const running = cs.filter((c) => c.status === "running").map((c) => c.stage);
      if (failed.length) chips.push(`<span class="chip err">失败:${esc(failed.join(","))}</span>`);
      if (running.length) chips.push(`<span class="chip warn">残留running:${esc(running.join(","))}</span>`);
      if (!failed.length && !running.length && cs.length === 4) chips.push(`<span class="chip ok">4/4 检查点成功</span>`);
      if (p.cache) chips.push(`<span class="chip info">缓存@${esc(p.cache.produced_by_version)}</span>`);
      chips.push(`<span class="chip">尝试 ${p.attempt_count}</span>`);
      if (p.archives_total) chips.push(`<span class="chip ${p.archives_delivered < p.archives_total ? "warn" : "ok"}">归档 ${p.archives_delivered}/${p.archives_total} 已送达</span>`);
      if (p.latest_job_status) chips.push(`<span class="chip ${p.latest_job_status === "failed" ? "err" : "ok"}">job:${esc(p.latest_job_status)}</span>`);
      return `<button class="probe-item ${p.probe_id === selectedPid ? "active" : ""}" data-pid="${esc(p.probe_id)}" type="button">
        <div class="pid">${esc(p.probe_id)}</div>
        <div class="pmeta">${chips.join("")}</div>
      </button>`;
    }).join("");
    list.querySelectorAll(".probe-item").forEach((btn) => {
      btn.addEventListener("click", () => selectProbe(btn.dataset.pid));
    });
    if (!selectedPid && data.probes.length) selectProbe(data.probes[0].probe_id);
    else if (selectedPid && !data.probes.some((p) => p.probe_id === selectedPid)) selectedPid = null;
  } catch (e) {
    $("#probe-list").innerHTML = `<div class="loading">列表加载失败：${esc(e.message)}</div>`;
  }
}

/* ---------------- 详情 ---------------- */
async function selectProbe(pid) {
  selectedPid = pid;
  await renderDetail();
  loadProbes();
}

async function renderDetail() {
  if (!selectedPid) return;
  let state;
  try {
    state = await api(`/api/probes/${encodeURIComponent(selectedPid)}/state`);
  } catch (e) { toast(`加载证据失败：${e.message}`, "err"); return; }

  $("#empty-state").hidden = true;
  $("#detail").hidden = false;
  $("#d-pid").textContent = state.probe_id;
  $("#d-meta").innerHTML = `当前服务版本 <code>${esc(state.version)}</code> · 尝试 ${state.attempts.length} 次 · ` +
    `更新于 ${fmtTime(state.attempts.at(-1)?.started_at)}`;

  // 分类：展示最近一次关键尝试的判定（并把每条尝试的判定放进时间线 title）
  const classBox = $("#d-classification");
  const keyAtt = [...state.attempts].reverse().find((a) =>
    ["transport_drop", "background_failed"].includes(a.client_seen) ||
    (a.http_status && a.http_status >= 500) || a.trigger === "rerun") || state.attempts.at(-1);
  if (keyAtt) {
    const c = classifyAttempt(keyAtt, state);
    const clsMap = { error: "c-error", unconfirmed: "c-unconfirmed", stale: "c-stale", ok: "c-ok", info: "" };
    classBox.innerHTML = `<div class="class-block ${clsMap[c.cls] || ""}">
      <div class="class-name">${esc(c.name)}</div>
      <div class="class-reasons">${c.reasons.map((r) => `• ${esc(r)}`).join("<br>")}</div>
    </div>
      <div class="hint">判定针对最近关键尝试 <code>${esc(keyAtt.attempt_id)}</code>；完整逐次判定见巡检报告 correlation.csv。</div>`;
  }

  // 缓存卡片
  const cache = state.cache;
  $("#d-cache").innerHTML = cache ? `
    <dl class="kv">
      <dt>键</dt><dd>${esc(cache.cache_key)}</dd>
      <dt>状态</dt><dd>${cache.hit_count} 次命中 · 最近 ${fmtTime(cache.last_hit_at)}</dd>
      <dt>产出尝试</dt><dd>${esc(cache.produced_by_attempt)}</dd>
      <dt>产出版本</dt><dd><span class="chip ${cache.produced_by_version !== state.version ? "stale" : "ok"}">${esc(cache.produced_by_version)}</span></dd>
      <dt>写入时间</dt><dd>${fmtTime(cache.produced_at)}</dd>
      <dt>响应哈希</dt><dd>${esc(shaShort(cache.body))}</dd>
    </dl>` : `<p class="hint">无缓存条目（该标识的请求均未走到"确认投递后写缓存"）。</p>`;

  // 尝试时间线
  const tb = $("#t-attempts tbody");
  tb.innerHTML = state.attempts.map((a) => {
    const c = classifyAttempt(a, state);
    const statusBadge = a.client_seen === "transport_drop"
      ? `<span class="chip warn">连接断开·无响应</span>`
      : a.http_status ? `<span class="chip ${a.http_status < 400 ? "ok" : "err"}">HTTP ${a.http_status}</span>`
        : `<span class="chip warn">${esc(a.client_seen)}</span>`;
    const scopePills = (a.scope || []).map((s) => {
      const cls = s.status === "reused" ? "reused" : s.status === "failed" ? "exec-fail"
        : s.status === "running" ? "running" : "exec-ok";
      const title = s.detail ? ` title="${esc(s.detail)}"` : "";
      return `<span class="stage-pill ${cls}"${title}>${esc(s.stage)}${s.status === "reused" ? "↩" : s.status === "failed" ? "✗" : "✓"}</span>`;
    }).join("") || `<span class="hint">（缓存短路，无阶段执行）</span>`;
    const cacheBadge = a.cache_event === "HIT" ? `<span class="chip stale">HIT</span>`
      : a.cache_event === "BYPASS" ? `<span class="chip warn">BYPASS</span>`
      : a.cache_event === "RERUN" ? `<span class="chip info">RERUN</span>`
      : `<span class="chip">MISS/—</span>`;
    const ver = a.service_version || "—";
    return `<tr title="${esc(c.name)}｜${esc(c.reasons.join("；"))}">
      <td>${a.seq}</td>
      <td><div class="mono-cell">${esc(a.attempt_id)}</div>
          <div class="hint">${esc(a.trigger)}${a.parent_attempt_id ? " ← " + esc(a.parent_attempt_id) : ""}${a.rerun_from_stage ? " · 起点:" + esc(a.rerun_from_stage) : ""}</div></td>
      <td>${statusBadge}</td>
      <td>${scopePills}</td>
      <td class="mono-cell">${(a.reused_stages || []).map(esc).join(", ") || "—"}</td>
      <td>${cacheBadge}</td>
      <td class="mono-cell">${ver !== state.version ? `<span class="chip stale">${esc(ver)}</span>` : `<span class="chip ok">${esc(ver)}</span>`}</td>
    </tr>`;
  }).join("");

  // 检查点表
  $("#t-checkpoints tbody").innerHTML = state.checkpoints.length ? state.checkpoints.map((c) => `
    <tr>
      <td class="mono-cell">${esc(c.stage)}</td>
      <td>${esc({ validate: "校验", collect: "采集", analyze: "分析(变更点)", deliver: "投递/确认" }[c.stage] || c.stage)}</td>
      <td><span class="chip ${c.status === "succeeded" ? "ok" : c.status === "failed" ? "err" : "warn"}">${esc(c.status)}</span></td>
      <td class="mono-cell">${esc(c.produced_by_attempt)}</td>
      <td class="mono-cell">${esc((c.output_hash || "—").slice(0, 16))}</td>
      <td class="mono-cell">${fmtTime(c.updated_at)}</td>
    </tr>`).join("") : `<tr><td colspan="6" class="hint">暂无检查点</td></tr>`;

  // 归档列表
  const al = $("#archive-list");
  al.innerHTML = state.archives.length ? state.archives.map((a) => `
    <div class="archive-item">
      <div class="ainfo">
        <span class="chip ${a.kind === "success" ? "ok" : "err"}">${a.kind}</span>
        <span class="chip ${a.delivered ? "ok" : "warn"}">${a.delivered ? "已送达" + (a.redelivered_by ? "·重投" : "") : "未送达"}</span>
        <code>${esc(a.archive_id)}</code>
        <span class="hint">尝试 ${esc(a.attempt_id)} · ${fmtTime(a.produced_at)} · hash ${esc(a.body_hash.slice(0, 12))}</span>
      </div>
      <button class="btn btn-ghost btn-sm" data-archive="${esc(a.archive_id)}" type="button">查看原始响应</button>
    </div>`).join("") : `<p class="hint">暂无响应归档。</p>`;
  al.querySelectorAll("[data-archive]").forEach((b) =>
    b.addEventListener("click", () => showArchive(b.dataset.archive)));
  $("#archive-view").hidden = true;

  // 事件流
  const ev = $("#d-events");
  ev.innerHTML = (state.events || []).slice().reverse().map((e) => {
    const bad = /fail|crash|drop/i.test(e.kind);
    const warn = /reuse|planned|arm/i.test(e.kind);
    const ok = /ok|set|confirmed|succeeded/i.test(e.kind);
    return `<div class="event-row ${bad ? "ev-bad" : warn ? "ev-warn" : ok ? "ev-ok" : ""}">
      <span class="ev-time">${fmtTime(e.ts)}</span><span class="ev-kind">${esc(e.kind)}</span>${esc(e.message)}</div>`;
  }).join("") || `<span class="hint">无事件</span>`;
}

function shaShort(body) {
  // 界面只做展示用短哈希（与服务端 sha256 不同算法也无妨，这里用长度指纹）
  let h = 0;
  for (let i = 0; i < body.length; i++) h = ((h << 5) - h + body.charCodeAt(i)) | 0;
  return `len=${body.length} fp=${(h >>> 0).toString(16).padStart(8, "0")}`;
}

async function showArchive(aid) {
  try {
    const a = await api(`/api/archives/${encodeURIComponent(aid)}`);
    $("#av-title").textContent = `原始响应 ${a.archive_id}（${a.kind} · HTTP ${a.status_code} · ${a.produced_at_iso}）`;
    $("#av-raw").textContent = a.raw_response;
    $("#archive-view").hidden = false;
    $("#archive-view").scrollIntoView({ behavior: "smooth", block: "nearest" });
    $("#btn-copy-raw").onclick = async () => {
      try {
        await navigator.clipboard.writeText(a.raw_response);
        toast("原始报文已复制到剪贴板", "ok");
      } catch (_) {
        const ta = document.createElement("textarea");
        ta.value = a.raw_response; document.body.appendChild(ta); ta.select();
        document.execCommand("copy"); ta.remove();
        toast("原始报文已复制（兼容模式）", "ok");
      }
    };
  } catch (e) { toast(`追回原始响应失败：${e.message}`, "err"); }
}

async function recoverLatest() {
  if (!selectedPid) return;
  try {
    const a = await api(`/api/probes/${encodeURIComponent(selectedPid)}/original-response`);
    await showArchive(a.archive_id);
    toast(`已从响应归档追回 ${selectedPid} 的原始响应（hash ${a.body_hash.slice(0, 12)}…）`, "ok");
  } catch (e) { toast(`追回失败：${e.message}`, "err"); }
}

async function pointwiseRerun() {
  if (!selectedPid) return;
  const btn = $("#btn-pointwise");
  btn.disabled = true;
  try {
    const r = await api(`/api/probes/${encodeURIComponent(selectedPid)}/rerun`,
      { method: "POST", body: { mode: "pointwise" } });
    toast(`点式重跑已受理：起点 ${r.from_stage || "自动"} · 执行 [${(r.plan_stages || []).join(",")}] · 复用 [${(r.reused_stages || []).join(",")}]`, "ok");
    await renderDetail(); loadProbes();
  } catch (e) { toast(`点式重跑失败：${e.message}`, "err"); }
  finally { btn.disabled = false; }
}

async function bypassRerun() {
  if (!selectedPid) return;
  const btn = $("#btn-bypass");
  btn.disabled = true;
  try {
    const r = await api(`/api/probes/${encodeURIComponent(selectedPid)}/rerun`,
      { method: "POST", body: { mode: "full", bypass_cache: true } });
    toast(`绕缓存全量重跑完成：执行 [${(r.plan_stages || ["validate", "collect", "analyze", "deliver"]).join(",")}]`, "ok");
    await renderDetail(); loadProbes();
  } catch (e) { toast(`重跑失败：${e.message}`, "err"); }
  finally { btn.disabled = false; }
}

/* ---------------- 事件绑定 ---------------- */
$("#btn-refresh").addEventListener("click", async () => { await loadProbes(); if (selectedPid) await renderDetail(); });
$("#btn-recover").addEventListener("click", recoverLatest);
$("#btn-pointwise").addEventListener("click", pointwiseRerun);
$("#btn-bypass").addEventListener("click", bypassRerun);
$("#btn-close-archive").addEventListener("click", () => { $("#archive-view").hidden = true; });

$("#dispatch-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const pid = $("#new-probe-id").value.trim();
  if (!pid) { toast("请填写 probe_id", "err"); return; }
  const seed = $("#new-seed").value.trim() || pid;
  const execution = $("#new-exec").value;
  try {
    const r = await api("/api/probes", { method: "POST",
      body: { probe_id: pid, payload: { seed }, execution } });
    if (r.accepted) toast(`探测已受理：job ${r.job_id}，可在列表查看后台状态`, "ok");
    else toast(`探测完成：HTTP 200（${r?.body_json?.service_version || "see detail"}）`, "ok");
    $("#new-probe-id").value = ""; $("#new-seed").value = "";
    selectedPid = pid;
    await loadProbes(); await renderDetail();
  } catch (err) { toast(`探测失败：${err.message}（若为注入故障的 500 属预期）`, "err"); }
});

$("#btn-arm-fault").addEventListener("click", async () => {
  const pid = $("#fault-probe").value;
  const [kind, at] = $("#fault-kind").value.split("@");
  if (!pid) { toast("请先选择或发送一个 probe_id", "err"); return; }
  try {
    await api("/control/faults", { method: "POST", body: {
      probe_id: pid, rules: [{ at, kind, once: true }] } });
    toast(`已向 ${pid} 注入 ${kind}@${at}（一次性）。现在对该标识发送探测即可复现。`, "ok");
    await loadProbes();
  } catch (e) { toast(`故障注入失败：${e.message}`, "err"); }
});
$("#btn-clear-faults").addEventListener("click", async () => {
  await api("/control/faults", { method: "POST", body: { clear_all: true } });
  toast("已清除全部故障规则", "ok");
});

async function healthLoop() {
  try {
    const h = await api("/healthz");
    $("#conn-dot").classList.add("ok");
    $("#svc-version").textContent = `version ${h.version}`;
  } catch (_) {
    $("#conn-dot").classList.remove("ok");
    $("#svc-version").textContent = "服务不可达";
  }
  $("#clock").textContent = fmtClock();
}

healthLoop();
loadProbes();
refreshTimer = setInterval(() => { healthLoop(); loadProbes(); if (selectedPid) renderDetail(); }, 4000);
