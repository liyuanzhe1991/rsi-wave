(() => {
  "use strict";

  const TIERS = [
    { key: "heavy", title: "HEAVY 档 · 决策与审查泳道", desc: "架构判断 / 瓶颈分析 / Sizing 规划 / 独立审计" },
    { key: "medium", title: "MEDIUM 档 · 构建与实测泳道", desc: "波次 Worker / 集群测量 / 正式 E2E 执行" },
    { key: "light", title: "LIGHT 档 · 摘要与文书泳道", desc: "日志提炼 / 失败收据整理 / 状态摘要" },
  ];
  const TOK_CEIL = 500000;
  const ENT = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
  const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ENT[c]);
  const byId = id => document.getElementById(id);
  const isNum = v => typeof v === "number" && Number.isFinite(v);

  const ui = { state: null, paused: false, lastFetchOk: true };

  function parseTs(ts) {
    if (!ts || typeof ts !== "string") return null;
    const ms = Date.parse(ts);
    return Number.isFinite(ms) ? ms : null;
  }

  function fmtDur(sec) {
    if (!isNum(sec) || sec < 0) return "—";
    const s = Math.floor(sec);
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const r = s % 60;
    if (h > 0) return `${h}h ${String(m).padStart(2, "0")}m ${String(r).padStart(2, "0")}s`;
    if (m > 0) return `${m}m ${String(r).padStart(2, "0")}s`;
    return `${r}s`;
  }

  function fmtTok(n) {
    if (!isNum(n)) return "0";
    return n >= 1000 ? `${(n / 1000).toFixed(1)}k` : String(Math.round(n));
  }

  function isRunning(st) {
    const u = String(st || "").toUpperCase();
    return u === "RUNNING" || u === "ACTIVE" || u === "IN_PROGRESS";
  }

  function liveSec(s) {
    if (isRunning(s.status)) {
      const t0 = parseTs(s.started_at);
      if (t0 !== null) return Math.max(0, (Date.now() - t0) / 1000);
    }
    return isNum(s.duration_s) ? s.duration_s : 0;
  }

  function statusCls(st) {
    const u = String(st || "").toUpperCase();
    if (isRunning(u)) return "accent";
    if (["PASS", "DONE", "COMPLETED"].includes(u)) return "ok";
    if (["FAIL", "FAILED", "ERROR", "ABORTED", "TIMED_OUT", "EMPTY_EXIT_EXHAUSTED"].includes(u)) return "err";
    return "";
  }

  function render(d) {
    ui.state = d;
    document.title = `RSI Session Timeline (8795) · ${d.case_id}`;
    byId("tl-case").textContent = d.case_id || "—";
    byId("tl-stage").textContent = `${d.stage || "—"} · R${d.round_id ?? 0} A${d.attempt_id ?? 1}`;
    byId("tl-as-of").textContent = `数据时间 ${d.updated_at || "—"}`;

    const projPort = d.ports?.project || 8796;
    const host = window.location.hostname || "127.0.0.1";
    const pLink = byId("open-project");
    pLink.href = `${window.location.protocol}//${host}:${projPort}/`;
    pLink.textContent = `打开 ${projPort} 项目总览 ↗`;

    const src = byId("tl-source");
    if (ui.paused) {
      src.textContent = "已暂停刷新";
      src.className = "tag warn";
    } else if (!ui.lastFetchOk) {
      src.textContent = "连接重试中";
      src.className = "tag err";
    } else {
      src.textContent = "实时 · 2秒";
      src.className = "tag ok";
    }

    const lanes = d.lanes || {};
    const all = [...(lanes.heavy || []), ...(lanes.medium || []), ...(lanes.light || [])];
    const runCnt = all.filter(s => isRunning(s.status)).length;
    const warnCnt = all.filter(s => s.context_zone === "yellow" || s.context_zone === "red").length;

    byId("tl-kpis").innerHTML = [
      ["总会话数", all.length, ""],
      ["正在执行 (RUNNING)", runCnt, runCnt > 0 ? "var(--accent)" : ""],
      ["Heavy / Medium / Light", `${(lanes.heavy || []).length} / ${(lanes.medium || []).length} / ${(lanes.light || []).length}`, ""],
      ["高水位告警 (Yellow/Red)", warnCnt, warnCnt > 0 ? "var(--warn)" : "var(--ok)"],
    ].map(([k, v, c]) => `<div class="tl-kpi"><span class="k">${esc(k)}</span><span class="v"${c ? ` style="color:${c}"` : ""}>${esc(v)}</span></div>`).join("");

    byId("lanes").innerHTML = TIERS.map(t => {
      const list = Array.isArray(lanes[t.key]) ? lanes[t.key] : [];
      const activeInLane = list.filter(s => isRunning(s.status)).length;
      const cards = list.length
        ? list.map(s => {
            const run = isRunning(s.status);
            const toks = isNum(s.context_tokens) ? s.context_tokens : 0;
            const zone = s.context_zone || (toks >= 450000 ? "red" : toks >= 300000 ? "yellow" : "green");
            const pct = Math.min(100, Math.round((toks / TOK_CEIL) * 100));
            const zCls = zone === "red" ? "err" : zone === "yellow" ? "warn" : "ok";
            return `<div class="sess-card zone-${esc(zone)}${run ? " running" : ""}">
              <div class="task-top">
                <div class="brand">
                  ${run ? '<span class="pulse-dot" title="RUNNING"></span>' : ""}
                  <b>${esc(s.role || "worker")}</b>
                  <span class="mono muted">${esc(s.task_id || s.session_id || "—")}</span>
                </div>
                <span class="tag ${statusCls(s.status)}">${esc(s.status || "—")}</span>
              </div>
              <div class="meta mono">
                <span>${esc(s.stage || d.stage || "—")}</span>
                <span>R${esc(s.round_id ?? d.round_id)} A${esc(s.attempt_id ?? d.attempt_id)}</span>
                <span>耗时 <b data-tl-sec="${run ? esc(s.started_at || "") : ""}">${esc(fmtDur(liveSec(s)))}</b></span>
                <span>tools=<b>${esc(s.tool_calls_count ?? 0)}</b></span>
                ${s.resumed ? '<span class="tag">resumed</span>' : ""}
              </div>
              <div class="tok-wrap">
                <div class="detail-top">
                  <span class="sub">Context Tokens</span>
                  <span class="mono">${esc(fmtTok(toks))} / 500k <span class="tag ${zCls}" style="padding:0 5px;font-size:11px">${esc(zone)}</span></span>
                </div>
                <div class="tok-bar"><div class="tok-fill ${esc(zone)}" style="width:${pct}%"></div></div>
              </div>
              <div class="sub mono">start: ${esc(s.started_at || "—")}${s.ended_at ? " · end: " + esc(s.ended_at) : ""}</div>
            </div>`;
          }).join("")
        : '<div class="sub">当前档位泳道暂无会话记录。</div>';

      return `<section class="lane-card ${t.key}">
        <div class="card-hd" style="margin-bottom:0">
          <div class="brand">
            <h2>${esc(t.title)}</h2>
            <span class="tag">${list.length} 会话</span>
            ${activeInLane > 0 ? `<span class="tag accent">${activeInLane} 运行中</span>` : ""}
          </div>
          <span class="sub">${esc(t.desc)}</span>
        </div>
        <div class="lane-items">${cards}</div>
      </section>`;
    }).join("");

    tickTimers();
  }

  function tickTimers() {
    const d = ui.state;
    if (!d) return;
    const elEl = byId("tl-elapsed");
    const c0 = parseTs(d.created_at);
    if (c0 !== null) {
      elEl.hidden = false;
      elEl.textContent = `已运行 ${fmtDur(Math.max(0, (Date.now() - c0) / 1000))}`;
    } else {
      elEl.hidden = true;
    }
    document.querySelectorAll("[data-tl-sec]").forEach(el => {
      const ts = el.getAttribute("data-tl-sec");
      if (!ts) return;
      const t0 = parseTs(ts);
      if (t0 !== null) el.textContent = fmtDur(Math.max(0, (Date.now() - t0) / 1000));
    });
  }

  async function poll() {
    if (ui.paused) return;
    try {
      const res = await fetch("/api/state", { cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      ui.lastFetchOk = true;
      render(data);
    } catch (_err) {
      ui.lastFetchOk = false;
      const src = byId("tl-source");
      if (src && !ui.paused) {
        src.textContent = "连接重试中";
        src.className = "tag err";
      }
    }
  }

  byId("tl-pause").addEventListener("click", () => {
    ui.paused = !ui.paused;
    const btn = byId("tl-pause");
    btn.setAttribute("aria-pressed", String(ui.paused));
    btn.textContent = ui.paused ? "恢复刷新" : "暂停刷新";
    if (!ui.paused) poll();
    else if (ui.state) render(ui.state);
  });

  poll();
  setInterval(poll, 2000);
  setInterval(tickTimers, 1000);
})();
