(() => {
  "use strict";

  const STAGES = [
    { key: "S0_CONTRACT", label: "S0 合同" },
    { key: "S1_PREPARE", label: "S1 准备" },
    { key: "S2_OPTIMIZE", label: "S2 波次优化" },
    { key: "S3_INTEGRATE", label: "S3 集成选点" },
    { key: "S4_FORMAL", label: "S4 正式压测" },
  ];
  const OP_SYMBOL = {
    lte: "<=", "<=": "<=", lt: "<", "<": "<",
    gte: ">=", ">=": ">=", gt: ">", ">": ">", eq: "=", "==": "=",
  };
  const TOK_CEIL = 500000;
  const ENT = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
  const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ENT[c]);
  const byId = id => document.getElementById(id);
  const isObj = v => v !== null && typeof v === "object" && !Array.isArray(v);
  const isNum = v => typeof v === "number" && Number.isFinite(v);

  const ui = {
    state: null,
    paused: false,
    agentFilter: "all",
    expandedSessions: new Set(),
    selectedPointId: null,
    selectedNodeId: null,
    s1Open: false,
    ledgerOpen: true,
    calOpen: false,
    lastFetchOk: true,
  };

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

  function fmtNum(v, dec = 2) {
    if (!isNum(v)) return "—";
    if (Math.abs(v - Math.round(v)) < 1e-6) return String(Math.round(v));
    return String(Number(v.toFixed(dec)));
  }

  function fmtBytes(n) {
    if (!isNum(n) || n <= 0) return "0 B";
    if (n < 1024) return `${Math.round(n)} B`;
    if (n < 1048576) return `${(n / 1024).toFixed(1)} KB`;
    return `${(n / 1048576).toFixed(2)} MB`;
  }

  function fmtTok(n) {
    if (!isNum(n)) return "0";
    if (n >= 1000) return `${(n / 1000).toFixed(1)}k`;
    return String(Math.round(n));
  }

  function isRunningStatus(st) {
    const u = String(st || "").toUpperCase();
    return u === "RUNNING" || u === "ACTIVE" || u === "IN_PROGRESS";
  }

  function liveSessionSec(s) {
    if (isRunningStatus(s.status)) {
      const t0 = parseTs(s.started_at);
      if (t0 !== null) return Math.max(0, (Date.now() - t0) / 1000);
    }
    return isNum(s.duration_s) ? s.duration_s : 0;
  }

  function stageIdx(stage) {
    const key = String(stage || "");
    const exact = STAGES.findIndex(s => s.key === key);
    if (exact >= 0) return exact;
    const pfx = key.slice(0, 2);
    return Math.max(0, STAGES.findIndex(s => s.key.startsWith(pfx)));
  }

  function formatSlaTiers(bm) {
    const raw = bm?.sla_tiers;
    if (!raw) return "未配置";
    const items = [];
    const fmtConstraint = (metric, op, val, unit) => {
      const sym = OP_SYMBOL[String(op || "<=").toLowerCase()] || op || "<=";
      return `${metric} ${sym} ${val}${unit ? " " + unit : ""}`;
    };
    if (Array.isArray(raw)) {
      for (const tier of raw) {
        if (!isObj(tier)) continue;
        const tname = tier.name || tier.tier_id || tier.id || "";
        const parts = [];
        if (tier.metric != null && (tier.threshold != null || tier.limit != null || tier.value != null)) {
          parts.push(fmtConstraint(tier.metric, tier.op || tier.operator || "<=", tier.threshold ?? tier.limit ?? tier.value, tier.unit || ""));
        }
        const cs = tier.constraints || tier.thresholds || tier.metrics;
        if (Array.isArray(cs)) {
          for (const c of cs) {
            if (isObj(c) && c.metric != null) {
              parts.push(fmtConstraint(c.metric, c.op || c.operator || "<=", c.threshold ?? c.limit ?? c.value ?? "—", c.unit || ""));
            }
          }
        } else if (isObj(cs)) {
          for (const [k, v] of Object.entries(cs)) {
            if (isObj(v)) {
              parts.push(fmtConstraint(k, v.op || v.operator || "<=", v.threshold ?? v.limit ?? v.value ?? "—", v.unit || ""));
            } else {
              const u = /_ms$/i.test(k) ? "ms" : /_s$/i.test(k) ? "s" : "";
              parts.push(fmtConstraint(k, "<=", v, u));
            }
          }
        }
        for (const [k, v] of Object.entries(tier)) {
          if (["name", "tier_id", "id", "metric", "op", "operator", "threshold", "limit", "value", "unit", "constraints", "thresholds", "metrics", "description", "priority"].includes(k)) continue;
          if (isNum(v) || typeof v === "string") {
            const u = /_ms$/i.test(k) ? "ms" : /_s$/i.test(k) ? "s" : "";
            parts.push(fmtConstraint(k, "<=", v, u));
          }
        }
        if (parts.length) items.push((tname ? `[${tname}] ` : "") + parts.join(", "));
      }
    } else if (isObj(raw)) {
      for (const [k, v] of Object.entries(raw)) {
        if (isObj(v)) {
          const sub = Object.entries(v).map(([sk, sv]) => {
            const u = /_ms$/i.test(sk) ? "ms" : /_s$/i.test(sk) ? "s" : "";
            return fmtConstraint(sk, "<=", isObj(sv) ? (sv.threshold ?? sv.value ?? JSON.stringify(sv)) : sv, u);
          });
          items.push(`[${k}] ${sub.join(", ")}`);
        } else {
          const u = /_ms$/i.test(k) ? "ms" : /_s$/i.test(k) ? "s" : "";
          items.push(fmtConstraint(k, "<=", v, u));
        }
      }
    }
    return items.length ? items.join(" · ") : "已配置（见完整契约）";
  }

  function buildProgress(d) {
    const ov = d.overview || {};
    const arts = ov.artifacts || {};
    const pts = Array.isArray(d.history_points) ? d.history_points : [];
    const ledgerCount = pts.length;
    const y0Status = String(ov.y0_status || "").toUpperCase();
    const y0Settled =
      ["READY", "NOT_RUNNABLE", "DONE", "PASS"].includes(y0Status) ||
      pts.some(p => {
        const et = String(p?.entry_type || "").toUpperCase();
        return et === "Y0_BASELINE" || et === "Y0_NOT_RUNNABLE";
      });
    const done = [];
    if (arts.contract) done.push("合同已冻结");
    if (arts.recon) done.push("集群勘察");
    if (arts.replay) done.push("轨迹回放");
    if (arts.s1_architecture) done.push("S1 架构推导");
    if (arts.subset_lock) done.push("精度子集锁");
    if (arts.frozen_base) done.push("冻结精度基线");
    if (y0Settled) done.push("Y0 基线验证");
    else if (arts.y0_bundle) done.push("y0_bundle 已封装（待 Y0 正式核验）");
    if (ledgerCount > 0) done.push(`正式压测入账 ${ledgerCount} 条`);

    const running = (d.agent_sessions || []).filter(s => isRunningStatus(s.status));
    const doingParts = running.map(s => {
      const label = s.task_id ? `${s.role}(${s.task_id})` : s.role;
      return `${label} · ${fmtDur(liveSessionSec(s))}`;
    });
    if (isObj(ov.formal_run_in_flight)) {
      const f = ov.formal_run_in_flight;
      doingParts.push(`正式压测在途${f.run_id ? " " + f.run_id : ""}`);
    }
    const stg = d.stage || "S0_CONTRACT";
    const doing = doingParts.length
      ? doingParts.join("；")
      : `当前处于 ${STAGES[stageIdx(stg)].label}（暂无活跃 RUNNING 会话）`;

    let left = "";
    let next = "";
    if (stg === "S0_CONTRACT") {
      left = arts.contract ? "准备进入 S1 环境准备与基线建立" : "补齐并冻结 case_spec.json 合同";
      next = "推进至 S1 准备（集群勘察 / 轨迹回放 / S1 架构 / Y0）";
    } else if (stg === "S1_PREPARE") {
      const miss = [];
      if (!arts.recon) miss.push("集群勘察");
      if (!arts.replay) miss.push("轨迹回放");
      if (!arts.s1_architecture) miss.push("S1 架构推导");
      if (!arts.frozen_base && y0Status !== "NOT_RUNNABLE") miss.push("冻结精度基线");
      if (!y0Settled) {
        miss.push(arts.y0_bundle ? "Y0 正式核验（y0_bundle 已封装）" : "Y0 正式基线");
      }
      left = miss.length ? `S1 待补齐：${miss.join("、")}` : "S1 准备产物已齐全，待推进至 S2";
      next = miss.length ? `完成 ${miss[0]}` : "启动 R1 S2 波次优化";
    } else if (stg === "S2_OPTIMIZE") {
      const tasks = d.tasks || [];
      const pending = tasks.filter(t => !["PASS", "DONE", "COMPLETED", "FALSIFIED"].includes(String(t.status || "").toUpperCase())).length;
      left = tasks.length
        ? `本波任务 ${tasks.length} 项（待收口 ${pending} 项），完成后进入 S3 集成选点`
        : "待下发本轮波次任务并完成单点验证";
      next = d.s2_mode === "DEBUG_FIX" ? "按失败收据修复阻断并复测" : "收口波次任务并合流进入 S3 集成选点";
    } else if (stg === "S3_INTEGRATE") {
      const sr = d.s3_sizing_reconciliation || {};
      left = sr.abba_verified
        ? `ABBA 已通过（选定 C=${sr.selected_concurrency}），待签发 S4 正式压测`
        : `Sizing C*=${sr.recommended_concurrency || "—"} 核验与 ABBA / Narrow Sweep 选点`;
      next = sr.abba_verified ? "进入 S4 正式压测入账" : "完成 ABBA 对账并锁定工作点";
    } else {
      left = isObj(ov.formal_run_in_flight)
        ? "等待正式计分窗采样完成、独立盲审与账本入账"
        : "等待 S4 正式入账与 Champion 指针结算";
      next = "结算本轮后直连下一轮 S2 波次优化";
    }
    return {
      done: done.length ? done.join(" · ") : "已初始化案例目录",
      doing,
      left,
      next,
    };
  }

  function renderTopAndHero(d) {
    const ov = d.overview || {};
    const ti = d.task_info || {};
    const tgt = ti.target || {};
    const bm = ti.benchmark || {};
    const fws = isObj(bm.formal_window_spec) ? bm.formal_window_spec : {};
    const rc = ti.recon || {};
    const rp = ti.workload_replay || null;
    const acc = ti.accuracy_policy || {};
    const acp = ti.acceptance_policy || {};
    const sIdx = stageIdx(d.stage);
    const sLabel = STAGES[sIdx].label;

    document.title = `RSI Project Board (8796) · ${d.case_id}`;
    byId("case").textContent = d.case_id || "—";
    byId("as-of").textContent = `数据时间 ${d.updated_at || "—"}`;

    const modeEl = byId("mode-badge");
    if (d.s2_mode) {
      modeEl.hidden = false;
      modeEl.textContent = d.s2_mode;
      modeEl.className = `tag ${d.s2_mode === "DEBUG_FIX" ? "err" : "accent"}`;
    } else {
      modeEl.hidden = true;
    }
    const intentEl = byId("intent-badge");
    if (d.round_intent) {
      intentEl.hidden = false;
      intentEl.textContent = d.round_intent;
    } else {
      intentEl.hidden = true;
    }

    const tlPort = d.ports?.timeline || 8795;
    const host = window.location.hostname || "127.0.0.1";
    const tlLink = byId("open-timeline");
    tlLink.href = `${window.location.protocol}//${host}:${tlPort}/`;
    tlLink.textContent = `打开 ${tlPort} 时间轴 ↗`;

    const src = byId("source");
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

    const modelId = tgt.model_identifier || tgt.model_name || "";
    byId("project").textContent = modelId ? `${d.case_id} · ${modelId}` : `项目总览 · ${d.case_id}`;
    byId("current").textContent = `当前第 R${d.round_id ?? 0} 轮 · Attempt ${d.attempt_id ?? 1} · ${sLabel}`;
    const cPill = byId("commit-pill");
    if (d.commit_c) {
      cPill.hidden = false;
      cPill.textContent = `commit ${String(d.commit_c).slice(0, 12)}`;
    } else {
      cPill.hidden = true;
    }

    // Alerts
    const alerts = [];
    const fr = d.active_failure_receipt || {};
    if (fr.present) {
      alerts.push(
        `<div class="banner err">
          <div><b>失败收据阻断 (${esc(fr.source_stage || "UNKNOWN")} / ${esc(fr.gate_code || "GATE")})</b>：${esc(fr.summary || "请查看失败收据详情")}</div>
          ${fr.receipt_path ? `<span class="tag err mono">${esc(fr.receipt_path)}</span>` : ""}
        </div>`
      );
    }
    if (ov.stopped_by_user) {
      alerts.push(
        `<div class="banner warn"><div><b>项目已人工停止</b>：${esc(ov.stop_reason || "等待恢复")}</div></div>`
      );
    }
    byId("alerts").innerHTML = alerts.join("");

    // Spec 6
    const wlParts = [];
    if (bm.tool) wlParts.push(bm.tool);
    if (bm.scenario || bm.dataset || bm.dataset_name) wlParts.push(bm.scenario || bm.dataset || bm.dataset_name);
    const durS = fws.duration_s || fws.min_duration_s || fws.duration_or_request_count;
    if (Array.isArray(fws.concurrency_levels) && fws.concurrency_levels.length) {
      wlParts.push(`C=[${fws.concurrency_levels.join(",")}]`);
    }
    if (bm.zero_cache_required === true || fws.zero_cache_required === true) wlParts.push("启动前清零");
    if (fws.native_warmup_phase) wlParts.push(`原生预热 ${fws.native_warmup_phase}`);
    if (durS) wlParts.push(`计分 ${durS}s`);

    const baseParts = [];
    if (modelId) baseParts.push(modelId);
    if (tgt.base_commit) baseParts.push(`base ${String(tgt.base_commit).slice(0, 10)}`);
    if (tgt.engine_repo_url) baseParts.push(tgt.engine_repo_url.replace(/^https?:\/\//, "").slice(0, 36));

    const hwParts = [];
    const pool = tgt.hardware_pool || ti.cluster?.hardware_pool || ti.hardware?.pool || rc.hardware_pool || rc.accelerator_name || "";
    if (pool) hwParts.push(pool);
    const bw = rc.memory_bandwidth_gb_s || tgt.memory_bandwidth_gb_s || ti.hardware?.memory_bandwidth_gb_s;
    if (isNum(bw) && bw > 0) hwParts.push(`带宽 ${fmtNum(bw, 1)} GB/s`);
    if (rc.interconnect) hwParts.push(String(rc.interconnect));
    if (Array.isArray(rc.topology_tags) && rc.topology_tags.length) hwParts.push(rc.topology_tags.join("/"));

    const nCnt = ti.node_count || (d.allowed_nodes || []).length;
    const dpn = ti.devices_per_node || ov.devices_per_node || 0;
    const tDev = ti.total_devices || ov.total_devices || 0;
    const resTxt = nCnt > 0
      ? `${nCnt} 节点 / ${tDev > 0 ? `${tDev} 卡` : "卡数待勘察"}${dpn > 0 ? `（每节点 ${dpn} 卡）` : ""}`
      : "待勘察";

    const accParts = [];
    if (rp) {
      const rcN = rp.request_count ?? rp.total_requests ?? rp.num_requests;
      const inL = rp.mean_input_tokens ?? rp.avg_input_len ?? rp.input_tokens_p50;
      const outL = rp.mean_output_tokens ?? rp.avg_output_len ?? rp.output_tokens_p50;
      if (rcN != null) accParts.push(`回放 ${rcN} 请求`);
      if (isNum(rp.reference_cache?.hit_rate)) accParts.push(`参考轨迹命中 ${fmtNum(100 * rp.reference_cache.hit_rate)}%`);
      if (isNum(rp.cold_cache_estimate?.hit_rate)) accParts.push(`冷缓存估算 ${fmtNum(100 * rp.cold_cache_estimate.hit_rate)}%`);
      if (inL != null || outL != null) accParts.push(`in/out ${inL ?? "—"}/${outL ?? "—"}`);
      if (rp.trace_path || rp.dataset) accParts.push(String(rp.dataset || rp.trace_path).split("/").pop());
    }
    if (acc.min_score_ratio != null) accParts.push(`主集 >= ${(Number(acc.min_score_ratio) * 100).toFixed(1)}% base`);
    if (acc.smoke_sample_count != null) accParts.push(`冒烟 ${acc.smoke_sample_count} 题`);
    if (acc.dataset || acc.benchmark) accParts.push(String(acc.dataset || acc.benchmark));

    const spec6 = [
      ["负载场景", wlParts.join(" · ") || "未采集"],
      ["SLA 硬约束", formatSlaTiers(bm)],
      ["目标模型与基座", baseParts.join(" · ") || "未采集"],
      ["硬件池与带宽", hwParts.join(" · ") || "未采集"],
      ["物理机器资源", resTxt],
      ["轨迹与精度契约", accParts.join(" · ") || "未采集"],
    ];
    byId("facts").innerHTML = spec6
      .map(([k, v]) => `<div class="spec-item"><span class="sk">${esc(k)}</span><span>${esc(v)}</span></div>`)
      .join("");

    // Progress 3 rows
    const prog = buildProgress(d);
    byId("summary").innerHTML = [
      ["done", "已完成", prog.done],
      ["now", "正在做", prog.doing],
      ["left", "还剩", prog.left],
    ].map(([cls, k, v]) => `<div class="prog3-row"><span class="prog3-k ${cls}">${k}</span><span>${esc(v)}</span></div>`).join("");

    // 5-segment Stage bar
    const segs = STAGES.map((s, i) => {
      const cls = i === sIdx ? "now" : i < sIdx ? "done" : "";
      return `<span class="seg ${cls}"${i === sIdx ? ' aria-current="step"' : ""}>${esc(s.label)}</span>`;
    }).join("");
    byId("stage").innerHTML = `<div class="segs">${segs}</div><div class="flow-info"><span>下一步：<b>${esc(prog.next)}</b></span></div>`;

    // Dual Pointers (Best Champion vs Working Trunk)
    const champ = d.pointers?.best_champion || {};
    const trunk = d.pointers?.working_trunk || {};
    const delta = isNum(trunk.delta_vs_champion_pct) ? trunk.delta_vs_champion_pct : 0;
    const deltaCls = delta > 0 ? "ok" : delta < 0 ? "err" : "";
    const deltaTxt = `${delta > 0 ? "+" : ""}${fmtNum(delta, 2)}% vs Champion`;
    byId("pointers").innerHTML = `
      <div class="ptr-card champ">
        <div class="ptr-head">
          <span class="tag accent">★ Best Champion</span>
          <span class="mono muted">${esc(champ.commit ? champ.commit.slice(0, 12) : "—")} · R${esc(champ.round_id ?? 0)}</span>
        </div>
        <div class="ptr-val">${esc(fmtNum(champ.tok_s_per_unit, 2))}<small>tok/s/unit</small></div>
        <div class="meta">
          <span>并发 <b>C=${esc(champ.optimal_concurrency || "—")}</b></span>
          <span>标签 <b>${esc(champ.arch_label || "champion")}</b></span>
          <span>Roofline 余量 <b>${esc(fmtNum(champ.roofline_headroom_pct, 1))}%</b></span>
        </div>
      </div>
      <div class="ptr-card">
        <div class="ptr-head">
          <span class="tag">Working Trunk</span>
          <span class="tag ${deltaCls}">${esc(deltaTxt)}</span>
        </div>
        <div class="ptr-val">${esc(fmtNum(trunk.tok_s_per_unit, 2))}<small>tok/s/unit</small></div>
        <div class="meta">
          <span class="mono">${esc(trunk.commit ? trunk.commit.slice(0, 12) : "—")} · R${esc(trunk.round_id ?? 0)}</span>
          <span>并发 <b>C=${esc(trunk.optimal_concurrency || "—")}</b></span>
          <span>Roofline 余量 <b>${esc(fmtNum(trunk.roofline_headroom_pct, 1))}%</b></span>
        </div>
      </div>`;

    // Contract Details
    const rows = [
      ["案例与框架", `${ti.case_id || d.case_id} · ${ti.framework_version || "v3"}${ti.case_instance_id ? " · 实例 " + ti.case_instance_id : ""}`],
      ["目标仓库与基线", `${tgt.engine_repo_url || "未填"} · base=${tgt.base_commit || "未填"}`],
      ["负载与计分窗", wlParts.join(" · ") || "未采集"],
      ["SLA 硬约束", formatSlaTiers(bm)],
      ["精度策略", Object.keys(acc).length ? JSON.stringify(acc) : "未采集"],
      ["验收策略", Object.keys(acp).length ? JSON.stringify(acp) : "未采集"],
      ["硬件勘察", Object.keys(rc).length ? JSON.stringify(rc) : "未采集"],
      ["轨迹回放摘要", rp ? JSON.stringify(rp) : "未采集"],
    ];
    byId("contract").innerHTML = rows
      .map(([k, v]) => `<div><b>${esc(k)}：</b><span class="mono">${esc(v)}</span></div>`)
      .join("");
  }

  function renderS1AndS3(d) {
    // S1 Target Architecture Card
    const s1 = d.s1_architecture || {};
    const s1Card = byId("s1-arch-card");
    const prevS1 = s1Card.querySelector("details");
    if (prevS1) ui.s1Open = prevS1.open;

    const statusTag = s1.exists
      ? `<span class="tag ok">已交付</span>`
      : `<span class="tag warn">未生成</span>`;
    const meta = s1.exists
      ? `${fmtBytes(s1.size_bytes)} · ${s1.char_count || 0} 字符${s1.updated_at ? " · 更新 " + s1.updated_at : ""}`
      : "等待 S1 架构推导写入 s1_architecture.md";
    const headsHtml = Array.isArray(s1.headings) && s1.headings.length
      ? `<div class="arch-heads">${s1.headings.map(h => `<span class="tag">${esc(h)}</span>`).join("")}</div>`
      : "";
    const sumHtml = s1.summary
      ? `<div class="meta" style="margin-bottom:8px"><b>摘要：</b>${esc(s1.summary)}</div>`
      : "";
    const excHtml = s1.exists && s1.excerpt
      ? `<details${ui.s1Open ? " open" : ""}><summary>展开 s1_architecture.md 前导节选${s1.truncated ? "（已截断）" : ""}</summary><pre class="arch-box mono">${esc(s1.excerpt)}</pre></details>`
      : "";
    s1Card.innerHTML = `
      <div class="card-hd">
        <div class="brand"><h2>S1 目标架构摘要</h2>${statusTag}</div>
        <span class="sub">${esc(meta)}</span>
      </div>
      ${headsHtml}${sumHtml}${excHtml || `<div class="sub">尚未检测到 s1_architecture.md 文件。</div>`}`;

    // S3 Sizing Reconciliation Card
    const sr = d.s3_sizing_reconciliation || {};
    const abbaCls = sr.abba_verified ? "ok" : (sr.selected_concurrency > 0 ? "warn" : "");
    const abbaTxt = sr.abba_verified ? "ABBA 已验证" : "ABBA 待核验";
    const swpTxt = sr.sweep_triggered ? "Narrow Sweep 已触发" : "未触发 Sweep";
    const pts = Array.isArray(sr.probed_points) ? sr.probed_points : [];
    const ptsTable = pts.length
      ? `<div class="table-scroll" style="max-height:11rem"><table>
          <thead><tr><th>并发 C</th><th>tok/s/unit</th><th>SLA</th><th>探测角色</th></tr></thead>
          <tbody>${pts.map(p => `<tr>
            <td class="mono">${esc(p.concurrency)}</td>
            <td class="mono">${esc(fmtNum(p.tok_s_per_unit, 2))}</td>
            <td><span class="tag ${p.sla_met ? "ok" : "err"}">${p.sla_met ? "PASS" : "FAIL"}</span></td>
            <td class="mono">${esc(p.point_role || "abba")}</td>
          </tr>`).join("")}</tbody></table></div>`
      : `<div class="sub">暂无 S3 探测点记录（进入 S3 后展示 C* 与 ABBA / Narrow Sweep 实测点）。</div>`;

    byId("s3-recon-card").innerHTML = `
      <div class="card-hd">
        <div class="brand"><h2>S3 Sizing 对账</h2><span class="tag ${abbaCls}">${abbaTxt}</span></div>
        <span class="tag ${sr.sweep_triggered ? "warn" : ""}">${swpTxt}</span>
      </div>
      <div class="s3-grid">
        <div class="s3-box"><span class="k">推荐并发 C*</span><b>${esc(sr.recommended_concurrency || "—")}</b><span>预测 ${esc(sr.predicted_tok_s_per_unit ? fmtNum(sr.predicted_tok_s_per_unit, 2) + " tok/s/u" : "—")}</span></div>
        <div class="s3-box"><span class="k">选定并发</span><b>${esc(sr.selected_concurrency || "—")}</b><span>实测 ${esc(sr.selected_tok_s_per_unit ? fmtNum(sr.selected_tok_s_per_unit, 2) + " tok/s/u" : "—")}</span></div>
        <div class="s3-box"><span class="k">Sizing 误差</span><b>${esc(fmtNum(sr.sizing_error_pct, 2))}%</b><span>方法：${esc(sr.selection_method || "—")}</span></div>
      </div>
      ${ptsTable}`;
  }

  function renderAgentFleet(d) {
    const all = Array.isArray(d.agent_sessions) ? d.agent_sessions : [];
    const cnt = {
      all: all.length,
      running: all.filter(s => isRunningStatus(s.status)).length,
      heavy: all.filter(s => s.tier === "heavy").length,
      medium: all.filter(s => s.tier === "medium").length,
      light: all.filter(s => s.tier === "light").length,
    };
    const filtered = all.filter(s => {
      if (ui.agentFilter === "running") return isRunningStatus(s.status);
      if (ui.agentFilter === "heavy" || ui.agentFilter === "medium" || ui.agentFilter === "light") {
        return s.tier === ui.agentFilter;
      }
      return true;
    });

    const tabs = [
      ["all", `全部 (${cnt.all})`],
      ["running", `执行中 RUNNING (${cnt.running})`],
      ["heavy", `heavy (${cnt.heavy})`],
      ["medium", `medium (${cnt.medium})`],
      ["light", `light (${cnt.light})`],
    ];

    const tierCls = t => (t === "heavy" ? "accent" : t === "light" ? "warn" : "ok");
    const statusCls = st => {
      const u = String(st || "").toUpperCase();
      if (isRunningStatus(u)) return "accent";
      if (["PASS", "DONE", "COMPLETED"].includes(u)) return "ok";
      if (["FAIL", "FAILED", "ERROR", "ABORTED", "TIMED_OUT", "EMPTY_EXIT_EXHAUSTED"].includes(u)) return "err";
      return "";
    };

    const rowsHtml = filtered.length
      ? filtered.map((s, idx) => {
          const skey = `${s.session_id || "s"}-${s.task_id || idx}`;
          const open = ui.expandedSessions.has(skey);
          const run = isRunningStatus(s.status);
          const dur = fmtDur(liveSessionSec(s));
          const toks = isNum(s.context_tokens) ? s.context_tokens : 0;
          const pct = Math.min(100, Math.round((toks / TOK_CEIL) * 100));
          const zone = s.context_zone || (toks >= 450000 ? "red" : toks >= 300000 ? "yellow" : "green");
          const zoneCls = zone === "red" ? "err" : zone === "yellow" ? "warn" : "ok";
          return `<div class="ag-item${run ? " act" : ""}">
            <button type="button" class="ag-row" data-skey="${esc(skey)}" aria-expanded="${open}">
              <span class="ag-role">
                ${run ? '<span class="pulse-dot" title="RUNNING"></span>' : ""}
                <span>${esc(s.role || "worker")}</span>
                <span class="tag ${tierCls(s.tier)}">${esc(s.tier || "medium")}</span>
              </span>
              <span class="ag-work">
                <b class="mono">${esc(s.task_id || s.session_id || "—")}</b>
                <span>${esc(s.stage || d.stage || "—")} · R${esc(s.round_id ?? d.round_id)} A${esc(s.attempt_id ?? d.attempt_id)}${s.resumed ? " · 续跑" : ""}</span>
              </span>
              <span class="ag-cell">
                <span>状态 / 耗时</span>
                <b><span class="tag ${statusCls(s.status)}">${esc(s.status || "—")}</span></b>
                <span class="mono" data-live-sec="${run ? esc(s.started_at || "") : ""}">${esc(dur)}</span>
              </span>
              <span class="ag-cell">
                <span>工具调用</span>
                <b class="mono">${esc(s.tool_calls_count ?? 0)} 次</b>
              </span>
              <span class="ag-cell">
                <span class="tok-wrap">
                  <span>Context <b class="mono" style="display:inline">${esc(fmtTok(toks))}</b> <span class="tag ${zoneCls}" style="padding:0 5px;font-size:11px">${esc(zone)}</span></span>
                  <span class="tok-bar"><span class="tok-fill ${esc(zone)}" style="width:${pct}%"></span></span>
                </span>
              </span>
            </button>
            ${open ? `<div class="ag-detail mono">
              <div><b>session_id：</b>${esc(s.session_id || "—")} · <b>task_id：</b>${esc(s.task_id || "—")} · <b>tier：</b>${esc(s.tier || "—")}</div>
              <div><b>started_at：</b>${esc(s.started_at || "—")} · <b>ended_at：</b>${esc(s.ended_at || "—")} · <b>resumed：</b>${s.resumed ? "true" : "false"}</div>
              <div><b>context_tokens：</b>${esc(toks)} / ${TOK_CEIL} (${pct}%, zone=${esc(zone)}) · <b>tool_calls：</b>${esc(s.tool_calls_count ?? 0)}</div>
            </div>` : ""}
          </div>`;
        }).join("")
      : `<div class="sub">当前筛选条件下暂无 Agent 会话记录。</div>`;

    const panel = byId("agent-panel");
    panel.innerHTML = `
      <div class="card-hd">
        <div class="brand">
          <h2>Agent 舰队实时状态</h2>
          <span class="tag ${cnt.running > 0 ? "accent" : ""}">${cnt.running} 运行中 / ${cnt.all} 总会话</span>
        </div>
        <div class="ag-tabs" role="group" aria-label="Agent 筛选">
          ${tabs.map(([k, lbl]) => `<button type="button" class="${ui.agentFilter === k ? "on" : ""}" data-af="${k}" aria-pressed="${ui.agentFilter === k}">${esc(lbl)}</button>`).join("")}
        </div>
      </div>
      <div class="ag-list">${rowsHtml}</div>`;

    panel.querySelectorAll("[data-af]").forEach(btn => {
      btn.addEventListener("click", () => {
        ui.agentFilter = btn.dataset.af;
        renderAgentFleet(ui.state);
      });
    });
    panel.querySelectorAll("[data-skey]").forEach(btn => {
      btn.addEventListener("click", () => {
        const k = btn.dataset.skey;
        if (ui.expandedSessions.has(k)) ui.expandedSessions.delete(k);
        else ui.expandedSessions.add(k);
        renderAgentFleet(ui.state);
      });
    });
  }

  function pointCategory(p) {
    const v = String(p.audit_verdict || "").toUpperCase();
    if (v === "REJECT" || v === "FAIL" || v === "VOID" || p.sla_satisfied === false) return "reject";
    if (v === "PASS" || v === "VERIFIED" || v === "APPROVED" || p.is_new_champion || p.sla_satisfied === true) return "pass";
    return "pending";
  }

  function renderHistoryChart(d) {
    const pts = Array.isArray(d.history_points) ? d.history_points : [];
    const panel = byId("history-panel");
    const replayBar = byId("replay");

    const selected = pts.find(p => p.id === ui.selectedPointId) || null;
    if (!selected) ui.selectedPointId = null;

    if (selected) {
      const rLbl = selected.round === 0 ? "Y0" : `R${selected.round}`;
      replayBar.hidden = false;
      byId("selection").textContent = `正在回看 ${rLbl} (${selected.id}) · 当前仍在 R${d.round_id ?? 0}`;
    } else {
      replayBar.hidden = true;
    }

    if (!pts.length) {
      panel.innerHTML = `
        <div class="card-hd">
          <div class="brand"><h2>历轮吞吐演进阶梯曲线</h2><span class="tag">0 条正式记录</span></div>
          <span class="sub">Y0 → R1 → R2 …</span>
        </div>
        <div class="empty-chart">
          <b>等待首个正式基线 Y0 / S4 完赛入账</b>
          <span class="sub">当前处于 ${esc(STAGES[stageIdx(d.stage)].label)}（R${esc(d.round_id ?? 0)} A${esc(d.attempt_id ?? 1)}），正式压测入账 e2e_ledger.jsonl 后自动绘制阶梯演进曲线。</span>
        </div>`;
      return;
    }

    const W = 640, H = 250, PL = 58, PR = 24, PT = 26, PB = 196;
    const PW = W - PL - PR, PH = PB - PT;
    const vals = pts.map(p => (isNum(p.tok_s_per_unit) ? p.tok_s_per_unit : 0));
    let lo = Math.min(...vals), hi = Math.max(...vals);
    if (lo === hi) {
      lo = Math.max(0, lo * 0.85);
      hi = hi > 0 ? hi * 1.15 : 10;
    } else {
      const sp = hi - lo;
      lo = Math.max(0, lo - sp * 0.12);
      hi = hi + sp * 0.18;
    }
    const yOf = v => Number((PB - ((v - lo) / (hi - lo)) * PH).toFixed(1));
    const xOf = i => (pts.length === 1 ? PL + PW / 2 : Number((PL + (i / (pts.length - 1)) * PW).toFixed(1)));

    let runBest = null;
    const stepCoords = [];
    const mapped = pts.map((p, i) => {
      const v = isNum(p.tok_s_per_unit) ? p.tok_s_per_unit : 0;
      const cat = pointCategory(p);
      if (cat === "pass" && (runBest === null || v > runBest)) {
        runBest = v;
      }
      const x = xOf(i), y = yOf(v);
      if (runBest !== null) stepCoords.push({ x, y: yOf(runBest) });
      return { p, i, x, y, v, cat, rLbl: p.round === 0 ? "Y0" : `R${p.round}` };
    });

    let stepPath = "";
    for (let k = 0; k < stepCoords.length; k++) {
      const c = stepCoords[k];
      if (k === 0) stepPath += `M ${c.x} ${c.y}`;
      else stepPath += ` H ${c.x} V ${c.y}`;
    }

    const ticks = [0, 0.25, 0.5, 0.75, 1].map(f => lo + (hi - lo) * f);
    const gridSvg = ticks.map(t => {
      const y = yOf(t);
      return `<line x1="${PL}" y1="${y}" x2="${W - PR}" y2="${y}" stroke="#223042" stroke-dasharray="3 3"/>
        <text x="${PL - 8}" y="${y + 4}" text-anchor="end" fill="#8ca0b8" font-size="11">${esc(fmtNum(t, 1))}</text>`;
    }).join("");

    const pointsSvg = mapped.map(m => {
      const fill = m.cat === "pass" ? "#34d399" : m.cat === "reject" ? "#ff9595" : "#fbb34a";
      const isAct = selected && selected.id === m.p.id;
      const star = m.p.is_new_champion
        ? `<text x="${m.x}" y="${m.y - 12}" text-anchor="middle" fill="#38bdf8" font-size="13" font-weight="700">★</text>`
        : "";
      const xLbl = `<text x="${m.x}" y="${PB + 18}" text-anchor="middle" fill="${isAct ? "#38bdf8" : "#9aaac0"}" font-size="11">${esc(m.rLbl)}</text>`;
      return `<g class="pt${isAct ? " active" : ""}" tabindex="0" role="button" data-pid="${esc(m.p.id)}" data-x="${m.x}" data-y="${m.y}">
        <line class="guide" x1="${m.x}" y1="${PT}" x2="${m.x}" y2="${PB}"/>
        <circle class="ring" cx="${m.x}" cy="${m.y}" r="10" fill="transparent"/>
        <circle cx="${m.x}" cy="${m.y}" r="5.5" fill="${fill}" stroke="#0d1117" stroke-width="1.5"/>
        ${star}${xLbl}
      </g>`;
    }).join("");

    const bestVal = runBest !== null ? `${fmtNum(runBest, 2)} tok/s/unit` : "暂无合规最佳";
    const curDetail = selected || pts[pts.length - 1];
    const detLbl = curDetail.round === 0 ? "Y0" : `R${curDetail.round}`;
    const detCat = pointCategory(curDetail);
    const detTagCls = detCat === "pass" ? "ok" : detCat === "reject" ? "err" : "warn";

    panel.innerHTML = `
      <div class="card-hd">
        <div class="brand"><h2>历轮吞吐演进阶梯曲线</h2><span class="tag accent">最佳 ${esc(bestVal)}</span></div>
        <span class="sub">点击任意节点回看该轮任务与指标</span>
      </div>
      <div class="chart-box" id="chart-box">
        <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="历轮吞吐演进阶梯图">
          ${gridSvg}
          <line x1="${PL}" y1="${PB}" x2="${W - PR}" y2="${PB}" stroke="#334458"/>
          <text x="${PL}" y="14" fill="#9aaac0" font-size="11">tok/s/unit</text>
          ${stepPath ? `<path d="${stepPath}" fill="none" stroke="#38bdf8" stroke-width="2.2"/>` : ""}
          ${pointsSvg}
        </svg>
        <div class="tip" id="chart-tip" role="tooltip" hidden></div>
      </div>
      <div class="legend" style="margin-top:6px">
        <span><i class="dot" style="background:var(--accent)"></i>Champion 最佳阶梯（★ 新冠军）</span>
        <span><i class="dot" style="background:var(--ok)"></i>PASS 合规点</span>
        <span><i class="dot" style="background:var(--red)"></i>REJECT / SLA 未达标</span>
        <span><i class="dot" style="background:var(--warn)"></i>待复核 / 其他</span>
      </div>
      <div class="detail">
        <div class="detail-top">
          <b>${esc(detLbl)} · ${esc(curDetail.id)} (${esc(curDetail.entry_type || "formal")})</b>
          <span class="tag ${detTagCls}">${esc(curDetail.audit_verdict || (curDetail.sla_satisfied === false ? "SLA_FAIL" : "RECORDED"))}</span>
        </div>
        <div class="meta">
          <span>吞吐 <b>${esc(fmtNum(curDetail.tok_s_per_unit, 2))} tok/s/unit</b></span>
          <span>并发 <b>C=${esc(curDetail.concurrency || "—")}</b></span>
          <span>SLA <b>${curDetail.sla_satisfied === true ? "PASS" : curDetail.sla_satisfied === false ? "FAIL" : "—"}</b></span>
          <span>精度 <b>${curDetail.accuracy_score != null ? esc(fmtNum(curDetail.accuracy_score, 4)) : "—"}</b></span>
          <span class="mono">commit <b>${esc(curDetail.commit_sha ? curDetail.commit_sha.slice(0, 12) : "—")}</b></span>
        </div>
      </div>`;

    const tip = byId("chart-tip");
    const box = byId("chart-box");
    const showTip = (pid, ax, ay) => {
      const p = pts.find(x => x.id === pid);
      if (!p) return;
      const rL = p.round === 0 ? "Y0" : `R${p.round}`;
      const cat = pointCategory(p);
      const tCls = cat === "pass" ? "ok" : cat === "reject" ? "err" : "warn";
      const fmEntries = Object.entries(p.formal_metrics || {}).slice(0, 4)
        .map(([k, v]) => `<span>${esc(k)}：<b>${esc(isNum(v) ? fmtNum(v, 3) : v)}</b></span>`).join("");
      tip.innerHTML = `
        <div class="tip-hd">
          <span>${esc(rL)} · ${esc(p.id)}${p.is_new_champion ? " ★" : ""}</span>
          <span class="tag ${tCls}">${esc(p.audit_verdict || (p.sla_satisfied === false ? "REJECT" : "PASS"))}</span>
        </div>
        <div class="tip-grid">
          <span>tok/s/unit：<b>${esc(fmtNum(p.tok_s_per_unit, 2))}</b></span>
          <span>并发 C*：<b>${esc(p.concurrency || "—")}</b></span>
          <span>SLA：<b>${p.sla_satisfied === true ? "满足" : p.sla_satisfied === false ? "违约" : "—"}</b></span>
          <span>精度：<b>${p.accuracy_score != null ? esc(fmtNum(p.accuracy_score, 4)) : "—"}</b></span>
          <span class="mono">commit：<b>${esc(p.commit_sha ? p.commit_sha.slice(0, 10) : "—")}</b></span>
          <span>卡数：<b>${esc(p.physical_device_count || "—")}</b></span>
          ${fmEntries}
        </div>`;
      tip.hidden = false;
      const bw = box.clientWidth || W;
      const bh = box.clientHeight || H;
      const tw = tip.offsetWidth || 300;
      const th = tip.offsetHeight || 130;
      const px = (ax / W) * bw;
      const py = (ay / H) * bh;
      const left = Math.max(8, Math.min(bw - tw - 8, px + 14 + tw <= bw - 8 ? px + 14 : px - tw - 14));
      const top = Math.max(8, Math.min(bh - th - 8, py - th - 10 >= 8 ? py - th - 10 : py + 12));
      tip.style.left = `${Math.round(left)}px`;
      tip.style.top = `${Math.round(top)}px`;
    };

    panel.querySelectorAll(".pt").forEach(g => {
      const pid = g.dataset.pid;
      const ax = Number(g.dataset.x), ay = Number(g.dataset.y);
      g.addEventListener("mouseenter", () => showTip(pid, ax, ay));
      g.addEventListener("focus", () => showTip(pid, ax, ay));
      g.addEventListener("mouseleave", () => { tip.hidden = true; });
      g.addEventListener("blur", () => { tip.hidden = true; });
      g.addEventListener("click", () => {
        ui.selectedPointId = pid;
        renderHistoryChart(ui.state);
        renderTasks(ui.state);
      });
      g.addEventListener("keydown", e => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          ui.selectedPointId = pid;
          renderHistoryChart(ui.state);
          renderTasks(ui.state);
        }
      });
    });
  }

  function renderTasks(d) {
    const pts = Array.isArray(d.history_points) ? d.history_points : [];
    const selPt = pts.find(p => p.id === ui.selectedPointId) || null;
    const roundsTasks = d.overview?.rounds_tasks || {};
    let tasks = Array.isArray(d.tasks) ? d.tasks : [];
    let scopeLabel = `当前波次 R${d.round_id ?? 0} A${d.attempt_id ?? 1}`;
    if (selPt && selPt.round !== d.round_id) {
      const hist = roundsTasks[String(selPt.round)];
      scopeLabel = hist
        ? `回看 R${selPt.round} 波次任务`
        : `回看 ${selPt.round === 0 ? "Y0" : "R" + selPt.round}（无独立波次清单）`;
      tasks = Array.isArray(hist) ? hist : [];
    }

    const stCls = s => {
      const u = String(s || "").toUpperCase();
      if (isRunningStatus(u)) return "accent";
      if (["PASS", "DONE", "COMPLETED"].includes(u)) return "ok";
      if (["FAIL", "FAILED", "ERROR", "FALSIFIED"].includes(u)) return "err";
      return "";
    };

    const listHtml = tasks.length
      ? tasks.map(t => {
          const run = isRunningStatus(t.status);
          const ps = t.performance_summary || {};
          const perfParts = [];
          const tps = ps.measured_tok_s_per_unit ?? ps.tok_s_per_unit;
          if (isNum(tps)) perfParts.push(`${fmtNum(tps, 2)} tok/s/u`);
          if (isNum(ps.concurrency)) perfParts.push(`C=${ps.concurrency}`);
          if (isNum(ps.gain_pct)) perfParts.push(`Δ ${ps.gain_pct > 0 ? "+" : ""}${fmtNum(ps.gain_pct, 2)}%`);
          const actSt = t.activation_proof_status || "GRAY";
          const accSt = t.min_accuracy_status || "PENDING";
          const accDelta = isNum(t.min_accuracy_delta_pct) && accSt !== "EXACT_SKIP" && accSt !== "PENDING"
            ? ` (${t.min_accuracy_delta_pct > 0 ? "+" : ""}${fmtNum(t.min_accuracy_delta_pct, 2)}%)`
            : "";
          return `<div class="task${run ? " run" : ""}">
            <div class="task-top">
              <div class="brand">
                <span class="task-name mono">${esc(t.task_id)}</span>
                <span class="tag">${esc(t.role || "worker")}</span>
                ${t.pixelwise_exact ? '<span class="tag">exact</span>' : ""}
              </div>
              <span class="tag ${stCls(t.status)}">${esc(t.status || "PENDING")}</span>
            </div>
            ${t.title ? `<div class="task-why">${esc(t.title)}</div>` : ""}
            <div class="lights meta">
              <span><i class="light-dot ${esc(actSt)}"></i> 激活证明 <b>${esc(actSt)}</b> (hits=${esc(t.activation_hits ?? 0)}, fb=${esc(t.fallback_count ?? 0)})</span>
              <span><i class="light-dot ${esc(accSt)}"></i> 精度冒烟 <b>${esc(accSt)}${esc(accDelta)}</b></span>
              ${perfParts.length ? `<span>性能 <b>${esc(perfParts.join(" · "))}</b></span>` : ""}
            </div>
            ${t.counter_evidence_summary ? `<div class="task-why" style="color:var(--warn)">反证记录：${esc(t.counter_evidence_summary)}</div>` : ""}
          </div>`;
        }).join("")
      : `<div class="sub">该视角下暂无波次任务卡片。</div>`;

    byId("task-panel").innerHTML = `
      <div class="card-hd">
        <div class="brand"><h2>波次任务列表</h2><span class="tag">${tasks.length} 项</span></div>
        <span class="sub">${esc(scopeLabel)}</span>
      </div>
      <div class="tasks">${listHtml}</div>`;
  }

  function renderNodes(d) {
    const nodes = Array.isArray(d.allowed_nodes) ? d.allowed_nodes : [];
    const fallbackDpn = d.overview?.devices_per_node || d.task_info?.devices_per_node || 8;
    const cnt = { IDLE: 0, LEASED: 0, CLEANING: 0, QUARANTINED: 0 };
    for (const n of nodes) {
      const s = String(n.status || "IDLE").toUpperCase();
      if (s in cnt) cnt[s] += 1;
    }

    const sel = nodes.find(n => n.node_id === ui.selectedNodeId) || null;
    if (!sel) ui.selectedNodeId = null;

    const cardsHtml = nodes.length
      ? `<div class="nodes">${nodes.map(n => {
          const st = String(n.status || "IDLE").toUpperCase();
          const cls = st.toLowerCase();
          const dpn = isNum(n.devices_per_node) && n.devices_per_node > 0 ? n.devices_per_node : (fallbackDpn > 0 ? fallbackDpn : 8);
          const blocks = Array.from({ length: Math.min(dpn, 16) }, () => '<span class="g"></span>').join("");
          const extra = dpn > 16 ? `<span class="sub">+${dpn - 16}</span>` : "";
          const subLine = st === "QUARANTINED"
            ? `<span style="color:var(--red)">隔离：${esc(n.quarantine_reason || "health_check_failed")}</span>`
            : st === "LEASED"
              ? `<span class="mono" style="color:var(--accent)">任务 ${esc(n.task_id || n.run_tag || "leased")}</span>`
              : `<span>${st === "CLEANING" ? "清场中" : "空闲可用"} · ${esc(n.mem_used_mib ?? 0)} MiB</span>`;
          return `<button type="button" class="node ${cls}${sel && sel.node_id === n.node_id ? " sel" : ""}" data-nid="${esc(n.node_id)}">
            <div class="node-hd">
              <b class="mono">${esc(n.node_id)}</b>
              <span class="tag ${st === "IDLE" ? "ok" : st === "LEASED" ? "accent" : st === "QUARANTINED" ? "err" : "warn"}">${esc(st)}</span>
            </div>
            <div class="gpus" aria-label="${dpn} 张设备">${blocks}${extra}</div>
            <div class="sub">${subLine}</div>
          </button>`;
        }).join("")}</div>`
      : `<div class="sub">尚未配置 allowed_nodes 节点池。</div>`;

    const detailHtml = sel
      ? `<div class="detail">
          <div class="detail-top">
            <b class="mono">${esc(sel.node_id)}</b>
            <span class="tag ${sel.health_ok ? "ok" : "err"}">${sel.health_ok ? "健康" : "异常"}</span>
          </div>
          <div class="meta">
            <span>状态 <b>${esc(sel.status)}</b></span>
            <span>设备数 <b>${esc(sel.devices_per_node || fallbackDpn || "—")}</b></span>
            <span>显存占用 <b>${esc(sel.mem_used_mib ?? 0)} MiB</b></span>
          </div>
          <div class="meta mono">
            <span>task_id: <b>${esc(sel.task_id || "—")}</b></span>
            <span>run_tag: <b>${esc(sel.run_tag || "—")}</b></span>
          </div>
          ${Array.isArray(sel.topology_tags) && sel.topology_tags.length ? `<div class="meta">拓扑标签：<b>${esc(sel.topology_tags.join(" · "))}</b></div>` : ""}
          ${sel.quarantine_reason ? `<div class="meta" style="color:var(--red)">隔离原因：${esc(sel.quarantine_reason)}</div>` : ""}
        </div>`
      : "";

    const panel = byId("node-panel");
    panel.innerHTML = `
      <div class="card-hd">
        <div class="brand"><h2>集群节点与设备池</h2><span class="tag">${nodes.length} 节点</span></div>
        <span class="sub">空闲 ${cnt.IDLE} · 租用 ${cnt.LEASED} · 隔离 ${cnt.QUARANTINED}</span>
      </div>
      <div class="legend">
        <span><i class="dot" style="background:var(--ok)"></i>IDLE 空闲</span>
        <span><i class="dot" style="background:var(--accent)"></i>LEASED 租用</span>
        <span><i class="dot" style="background:var(--warn)"></i>CLEANING 清理</span>
        <span><i class="dot" style="background:var(--red)"></i>QUARANTINED 隔离</span>
      </div>
      ${cardsHtml}${detailHtml}`;

    panel.querySelectorAll("[data-nid]").forEach(btn => {
      btn.addEventListener("click", () => {
        const nid = btn.dataset.nid;
        ui.selectedNodeId = ui.selectedNodeId === nid ? null : nid;
        renderNodes(ui.state);
      });
    });
  }

  function renderTracks(d) {
    const shelved = Array.isArray(d.shelved_list) ? d.shelved_list : [];
    const ces = (Array.isArray(d.tasks) ? d.tasks : []).filter(t => t.counter_evidence_summary);

    const shelvedHtml = shelved.map((h, i) => {
      const id = h.hypothesis_id || h.id || `H${i + 1}`;
      const title = h.title || h.hypothesis || h.name || h.summary || "未命名假设";
      const reason = h.reason || h.shelve_reason || h.counter_evidence || "";
      const trig = h.revisit_condition || h.trigger_condition || h.unblock_condition || "";
      return `<div class="track">
        <div class="task-top">
          <span class="track-t">${esc(id)} · ${esc(title)}</span>
          <span class="tag warn">${esc(h.status || "SHELVED")}</span>
        </div>
        ${reason ? `<div class="track-r"><b>搁置依据：</b>${esc(reason)}</div>` : ""}
        ${trig ? `<div class="track-r"><b>重评条件：</b>${esc(trig)}</div>` : ""}
      </div>`;
    }).join("");

    const ceHtml = ces.map(t => `<div class="track">
      <div class="task-top">
        <span class="track-t mono">物理反证 · ${esc(t.task_id)}</span>
        <span class="tag err">${esc(t.role || "worker")}</span>
      </div>
      <div class="track-r">${esc(t.counter_evidence_summary)}</div>
    </div>`).join("");

    const total = shelved.length + ces.length;
    byId("track-panel").innerHTML = `
      <div class="card-hd">
        <div class="brand"><h2>搁置假设与物理反证</h2><span class="tag">${total} 条</span></div>
        <span class="sub">shelved_hypotheses & worker counter_evidence</span>
      </div>
      <div class="tracks">
        ${shelvedHtml}${ceHtml || (!shelvedHtml ? '<div class="sub">暂无搁置假设或物理反证记录。</div>' : "")}
      </div>`;
  }

  function renderFullRecords(d) {
    const rec = byId("records");
    const prevL = rec.querySelector("#grp-ledger");
    const prevC = rec.querySelector("#grp-cal");
    if (prevL) ui.ledgerOpen = prevL.open;
    if (prevC) ui.calOpen = prevC.open;

    const pts = Array.isArray(d.history_points) ? d.history_points : [];
    const cals = Array.isArray(d.calibration_residuals) ? d.calibration_residuals : [];

    const ledgerRows = pts.length
      ? pts.map(p => `<tr>
          <td class="mono">${esc(p.id)}</td>
          <td class="mono">${p.round === 0 ? "Y0" : `R${esc(p.round)}`} / A${esc(p.attempt)}</td>
          <td>${esc(p.entry_type || "formal")}</td>
          <td class="mono">${esc(p.commit_sha ? p.commit_sha.slice(0, 10) : "—")}</td>
          <td class="mono"><b>${esc(fmtNum(p.tok_s_per_unit, 2))}</b></td>
          <td class="mono">${esc(p.concurrency || "—")}</td>
          <td class="mono">${esc(p.physical_device_count || "—")}</td>
          <td class="mono">${p.accuracy_score != null ? esc(fmtNum(p.accuracy_score, 4)) : "—"}</td>
          <td>${p.sla_satisfied === true ? '<span class="tag ok">PASS</span>' : p.sla_satisfied === false ? '<span class="tag err">FAIL</span>' : "—"}</td>
          <td>${esc(p.audit_verdict || "—")}${p.is_new_champion ? " ★" : ""}</td>
          <td class="mono">${esc(p.recorded_at || "—")}</td>
        </tr>`).join("")
      : '<tr><td colspan="11" class="sub">尚无正式账本记录。</td></tr>';

    const calKeys = cals.length
      ? Array.from(new Set(cals.flatMap(x => Object.keys(x)))).slice(0, 8)
      : ["round", "concurrency", "predicted", "measured", "error_pct"];
    const calRows = cals.length
      ? cals.map(c => `<tr>${calKeys.map(k => `<td class="mono">${esc(isObj(c[k]) ? JSON.stringify(c[k]) : (c[k] ?? "—"))}</td>`).join("")}</tr>`).join("")
      : `<tr><td colspan="${calKeys.length}" class="sub">尚无 Sizing 校准残差历史记录。</td></tr>`;

    rec.innerHTML = `
      <details id="grp-ledger"${ui.ledgerOpen ? " open" : ""}>
        <summary>e2e_ledger.jsonl 全量正式账本（${pts.length} 条）</summary>
        <div class="table-scroll" style="margin-top:8px">
          <table>
            <thead><tr><th>Run ID</th><th>轮次</th><th>类型</th><th>Commit</th><th>tok/s/unit</th><th>并发</th><th>卡数</th><th>精度</th><th>SLA</th><th>审计</th><th>入账时间</th></tr></thead>
            <tbody>${ledgerRows}</tbody>
          </table>
        </div>
      </details>
      <details id="grp-cal"${ui.calOpen ? " open" : ""}>
        <summary>Sizing 校准残差历史（${cals.length} 条 · 模型版本 v${esc(d.overview?.sizing_model_version ?? 0)}）</summary>
        <div class="table-scroll" style="margin-top:8px">
          <table>
            <thead><tr>${calKeys.map(k => `<th>${esc(k)}</th>`).join("")}</tr></thead>
            <tbody>${calRows}</tbody>
          </table>
        </div>
      </details>`;
  }

  function tickTimers() {
    const d = ui.state;
    if (!d) return;
    const elEl = byId("elapsed");
    const c0 = parseTs(d.overview?.created_at);
    if (c0 !== null) {
      elEl.hidden = false;
      const tot = fmtDur(Math.max(0, (Date.now() - c0) / 1000));
      const s0 = parseTs(d.overview?.stage_updated_at);
      if (s0 !== null && Math.abs(s0 - c0) > 5000) {
        elEl.textContent = `已运行 ${tot}（本阶段 ${fmtDur(Math.max(0, (Date.now() - s0) / 1000))}）`;
      } else {
        elEl.textContent = `已运行 ${tot}`;
      }
    } else {
      elEl.hidden = true;
    }

    document.querySelectorAll("[data-live-sec]").forEach(el => {
      const ts = el.getAttribute("data-live-sec");
      if (!ts) return;
      const t0 = parseTs(ts);
      if (t0 !== null) el.textContent = fmtDur(Math.max(0, (Date.now() - t0) / 1000));
    });
  }

  function renderAll(d) {
    ui.state = d;
    renderTopAndHero(d);
    renderS1AndS3(d);
    renderAgentFleet(d);
    renderHistoryChart(d);
    renderTasks(d);
    renderNodes(d);
    renderTracks(d);
    renderFullRecords(d);
    tickTimers();
  }

  async function poll() {
    if (ui.paused) return;
    try {
      const res = await fetch("/api/state", { cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      ui.lastFetchOk = true;
      renderAll(data);
    } catch (_err) {
      ui.lastFetchOk = false;
      const src = byId("source");
      if (src && !ui.paused) {
        src.textContent = "连接重试中";
        src.className = "tag err";
      }
    }
  }

  byId("pause").addEventListener("click", () => {
    ui.paused = !ui.paused;
    const btn = byId("pause");
    btn.setAttribute("aria-pressed", String(ui.paused));
    btn.textContent = ui.paused ? "恢复刷新" : "暂停刷新";
    if (!ui.paused) poll();
    else if (ui.state) renderTopAndHero(ui.state);
  });

  byId("back").addEventListener("click", () => {
    ui.selectedPointId = null;
    if (ui.state) {
      renderHistoryChart(ui.state);
      renderTasks(ui.state);
    }
  });

  poll();
  setInterval(poll, 2000);
  setInterval(tickTimers, 1000);
})();
