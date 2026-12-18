window.RsiSession = (() => {
  "use strict";

  const ENT = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
  const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ENT[c]);
  const byId = id => document.getElementById(id);
  const isNum = v => typeof v === "number" && Number.isFinite(v);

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

  function statusCls(st) {
    if (isRunningStatus(st)) return "accent";
    if (["FAILED", "ERROR", "ABORTED", "TIMED_OUT", "EMPTY_EXIT_EXHAUSTED"].includes(st)) return "err";
    return "";
  }

  function permission(s) {
    const mode = v => v === "dangerous" ? "Bypass" : v;
    const requested = mode(s.requested_permission_mode);
    const actual = mode(s.permission_mode);
    const mismatch = requested && actual && requested.toLowerCase() !== actual.toLowerCase();
    const label = actual ? `实际 ${actual}` : "实际未知";
    return `<span class="tag ${mismatch ? "warn" : ""}">${requested ? `派单 ${esc(requested)} · ` : ""}${esc(label)}</span>`;
  }

  function context(s) {
    const count = n => isNum(n) ? n.toLocaleString("en-US") : "未知";
    const pct = s.context_usage_percent;
    return `<span class="tok-wrap" title="${esc(s.model_uid || "模型未知")} · 最近一次已导出的推理输入 / 模型窗口">
      <span class="sub">最近输入 / 窗口${isNum(pct) ? ` · ${pct}%` : ""}</span>
      <span class="mono">${count(s.context_tokens)} / ${count(s.context_window_size)}</span>
      ${isNum(pct) ? `<span class="tok-bar"><span class="tok-fill ${esc(s.context_zone)}" style="display:block;width:${Math.min(100, pct)}%"></span></span>` : ""}
    </span>`;
  }

  function delivery(task, role) {
    if (!task) return "";
    const accepted = task.status === "SUCCEEDED";
    const failed = ["FAILED", "TIMED_OUT"].includes(task.status);
    const approved = accepted && task.review_status === "APPROVED_FOR_S3";
    const review = role === "profiler" ? "不参与" : approved ? "APPROVED_FOR_S3" : task.review_status === "SHELVED" ? "SHELVED" : "未批准";
    return `<span class="meta">
      <span>自报 ${esc(task.reported_status || "—")}</span>
      <span class="tag ${accepted ? "ok" : failed ? "err" : ""}">验收 ${accepted || failed ? esc(task.status) : "未记录"}</span>
      <span class="tag ${approved ? "ok" : ""}">合流 ${review}</span>
    </span>`;
  }

  return { esc, byId, isNum, parseTs, fmtDur, isRunningStatus, liveSessionSec, statusCls, permission, context, delivery };
})();
