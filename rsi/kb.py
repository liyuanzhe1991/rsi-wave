"""Local structured knowledge base indexer, finder, router, alias-aware viewer, and linter."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from rsi.adapters.aiperf import toks

DEFAULT_KB_DATA_DIR = Path(__file__).resolve().parent.parent / "kb" / "data"

_LEVELS = toks("P0 Q L1 L2 rn")
_LVL_ORDER = {lvl: i for i, lvl in enumerate(_LEVELS)}
_LVL_KIND = {"P0": "principle", "Q": "problem", "L1": "topic", "rn": "refnote"}
_EV_RANK = {"verified": 4, "supported": 3, "theory": 2, "proposal": 1}
_EV_KEYS = toks("refnotes implementations gain_sources gain_estimate validation_plan evidence")
_IP = r"\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}|192\.168\.\d{1,3}\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3})\b"
_HOME = r"(?:/Users/[A-Za-z0-9._-]+/|/home/[A-Za-z0-9._-]+/)"
_CRED = r"(?:ghp_[A-Za-z0-9]{20,}|sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----)"
_PRIVACY = (
    (re.compile(_IP), "private IPv4 leaked"),
    (re.compile(_HOME), "home path leaked"),
    (re.compile(_CRED), "credential/key leaked"),
)
_LOG_TS_RE = re.compile(r"(?:^|\n)\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}")
_E_KS = "id lvl domain topic title summary requires_traits kind evidence_tier topic_file sha256"


def _rec(ks: str, vals: tuple[Any, ...]) -> dict[str, Any]:
    return dict(zip(ks.split(), vals, strict=True))


def _sha(obj: Any) -> str:
    s = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(s.encode()).hexdigest()


def _read_json(path: Path, rel: str, lint: bool, errs: list[str]) -> Any | None:
    if not lint:
        return json.loads(path.read_text(encoding="utf-8"))
    try:
        raw = path.read_text(encoding="utf-8")
        errs.extend(f"{rel}: {msg}" for pat, msg in _PRIVACY if pat.search(raw))
        if len(_LOG_TS_RE.findall(raw)) >= 5:
            errs.append(f"{rel}: raw timestamped log dump detected (>=5 lines)")
        if "Traceback (most recent call last):" in raw:
            errs.append(f"{rel}: raw Python traceback dump detected")
        return json.loads(raw)
    except (OSError, json.JSONDecodeError) as exc:
        errs.append(f"{rel}: failed to parse ({exc})")
        return None


def _new_dom(
    did: str, owner: str, df: str | None = None, d: dict[str, Any] | None = None
) -> dict[str, Any]:
    s = d or {}
    rules = s["routing_rules"] if isinstance(s.get("routing_rules"), list) else []
    ks = "id title owner_role mission domain_file routing_rules topics methods sha256"
    t, r = str(s.get("title") or did), str(s.get("owner_role") or owner)
    m, sh = str(s.get("mission") or ""), (_sha(s) if d else "")
    return _rec(ks, (did, t, r, m, df, rules, [], [], sh))


def _scan_kb(
    kb_dir: Path, *, lint: bool = False
) -> tuple[Any, Any, Any, dict[str, str], list[str]]:
    """Single-pass KB scanner shared by `kb_index`, `kb_find`, `kb_route`, `kb_show`, `kb_lint`."""
    entries: dict[str, dict[str, Any]] = {}
    raw_objs: dict[str, Any] = {}
    dtree: dict[str, dict[str, Any]] = {}
    amap: dict[str, str] = {}
    asrc: list[tuple[str, str, str]] = []
    cids, known_rn, errs = set(), set(), []

    def _err(msg: str) -> None:
        if lint:
            errs.append(msg)

    def _dom(did: str, owner: str | None = None) -> dict[str, Any]:
        return dtree.setdefault(did, _new_dom(did, owner or did))

    def _add(
        eid: str, raw: dict[str, Any], lvl: str, dom: str, tf: str, ov: dict[str, Any] | None = None
    ) -> None:
        o = ov or {}
        if eid in cids:
            _err(f"{tf}: duplicate {o.get('lbl', 'ID')} {eid!r}")
        cids.add(eid)
        raw_objs[eid] = raw
        dtier = "verified" if lvl in {"P0", "Q", "L1"} else "supported"
        top = o.get("topic", None if lvl in {"P0", "Q"} else raw.get("topic"))
        ttl = str(o.get("title") or raw.get("title") or eid)
        sm = str(o["summary"] if "summary" in o else (raw.get("summary") or ""))
        tr = list(o.get("traits", raw.get("requires_traits") or []))
        kd = str(o.get("kind") or raw.get("kind") or _LVL_KIND.get(lvl, "established"))
        et = str(o.get("tier") or raw.get("evidence_tier") or dtier)
        sha = str(o.get("sha256") or "") or _sha(raw)
        rec = _rec(_E_KS, (eid, lvl, dom, top, ttl, sm, tr, kd, et, tf, sha))
        if "topics" in o:
            rec["topics"] = list(o["topics"])
        entries[eid] = rec
        seen_a: set[str] = set()
        for ak in ("merged_from", "aliases", "legacy_ids"):
            rv = raw.get(ak)
            for x in rv if isinstance(rv, list) else ([rv] if isinstance(rv, str) else []):
                if isinstance(x, str) and (s := x.strip()) and s != eid and s not in seen_a:
                    seen_a.add(s)
                    amap[s] = eid
                    asrc.append((s, eid, tf))

    rp = kb_dir / "refnotes.json"
    if rp.is_file() and (rd := _read_json(rp, "refnotes.json", lint, errs)) is not None:
        rlist = rd if isinstance(rd, list) else (rd.get("refnotes") if isinstance(rd, dict) else [])
        for rn in rlist or ():
            if not isinstance(rn, dict):
                continue
            if rid := str(rn.get("rn_id") or rn.get("id") or "").strip():
                known_rn.add(rid)
                rtop = list(rn.get("topics") or [])
                dom, t0 = (rtop[0].split(".", 1)[0], rtop[0]) if rtop else ("refnotes", None)
                is_m = str(rn.get("status") or "").startswith("MEASURED")
                et = "verified" if is_m else "supported"
                tr = rn.get("traits") or rn.get("requires_traits") or []
                vals = (t0, rtop, rn.get("anchor") or rid, tr, et)
                _add(
                    rid,
                    rn,
                    "rn",
                    dom,
                    "refnotes.json",
                    _rec("topic topics title traits tier", vals),
                )
            else:
                _err("refnotes.json: entry missing rn_id")
    pp = kb_dir / "principles.json"
    if pp.is_file() and (pd := _read_json(pp, "principles.json", lint, errs)) is not None:
        pl = pd.get("principles", []) if isinstance(pd, dict) else pd
        if not isinstance(pl, list):
            _err("principles.json: expected list under 'principles'")
        else:
            for p in pl:
                if isinstance(p, dict) and p.get("id"):
                    pid = str(p["id"])
                    pt = p.get("name") or p.get("title") or pid
                    ps = p.get("law") or p.get("summary") or ""
                    ov = _rec("topics title summary", (p.get("topics") or [], pt, ps))
                    _add(pid, p, "P0", "principles", "principles.json", ov)
                else:
                    _err("principles.json: principle missing id")
    if not lint and (qp := kb_dir / "problems.json").is_file():
        qd = _read_json(qp, "problems.json", False, errs)
        for cat in qd.get("categories", []) if isinstance(qd, dict) else ():
            cid = str(cat.get("category") or "problems") if isinstance(cat, dict) else ""
            for pr in (cat.get("problems") or ()) if isinstance(cat, dict) else ():
                if isinstance(pr, dict) and pr.get("id"):
                    sym = pr.get("symptoms") or []
                    s = pr.get("summary") or (sym[0] if sym else pr.get("title") or "")
                    _add(str(pr["id"]), pr, "Q", cid, "problems.json", {"topics": [], "summary": s})
    if (dd := kb_dir / "domains").is_dir():
        for df in sorted(dd.glob("*.json")):
            rel = f"domains/{df.name}"
            if (d := _read_json(df, rel, lint, errs)) is not None:
                if isinstance(d, dict) and d.get("id"):
                    did = str(d["id"])
                    dtree[did] = _new_dom(did, did, rel, d)
                else:
                    _err(f"{rel}: domain missing id")
    if (td := kb_dir / "topics").is_dir():
        for tf in sorted(td.glob("*.json")):
            rel = f"topics/{tf.name}"
            if (t := _read_json(tf, rel, lint, errs)) is None:
                continue
            if not isinstance(t, dict):
                _err(f"{rel}: topic file must be a JSON object")
                continue
            tid = str(t.get("id") or tf.stem)
            dom = str(t.get("domain") or tid.split(".", 1)[0])
            dn = _dom(dom, str(t.get("owner_role") or dom))
            _add(tid, t, "L1", dom, rel, {"lbl": "topic ID", "topic": tid})
            if tid not in dn["topics"]:
                dn["topics"].append(tid)
            ml = t.get("methods") if isinstance(t.get("methods"), list) else t.get("entries")
            for m in ml if isinstance(ml, list) else ():
                if not isinstance(m, dict):
                    _err(f"{rel}: method entry must be an object")
                    continue
                if not (mid := str(m.get("id") or "").strip()):
                    _err(f"{rel}: method missing 'id'")
                    continue
                mdom, mlvl = str(m.get("domain") or dom), str(m.get("lvl") or "L2")
                ov = {"lbl": "method ID", "topic": str(m.get("topic") or tid)}
                _add(mid, m, mlvl if mlvl in _LVL_ORDER else "L2", mdom, rel, ov)
                if mid not in (mdn := _dom(mdom))["methods"]:
                    mdn["methods"].append(mid)
                if lint:
                    rt = m.get("requires_traits")
                    rt_ok = isinstance(rt, list) and any(
                        isinstance(x, str) and x.strip() for x in rt
                    )
                    evs = [m.get(k) for k in _EV_KEYS]
                    ev_ok = any(
                        bool(v) if isinstance(v, (list, dict)) else bool(str(v or "").strip())
                        for v in evs
                    )
                    if not str(m.get("title") or "").strip():
                        errs.append(f"{rel} ({mid}): missing title")
                    if not str(m.get("summary") or "").strip():
                        errs.append(f"{rel} ({mid}): missing summary")
                    if not rt_ok:
                        errs.append(f"{rel} ({mid}): requires_traits must be non-empty list")
                    if not ev_ok:
                        errs.append(f"{rel} ({mid}): missing evidence")
                    for r in (m.get("refnotes") or ()) if known_rn else ():
                        if str(r) not in known_rn:
                            errs.append(f"{rel} ({mid}): dangling refnote {r!r}")
    ip = kb_dir / "index.json"
    if ip.is_file() and isinstance(idx := _read_json(ip, "index.json", lint, errs), dict):
        if not entries:
            seq: list[tuple[dict[str, Any], str, str, str]] = []
            if isinstance(re_ := idx.get("entries"), dict):
                for k, v in re_.items():
                    if isinstance(v, dict):
                        seq.append((v, str(v.get("id") or k), "L2", "methods"))
            for lk, dl, bkt in (("topics", "L1", "topics"), ("methods", "L2", "methods")):
                for x in idx[lk] if isinstance(idx.get(lk), list) else ():
                    if isinstance(x, dict) and x.get("id"):
                        seq.append((x, str(x["id"]), dl, bkt))
            for item, cid, dl, bkt in seq:
                dom = str(item.get("domain") or cid.split(".", 1)[0])
                dft_tf = "index.json" if "entries" in idx else f"topics/{dom}.json"
                tf_ = str(item.get("topic_file") or dft_tf)
                top = item.get("topic") or (cid if dl == "L1" else None)
                ov = {"topic": top, "sha256": item.get("sha256")}
                _add(cid, item, str(item.get("lvl") or dl), dom, tf_, ov)
                if cid not in (dn := _dom(dom))[bkt]:
                    dn[bkt].append(cid)
        for ak in ("alias_map", "aliases"):
            for old, tgt in idx[ak].items() if isinstance(idx.get(ak), dict) else ():
                os_, ts_ = str(old).strip(), str(tgt).strip()
                if os_ == ts_:
                    _err(f"index.json: self-cycle alias {os_!r} -> {ts_!r}")
                elif os_ and ts_:
                    amap.setdefault(os_, ts_)
                    asrc.append((os_, ts_, "index.json"))
    for did, d in dtree.items():
        if not d.get("sha256"):
            d["sha256"] = _sha({"id": did, "topics": d["topics"], "methods": d["methods"]})
    if lint:
        chk: dict[str, str] = {}
        for old, tgt, src in asrc:
            if old in cids:
                errs.append(f"{src}: alias {old!r} conflicts with canonical ID")
            if old in chk and chk[old] != tgt:
                errs.append(f"{src}: conflicting alias {old!r} -> {tgt!r}")
            chk[old] = tgt
        for old in sorted(chk):
            cur, vis = old, set()
            while cur in chk:
                if cur in vis:
                    errs.append(f"alias cycle involving {old!r}")
                    break
                vis.add(cur)
                cur = chk[cur]
            else:
                if cur not in cids:
                    errs.append(f"dangling alias {old!r} -> {cur!r}")
    return entries, raw_objs, dtree, amap, errs


def kb_index(kb_data_dir: Path, *, write: bool = False) -> dict[str, Any]:
    """Scan `kb/data/` and construct canonical entries, domain tree, and legacy `alias_map`."""
    ddir = Path(kb_data_dir)
    entries, _, dtree, amap, _ = _scan_kb(ddir)
    c = {lvl: sum(1 for e in entries.values() if e["lvl"] == lvl) for lvl in _LEVELS}
    sk = "domains principles problems topics methods refnotes total_entries aliases"
    sv = (len(dtree), c["P0"], c["Q"], c["L1"], c["L2"], c["rn"], len(entries), len(amap))
    ts = datetime.now(UTC).isoformat()
    pk = "schema_version version generated_at entries domain_tree alias_map stats"
    pv = ("rsi.kb_index.v2", 2, ts, entries, dtree, dict(sorted(amap.items())), _rec(sk, sv))
    payload = _rec(pk, pv)
    if write:
        target = ddir / "index.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, target)
    return payload


def _resolve_alias(target_id: str, amap: dict[str, str]) -> tuple[str, str | None]:
    orig = cur = target_id.strip()
    seen: set[str] = set()
    while cur in amap:
        if cur in seen:
            raise ValueError(f"Alias cycle detected while resolving {target_id!r}")
        seen.add(cur)
        if (nxt := amap[cur]) == cur:
            break
        cur = nxt
    return cur, (orig if cur != orig else None)


def resolve_ids(index: dict[str, Any] | None, refs: Any) -> list[str]:
    """Resolve optional dispatch hints against the same entries and domains as kb show."""
    if index is None or not isinstance(refs, list):
        return []
    selected: dict[str, None] = {}
    for ref in refs:
        if not isinstance(ref, str):
            continue
        try:
            cid, _ = _resolve_alias(ref, index["alias_map"])
        except ValueError:
            continue  # Alias cycles are reported by kb lint, not a reason to halt a wave.
        if cid in index["entries"] or cid in index["domain_tree"]:
            selected[cid] = None
    return list(selected)


def kb_find(
    kb_data_dir: Path,
    *,
    query: str | None = None,
    domain: str | None = None,
    lvl: Literal["P0", "Q", "L1", "L2", "rn"] | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Search KB entries by query, domain, and level without any artificial 1-3 item cap."""
    if lvl is not None and lvl not in _LVL_ORDER:
        raise ValueError(f"Invalid lvl {lvl!r}; expected one of {_LEVELS}")
    if limit is not None and limit <= 0:
        raise ValueError(f"limit must be positive, got {limit!r}")
    entries, _, _, amap, _ = _scan_kb(Path(kb_data_dir))
    rev: dict[str, list[str]] = {}
    for old, cid in amap.items():
        rev.setdefault(cid, []).append(old)
    dom_f = domain.strip().lower() if isinstance(domain, str) and domain.strip() else None
    q = query.strip().lower() if isinstance(query, str) and query.strip() else None
    q_toks = [t for t in re.split(r"[\s,]+", q) if t] if q else []
    scored: list[tuple[int, int, str, dict[str, Any]]] = []
    for eid, e in entries.items():
        if lvl is not None and e.get("lvl") != lvl:
            continue
        if dom_f is not None:
            edom, etops = str(e.get("domain") or "").lower(), e.get("topics") or []
            if edom != dom_f and not any(str(t).lower().startswith(f"{dom_f}.") for t in etops):
                continue
        score = 0
        if q:
            el, tl = eid.lower(), str(e.get("title") or "").lower()
            al = [a.lower() for a in rev.get(eid, [])]
            tr = [str(t).lower() for t in (e.get("requires_traits") or [])]
            bl = " ".join([str(e.get("summary") or "").lower(), *tr, *al])
            s0 = 100 if (el == q or q in al) else (35 if q in el else 0)
            score = s0 + (25 if q in tl else 0) + (15 if q in bl else 0)
            hits = 0
            for tok in q_toks:
                st = (15 if tok in el else 0) + (10 if tok in tl else 0) + (5 if tok in bl else 0)
                score, hits = score + st, hits + int(st > 0)
            score += 20 if (len(q_toks) > 1 and hits == len(q_toks)) else 0
            if score == 0:
                continue
        item = {k: e.get(k) for k in ("domain", "lvl", "title", "summary", "topic_file", "sha256")}
        item["id"], item["requires_traits"] = eid, list(e.get("requires_traits") or [])
        scored.append((-score, _LVL_ORDER.get(str(e.get("lvl")), 99), eid, item))
    scored.sort(key=lambda t: (t[0], t[1], t[2]))
    out = [item for _, _, _, item in scored]
    return out[:limit] if limit is not None else out


def kb_route(kb_data_dir: Path, traits: list[str] | str) -> dict[str, Any]:
    """Route environment/model/bottleneck traits to relevant domain topic files and KB entry IDs."""
    seq = traits.split(",") if isinstance(traits, str) else traits
    aset = {str(t).strip().lower() for t in seq if str(t).strip()}
    entries, _, dtree, amap, _ = _scan_kb(Path(kb_data_dir))
    b_topics, b_methods, m_rules = set(), set(), []
    for did, d in dtree.items():
        for rule in d.get("routing_rules") or ():
            if not isinstance(rule, dict):
                continue
            ta = [s for x in (rule.get("traits_all") or ()) if (s := str(x).strip().lower())]
            ty = [s for x in (rule.get("traits_any") or ()) if (s := str(x).strip().lower())]
            if not (ta or ty) or (ta and not all(t in aset for t in ta)):
                continue
            if ty and not any(t in aset for t in ty):
                continue
            tt = [str(x) for x in (rule.get("then_topics") or ())]
            fm = [_resolve_alias(str(x), amap)[0] for x in (rule.get("first_methods") or ())]
            b_topics.update(tt)
            b_methods.update(fm)
            rv_r = (did, rule.get("when"), tt, fm)
            m_rules.append(_rec("domain when then_topics first_methods", rv_r))
    ranked: list[tuple[int, int, str, dict[str, Any]]] = []
    for eid, e in entries.items():
        if e.get("lvl") not in {"L1", "L2"}:
            continue
        grp: dict[str, list[str]] = {}
        bare: list[str] = []
        for rt in e.get("requires_traits") or ():
            if t := str(rt).strip().lower():
                (grp.setdefault(t.split(":", 1)[0], []) if ":" in t else bare).append(t)
        dims = len(grp) + len(bare)
        g_ok = all(any(v in aset for v in vs) for vs in grp.values())
        ok = dims > 0 and g_ok and all(b in aset for b in bare)
        if not ok and eid not in b_methods:
            continue
        b_top = 10 if str(e.get("topic") or "") in b_topics else 0
        sc = (dims if ok else 0) * 10 + (30 if eid in b_methods else 0) + b_top
        ranked.append((-sc, -_EV_RANK.get(str(e.get("evidence_tier") or ""), 0), eid, e))
    ranked.sort(key=lambda t: (t[0], t[1], t[2]))
    doms = list(dict.fromkeys(str(e["domain"]) for _, _, _, e in ranked if e.get("domain")))
    tfs = list(dict.fromkeys(str(e["topic_file"]) for _, _, _, e in ranked if e.get("topic_file")))
    rv = (doms, tfs, [x[2] for x in ranked], m_rules)
    return _rec("matched_domains topic_files entry_ids matched_rules", rv)


def _resolve_target(data_dir: Path, target_id: str) -> dict[str, Any]:
    entries, raw_objs, dtree, amap, _ = _scan_kb(data_dir)
    cid, aliased = _resolve_alias(target_id, amap)
    if cid in entries:
        e, raw = entries[cid], raw_objs.get(cid, entries[cid])
        doc = {"id": cid, "data": raw}
        for k in ("lvl", "domain", "topic_file", "sha256"):
            doc[k] = e[k]
        base = {k: e[k] for k in ("lvl", "domain", "title", "summary", "topic_file")}
        kind, sha, obj = "entry", str(e["sha256"]), raw
        content = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True)
    elif cid in dtree:
        d = dtree[cid]
        lines = [f"# Domain: {d['id']} ({d['title']})", f"owner_role: {d.get('owner_role', '')}"]
        lines.extend(f"{k}: {d[k]}" for k in ("domain_file", "mission") if d.get(k))
        lines.extend(["", "## Topics & Methods"])
        tset = set(d.get("topics", []))
        for tid in d.get("topics", []):
            te = entries.get(tid, {})
            lines.append(f"- [{tid}] {te.get('title', tid)} ({te.get('topic_file', '')})")
            if te.get("summary"):
                lines.append(f"  summary: {te['summary']}")
            for mid in d.get("methods", []):
                if entries.get(mid, {}).get("topic") == tid:
                    lines.append(f"  - {mid}: {entries[mid].get('title', mid)}")
        if orph := [m for m in d.get("methods", []) if entries.get(m, {}).get("topic") not in tset]:
            lines.append("## Methods")
            lines.extend(f"- {m}: {entries.get(m, {}).get('title', m)}" for m in orph)
        bv = ("L0", cid, d["title"], d.get("mission", ""), d.get("domain_file"))
        base = _rec("lvl domain title summary topic_file", bv)
        kind, sha, obj, content = "domain_tree", str(d["sha256"]), d, "\n".join(lines) + "\n"
    else:
        raise KeyError(f"KB entry or domain not found: {target_id!r}")
    tk = "canonical_id aliased_from kind sha256 content entry"
    return base | _rec(tk, (cid, aliased, kind, sha, content, obj))


def kb_show(
    kb_data_dir: Path, target_id: str, *, page: int = 1, page_size_chars: int = 4000
) -> dict[str, Any]:
    """Show a KB entry (resolving legacy aliases) or a full domain tree with pagination."""
    if page < 1 or page_size_chars <= 0:
        raise ValueError(f"Invalid pagination: page={page}, page_size_chars={page_size_chars}")
    if not isinstance(target_id, str) or not target_id.strip():
        raise KeyError("Empty target_id")
    res = _resolve_target(Path(kb_data_dir), target_id)
    text, start = res["content"], (page - 1) * page_size_chars
    tot = max(1, math.ceil(len(text) / page_size_chars))
    chunk = text[start : start + page_size_chars] if start < len(text) else ""
    ks = "canonical_id aliased_from kind page total_pages content sha256"
    vals = (res["canonical_id"], res["aliased_from"], res["kind"], page, tot, chunk, res["sha256"])
    return _rec(ks, vals)


def resolve_entry(
    entry_or_dir: str | Path,
    target_id: str | Path | None = None,
    *,
    kb_data_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Convenience resolver mapping canonical or legacy KB IDs to canonical content & sha256."""
    if target_id is not None and (isinstance(entry_or_dir, Path) or Path(entry_or_dir).is_dir()):
        return _resolve_target(Path(entry_or_dir), str(target_id))
    is_tdir = target_id is not None and (isinstance(target_id, Path) or Path(target_id).is_dir())
    ddir = Path(target_id if is_tdir else (kb_data_dir or target_id or DEFAULT_KB_DATA_DIR))
    return _resolve_target(ddir, str(entry_or_dir))


def resolve_domain_files(kb_dir: Path, domains: Iterable[str]) -> list[str]:
    """Resolve existing `domains/<d>.json` and `topics/<d>.*.json` file paths for given domains."""
    base = Path(kb_dir)
    if (
        not (base / "domains").is_dir()
        and not (base / "topics").is_dir()
        and (base / "data").is_dir()
    ):
        base = base / "data"
    domains_dir, topics_dir = base / "domains", base / "topics"
    found: list[str] = []
    seen: set[str] = set()

    def _add(path: Path) -> None:
        if path.is_file():
            key = str(path)
            if key not in seen:
                seen.add(key)
                found.append(key)

    for raw in domains:
        dom = str(raw or "").strip()
        if not dom or "/" in dom or "\\" in dom or ".." in dom:
            continue
        if domains_dir.is_dir():
            _add(domains_dir / f"{dom}.json")
        if topics_dir.is_dir():
            _add(topics_dir / f"{dom}.json")
            for topic_path in sorted(topics_dir.glob(f"{dom}.*.json")):
                _add(topic_path)
    return found


def kb_lint(kb_data_dir: Path) -> tuple[bool, list[str]]:
    """Validate KB ID uniqueness, acyclic alias_map, method traits/evidence, and privacy."""
    ddir = Path(kb_data_dir)
    if not ddir.is_dir():
        return False, [f"KB data directory does not exist: {ddir}"]
    _, _, _, _, errs = _scan_kb(ddir, lint=True)
    return not errs, errs
