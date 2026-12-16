"""Local structured knowledge base indexer, finder, router, alias-aware viewer, and linter."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

DEFAULT_KB_DATA_DIR = Path(__file__).resolve().parent.parent / "kb" / "data"

_VALID_LEVELS: tuple[str, ...] = ("P0", "Q", "L1", "L2", "rn")
_LVL_ORDER: dict[str, int] = {lvl: idx for idx, lvl in enumerate(_VALID_LEVELS)}
_EVIDENCE_TIER_RANK: dict[str, int] = {
    "verified": 4,
    "supported": 3,
    "theory": 2,
    "proposal": 1,
}

# Generic privacy & raw-log-dump lint patterns (zero vendor/cluster hardcoding).
_PRIVATE_IPV4_RE = re.compile(
    r"\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}"
    r"|192\.168\.\d{1,3}\.\d{1,3}"
    r"|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3})\b"
)
_PERSONAL_PATH_RE = re.compile(r"(?:/Users/[A-Za-z0-9._-]+/|/home/[A-Za-z0-9._-]+/)")
_CREDENTIAL_RE = re.compile(
    r"(?:ghp_[A-Za-z0-9]{20,}|sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----)"
)
_LOG_TIMESTAMP_RE = re.compile(r"(?:^|\n)\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}")


def _canonical_sha256(obj: Any) -> str:
    encoded = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def _atomic_write_json(target: Path, payload: dict[str, Any]) -> Path:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
        return target
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _collect_alias_pairs(obj: dict[str, Any], canonical_id: str) -> list[str]:
    aliases: list[str] = []
    seen: set[str] = set()
    for key in ("merged_from", "aliases", "legacy_ids"):
        raw = obj.get(key)
        if isinstance(raw, list):
            for item in raw:
                if isinstance(item, str):
                    s = item.strip()
                    if s and s != canonical_id and s not in seen:
                        seen.add(s)
                        aliases.append(s)
        elif isinstance(raw, str):
            s = raw.strip()
            if s and s != canonical_id and s not in seen:
                seen.add(s)
                aliases.append(s)
    return aliases


def _scan_sources(
    kb_data_dir: Path,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any], dict[str, dict[str, Any]], dict[str, str]]:
    """Scan structured JSON files under `kb_data_dir` and return entries, raw objects, domains, aliases."""
    entries: dict[str, dict[str, Any]] = {}
    raw_objects: dict[str, Any] = {}
    domain_tree: dict[str, dict[str, Any]] = {}
    alias_map: dict[str, str] = {}

    # 1. Domain definitions (`domains/*.json`).
    domains_dir = kb_data_dir / "domains"
    if domains_dir.is_dir():
        for df in sorted(domains_dir.glob("*.json")):
            data = _read_json(df)
            if not isinstance(data, dict) or not data.get("id"):
                continue
            did = str(data["id"])
            domain_tree[did] = {
                "id": did,
                "title": str(data.get("title") or did),
                "owner_role": str(data.get("owner_role") or did),
                "mission": str(data.get("mission") or ""),
                "domain_file": f"domains/{df.name}",
                "routing_rules": data.get("routing_rules")
                if isinstance(data.get("routing_rules"), list)
                else [],
                "topics": [],
                "methods": [],
                "sha256": _canonical_sha256(data),
            }

    # 2. First principles (`principles.json` -> lvl="P0").
    principles_path = kb_data_dir / "principles.json"
    if principles_path.is_file():
        pdata = _read_json(principles_path)
        plist = (
            pdata.get("principles", [])
            if isinstance(pdata, dict)
            else (pdata if isinstance(pdata, list) else [])
        )
        for item in plist:
            if not isinstance(item, dict) or not item.get("id"):
                continue
            pid = str(item["id"])
            raw_objects[pid] = item
            entries[pid] = {
                "id": pid,
                "lvl": "P0",
                "domain": "principles",
                "topic": None,
                "topics": list(item.get("topics") or []),
                "title": str(item.get("name") or item.get("title") or pid),
                "summary": str(item.get("law") or item.get("summary") or ""),
                "requires_traits": list(item.get("requires_traits") or []),
                "kind": "principle",
                "evidence_tier": "verified",
                "topic_file": "principles.json",
                "sha256": _canonical_sha256(item),
            }
            for old_id in _collect_alias_pairs(item, pid):
                alias_map[old_id] = pid

    # 3. Quantitative problem models (`problems.json` -> lvl="Q").
    problems_path = kb_data_dir / "problems.json"
    if problems_path.is_file():
        qdata = _read_json(problems_path)
        cats = qdata.get("categories", []) if isinstance(qdata, dict) else []
        for cat in cats:
            if not isinstance(cat, dict):
                continue
            cat_id = str(cat.get("category") or "problems")
            for prob in cat.get("problems", []) or []:
                if not isinstance(prob, dict) or not prob.get("id"):
                    continue
                qid = str(prob["id"])
                raw_objects[qid] = prob
                symptoms = prob.get("symptoms") or []
                summary = (
                    str(prob.get("summary"))
                    if prob.get("summary")
                    else (str(symptoms[0]) if symptoms else str(prob.get("title") or ""))
                )
                entries[qid] = {
                    "id": qid,
                    "lvl": "Q",
                    "domain": cat_id,
                    "topic": None,
                    "topics": [],
                    "title": str(prob.get("title") or qid),
                    "summary": summary,
                    "requires_traits": list(prob.get("requires_traits") or []),
                    "kind": "problem",
                    "evidence_tier": "verified",
                    "topic_file": "problems.json",
                    "sha256": _canonical_sha256(prob),
                }
                for old_id in _collect_alias_pairs(prob, qid):
                    alias_map[old_id] = qid

    # 4. Topics (`topics/*.json` -> topic lvl="L1", methods/entries lvl="L2").
    topics_dir = kb_data_dir / "topics"
    if topics_dir.is_dir():
        for tf in sorted(topics_dir.glob("*.json")):
            tdata = _read_json(tf)
            if not isinstance(tdata, dict):
                continue
            rel_file = f"topics/{tf.name}"
            tid = str(tdata.get("id") or tf.stem)
            domain_id = str(tdata.get("domain") or tid.split(".", 1)[0])

            if domain_id not in domain_tree:
                domain_tree[domain_id] = {
                    "id": domain_id,
                    "title": domain_id,
                    "owner_role": str(tdata.get("owner_role") or domain_id),
                    "mission": "",
                    "domain_file": None,
                    "routing_rules": [],
                    "topics": [],
                    "methods": [],
                    "sha256": "",
                }

            raw_objects[tid] = tdata
            topic_traits: list[str] = list(tdata.get("requires_traits") or [])
            entries[tid] = {
                "id": tid,
                "lvl": "L1",
                "domain": domain_id,
                "topic": tid,
                "title": str(tdata.get("title") or tid),
                "summary": str(tdata.get("summary") or ""),
                "requires_traits": topic_traits,
                "kind": "topic",
                "evidence_tier": "verified",
                "topic_file": rel_file,
                "sha256": _canonical_sha256(tdata),
            }
            if tid not in domain_tree[domain_id]["topics"]:
                domain_tree[domain_id]["topics"].append(tid)
            for old_id in _collect_alias_pairs(tdata, tid):
                alias_map[old_id] = tid

            method_items = tdata.get("methods")
            if not isinstance(method_items, list):
                method_items = (
                    tdata.get("entries") if isinstance(tdata.get("entries"), list) else []
                )

            for m in method_items:
                if not isinstance(m, dict) or not m.get("id"):
                    continue
                mid = str(m["id"])
                m_domain = str(m.get("domain") or domain_id)
                m_topic = str(m.get("topic") or tid)
                m_lvl = str(m.get("lvl") or "L2")
                if m_lvl not in _LVL_ORDER:
                    m_lvl = "L2"

                raw_objects[mid] = m
                entries[mid] = {
                    "id": mid,
                    "lvl": m_lvl,
                    "domain": m_domain,
                    "topic": m_topic,
                    "title": str(m.get("title") or mid),
                    "summary": str(m.get("summary") or ""),
                    "requires_traits": list(m.get("requires_traits") or []),
                    "kind": str(m.get("kind") or "established"),
                    "evidence_tier": str(m.get("evidence_tier") or "supported"),
                    "topic_file": rel_file,
                    "sha256": _canonical_sha256(m),
                }
                if m_domain not in domain_tree:
                    domain_tree[m_domain] = {
                        "id": m_domain,
                        "title": m_domain,
                        "owner_role": m_domain,
                        "mission": "",
                        "domain_file": None,
                        "routing_rules": [],
                        "topics": [],
                        "methods": [],
                        "sha256": "",
                    }
                if mid not in domain_tree[m_domain]["methods"]:
                    domain_tree[m_domain]["methods"].append(mid)
                for old_id in _collect_alias_pairs(m, mid):
                    alias_map[old_id] = mid

    # 5. Reference notes (`refnotes.json` -> lvl="rn").
    refnotes_path = kb_data_dir / "refnotes.json"
    if refnotes_path.is_file():
        rdata = _read_json(refnotes_path)
        rlist = (
            rdata
            if isinstance(rdata, list)
            else (rdata.get("refnotes", []) if isinstance(rdata, dict) else [])
        )
        for rn in rlist:
            if not isinstance(rn, dict):
                continue
            rn_id = str(rn.get("rn_id") or rn.get("id") or "").strip()
            if not rn_id:
                continue
            rn_topics = list(rn.get("topics") or [])
            rn_domain = rn_topics[0].split(".", 1)[0] if rn_topics else "refnotes"
            raw_objects[rn_id] = rn
            entries[rn_id] = {
                "id": rn_id,
                "lvl": "rn",
                "domain": rn_domain,
                "topic": rn_topics[0] if rn_topics else None,
                "topics": rn_topics,
                "title": str(rn.get("anchor") or rn_id),
                "summary": str(rn.get("summary") or ""),
                "requires_traits": list(rn.get("traits") or rn.get("requires_traits") or []),
                "kind": "refnote",
                "evidence_tier": "verified"
                if str(rn.get("status") or "").startswith("MEASURED")
                else "supported",
                "topic_file": "refnotes.json",
                "sha256": _canonical_sha256(rn),
            }
            for old_id in _collect_alias_pairs(rn, rn_id):
                alias_map[old_id] = rn_id

    # 6. Fallback/overlay from `index.json` (supports standalone test fixture `index.json` with
    #    explicit `alias_map` / `aliases` and inline `entries` / `methods` / `topics`).
    index_path = kb_data_dir / "index.json"
    if index_path.is_file():
        idx_data = _read_json(index_path)
        if isinstance(idx_data, dict):
            # Overlay explicit alias_map / aliases from index.json.
            for am_key in ("alias_map", "aliases"):
                am = idx_data.get(am_key)
                if isinstance(am, dict):
                    for old_id, target in am.items():
                        old_s, tgt_s = str(old_id).strip(), str(target).strip()
                        if old_s and tgt_s and old_s != tgt_s:
                            alias_map.setdefault(old_s, tgt_s)

            # If source directories didn't populate entries (standalone index fixture), ingest from index.json.
            if not entries:
                raw_entries = idx_data.get("entries")
                if isinstance(raw_entries, dict):
                    for eid, eobj in raw_entries.items():
                        if not isinstance(eobj, dict):
                            continue
                        cid = str(eobj.get("id") or eid)
                        dom = str(eobj.get("domain") or cid.split(".", 1)[0])
                        raw_objects[cid] = eobj
                        entries[cid] = {
                            "id": cid,
                            "lvl": str(eobj.get("lvl") or "L2"),
                            "domain": dom,
                            "topic": eobj.get("topic"),
                            "title": str(eobj.get("title") or cid),
                            "summary": str(eobj.get("summary") or ""),
                            "requires_traits": list(eobj.get("requires_traits") or []),
                            "kind": str(eobj.get("kind") or "established"),
                            "evidence_tier": str(eobj.get("evidence_tier") or "supported"),
                            "topic_file": str(eobj.get("topic_file") or "index.json"),
                            "sha256": str(eobj.get("sha256") or _canonical_sha256(eobj)),
                        }
                        for old_id in _collect_alias_pairs(eobj, cid):
                            alias_map[old_id] = cid
                        domain_tree.setdefault(
                            dom,
                            {
                                "id": dom,
                                "title": dom,
                                "owner_role": dom,
                                "mission": "",
                                "domain_file": None,
                                "routing_rules": [],
                                "topics": [],
                                "methods": [],
                                "sha256": "",
                            },
                        )
                        if cid not in domain_tree[dom]["methods"]:
                            domain_tree[dom]["methods"].append(cid)

                for list_key, default_lvl in (("topics", "L1"), ("methods", "L2")):
                    items = idx_data.get(list_key)
                    if isinstance(items, list):
                        for item in items:
                            if not isinstance(item, dict) or not item.get("id"):
                                continue
                            cid = str(item["id"])
                            dom = str(item.get("domain") or cid.split(".", 1)[0])
                            raw_objects[cid] = item
                            entries[cid] = {
                                "id": cid,
                                "lvl": str(item.get("lvl") or default_lvl),
                                "domain": dom,
                                "topic": item.get("topic")
                                or (cid if default_lvl == "L1" else None),
                                "title": str(item.get("title") or cid),
                                "summary": str(item.get("summary") or ""),
                                "requires_traits": list(item.get("requires_traits") or []),
                                "kind": str(item.get("kind") or "established"),
                                "evidence_tier": str(item.get("evidence_tier") or "supported"),
                                "topic_file": str(item.get("topic_file") or f"topics/{dom}.json"),
                                "sha256": str(item.get("sha256") or _canonical_sha256(item)),
                            }
                            for old_id in _collect_alias_pairs(item, cid):
                                alias_map[old_id] = cid
                            domain_tree.setdefault(
                                dom,
                                {
                                    "id": dom,
                                    "title": dom,
                                    "owner_role": dom,
                                    "mission": "",
                                    "domain_file": None,
                                    "routing_rules": [],
                                    "topics": [],
                                    "methods": [],
                                    "sha256": "",
                                },
                            )
                            bucket = "topics" if default_lvl == "L1" else "methods"
                            if cid not in domain_tree[dom][bucket]:
                                domain_tree[dom][bucket].append(cid)

    # Finalize domain sha256 for any synthesized domains.
    for did, dinfo in domain_tree.items():
        if not dinfo.get("sha256"):
            dinfo["sha256"] = _canonical_sha256(
                {"id": did, "topics": dinfo["topics"], "methods": dinfo["methods"]}
            )

    return entries, raw_objects, domain_tree, alias_map


def kb_index(kb_data_dir: Path, *, write: bool = False) -> dict[str, Any]:
    """Scan `kb/data/` and construct canonical entries, domain tree, and legacy `alias_map`."""
    data_dir = Path(kb_data_dir)
    entries, _raw_objects, domain_tree, alias_map = _scan_sources(data_dir)

    stats = {
        "domains": len(domain_tree),
        "principles": sum(1 for e in entries.values() if e["lvl"] == "P0"),
        "problems": sum(1 for e in entries.values() if e["lvl"] == "Q"),
        "topics": sum(1 for e in entries.values() if e["lvl"] == "L1"),
        "methods": sum(1 for e in entries.values() if e["lvl"] == "L2"),
        "refnotes": sum(1 for e in entries.values() if e["lvl"] == "rn"),
        "total_entries": len(entries),
        "aliases": len(alias_map),
    }

    payload: dict[str, Any] = {
        "schema_version": "rsi.kb_index.v2",
        "version": 2,
        "generated_at": datetime.now(UTC).isoformat(),
        "entries": entries,
        "domain_tree": domain_tree,
        "alias_map": dict(sorted(alias_map.items())),
        "stats": stats,
    }

    if write:
        _atomic_write_json(data_dir / "index.json", payload)

    return payload


def _resolve_alias_chain(target_id: str, alias_map: dict[str, str]) -> tuple[str, str | None]:
    cur = target_id.strip()
    visited: set[str] = set()
    while cur in alias_map:
        if cur in visited:
            raise ValueError(f"Alias cycle detected while resolving {target_id!r}")
        visited.add(cur)
        nxt = alias_map[cur]
        if nxt == cur:
            break
        cur = nxt
    aliased_from = target_id.strip() if cur != target_id.strip() else None
    return cur, aliased_from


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
        raise ValueError(f"Invalid lvl {lvl!r}; expected one of {_VALID_LEVELS}")
    if limit is not None and limit <= 0:
        raise ValueError(f"limit must be positive when provided, got {limit!r}")

    idx = kb_index(Path(kb_data_dir), write=False)
    entries: dict[str, dict[str, Any]] = idx["entries"]
    alias_map: dict[str, str] = idx["alias_map"]

    # Reverse map canonical_id -> list of legacy aliases for search matching.
    rev_aliases: dict[str, list[str]] = {}
    for old_id, canonical_id in alias_map.items():
        rev_aliases.setdefault(canonical_id, []).append(old_id)

    dom_filter = domain.strip().lower() if isinstance(domain, str) and domain.strip() else None
    q_clean = query.strip().lower() if isinstance(query, str) and query.strip() else None
    q_tokens = [tok for tok in re.split(r"[\s,]+", q_clean) if tok] if q_clean else []

    scored: list[tuple[int, int, str, dict[str, Any]]] = []
    for eid, entry in entries.items():
        if lvl is not None and entry.get("lvl") != lvl:
            continue

        if dom_filter is not None:
            e_dom = str(entry.get("domain") or "").lower()
            e_topics = [str(t).lower() for t in (entry.get("topics") or [])]
            if e_dom != dom_filter and not any(t.startswith(f"{dom_filter}.") for t in e_topics):
                continue

        score = 0
        if q_clean:
            eid_low = eid.lower()
            title_low = str(entry.get("title") or "").lower()
            sum_low = str(entry.get("summary") or "").lower()
            traits_low = " ".join(str(t).lower() for t in (entry.get("requires_traits") or []))
            aliases_low = " ".join(a.lower() for a in rev_aliases.get(eid, []))

            if eid_low == q_clean or q_clean in [a.lower() for a in rev_aliases.get(eid, [])]:
                score += 100
            elif q_clean in eid_low:
                score += 35
            if q_clean in title_low:
                score += 25
            if q_clean in sum_low or q_clean in traits_low or q_clean in aliases_low:
                score += 15

            matched_tokens = 0
            for tok in q_tokens:
                tok_hit = False
                if tok in eid_low:
                    score += 15
                    tok_hit = True
                if tok in title_low:
                    score += 10
                    tok_hit = True
                if tok in sum_low or tok in traits_low or tok in aliases_low:
                    score += 5
                    tok_hit = True
                if tok_hit:
                    matched_tokens += 1
            if len(q_tokens) > 1 and matched_tokens == len(q_tokens):
                score += 20

            if score == 0:
                continue

        result_item = {
            "id": eid,
            "domain": entry.get("domain"),
            "lvl": entry.get("lvl"),
            "title": entry.get("title"),
            "requires_traits": list(entry.get("requires_traits") or []),
            "summary": entry.get("summary"),
            "topic_file": entry.get("topic_file"),
            "sha256": entry.get("sha256"),
        }
        scored.append((-score, _LVL_ORDER.get(str(entry.get("lvl")), 99), eid, result_item))

    scored.sort(key=lambda t: (t[0], t[1], t[2]))
    results = [item for _, _, _, item in scored]
    if limit is not None:
        return results[:limit]
    return results


def _traits_match_score(requires_traits: list[str], input_set: set[str]) -> tuple[bool, int]:
    """Evaluate namespace-grouped trait eligibility (OR within same prefix, AND across prefixes)."""
    if not requires_traits:
        return False, 0

    grouped: dict[str, list[str]] = {}
    bare: list[str] = []
    for raw_t in requires_traits:
        t = str(raw_t).strip().lower()
        if not t:
            continue
        if ":" in t:
            ns = t.split(":", 1)[0]
            grouped.setdefault(ns, []).append(t)
        else:
            bare.append(t)

    matched_dims = 0
    for vals in grouped.values():
        if any(v in input_set for v in vals):
            matched_dims += 1
        else:
            return False, 0

    for bt in bare:
        if bt in input_set:
            matched_dims += 1
        else:
            return False, 0

    return matched_dims > 0, matched_dims


def kb_route(kb_data_dir: Path, traits: list[str] | str) -> dict[str, Any]:
    """Route environment/model/bottleneck traits to relevant domain topic files and KB entry IDs."""
    if isinstance(traits, str):
        trait_list = [t.strip().lower() for t in traits.split(",") if t.strip()]
    else:
        trait_list = [str(t).strip().lower() for t in traits if str(t).strip()]
    input_set = set(trait_list)

    idx = kb_index(Path(kb_data_dir), write=False)
    entries: dict[str, dict[str, Any]] = idx["entries"]
    domain_tree: dict[str, dict[str, Any]] = idx["domain_tree"]
    alias_map: dict[str, str] = idx["alias_map"]

    # 1. Evaluate domain routing rules.
    boosted_topics: set[str] = set()
    boosted_methods: set[str] = set()
    matched_rules: list[dict[str, Any]] = []

    for did, dinfo in domain_tree.items():
        for rule in dinfo.get("routing_rules", []) or []:
            if not isinstance(rule, dict):
                continue
            t_all = [
                str(x).strip().lower() for x in (rule.get("traits_all") or []) if str(x).strip()
            ]
            t_any = [
                str(x).strip().lower() for x in (rule.get("traits_any") or []) if str(x).strip()
            ]
            if not t_all and not t_any:
                continue
            if t_all and not all(t in input_set for t in t_all):
                continue
            if t_any and not any(t in input_set for t in t_any):
                continue
            then_topics = [str(x) for x in (rule.get("then_topics") or [])]
            first_methods = [
                _resolve_alias_chain(str(x), alias_map)[0]
                for x in (rule.get("first_methods") or [])
            ]
            boosted_topics.update(then_topics)
            boosted_methods.update(first_methods)
            matched_rules.append(
                {
                    "domain": did,
                    "when": rule.get("when"),
                    "then_topics": then_topics,
                    "first_methods": first_methods,
                }
            )

    # 2. Match entries by `requires_traits` + domain rule boosts (no 1-3 cap).
    ranked: list[tuple[int, int, str, dict[str, Any]]] = []
    for eid, entry in entries.items():
        if entry.get("lvl") not in {"L1", "L2"}:
            continue
        req_traits = list(entry.get("requires_traits") or [])
        eligible, matched_dims = _traits_match_score(req_traits, input_set)
        in_first = eid in boosted_methods
        in_topic = str(entry.get("topic") or "") in boosted_topics

        if not eligible and not in_first:
            continue

        score = matched_dims * 10
        if in_first:
            score += 30
        if in_topic:
            score += 10
        tier_rank = _EVIDENCE_TIER_RANK.get(str(entry.get("evidence_tier") or ""), 0)
        ranked.append((-score, -tier_rank, eid, entry))

    ranked.sort(key=lambda t: (t[0], t[1], t[2]))

    matched_domains: list[str] = []
    topic_files: list[str] = []
    entry_ids: list[str] = []
    seen_domains: set[str] = set()
    seen_files: set[str] = set()

    for _, _, eid, entry in ranked:
        entry_ids.append(eid)
        dom = str(entry.get("domain") or "")
        if dom and dom not in seen_domains:
            seen_domains.add(dom)
            matched_domains.append(dom)
        tf = str(entry.get("topic_file") or "")
        if tf and tf not in seen_files:
            seen_files.add(tf)
            topic_files.append(tf)

    return {
        "matched_domains": matched_domains,
        "topic_files": topic_files,
        "entry_ids": entry_ids,
        "matched_rules": matched_rules,
    }


def _format_domain_tree(dinfo: dict[str, Any], entries: dict[str, dict[str, Any]]) -> str:
    lines = [
        f"# Domain: {dinfo['id']} ({dinfo['title']})",
        f"owner_role: {dinfo.get('owner_role', '')}",
    ]
    if dinfo.get("domain_file"):
        lines.append(f"domain_file: {dinfo['domain_file']}")
    if dinfo.get("mission"):
        lines.append(f"mission: {dinfo['mission']}")
    lines.append("")
    lines.append("## Topics & Methods")
    for tid in dinfo.get("topics", []):
        t_entry = entries.get(tid, {})
        lines.append(f"- [{tid}] {t_entry.get('title', tid)} ({t_entry.get('topic_file', '')})")
        if t_entry.get("summary"):
            lines.append(f"  summary: {t_entry['summary']}")
        for mid in dinfo.get("methods", []):
            m_entry = entries.get(mid, {})
            if m_entry.get("topic") == tid:
                lines.append(f"  - {mid}: {m_entry.get('title', mid)}")
    # Include any methods without a listed topic.
    listed_topics = set(dinfo.get("topics", []))
    orphan_methods = [
        mid
        for mid in dinfo.get("methods", [])
        if entries.get(mid, {}).get("topic") not in listed_topics
    ]
    if orphan_methods:
        lines.append("## Methods")
        for mid in orphan_methods:
            m_entry = entries.get(mid, {})
            lines.append(f"- {mid}: {m_entry.get('title', mid)}")
    return "\n".join(lines) + "\n"


def _format_entry_content(canonical_id: str, entry: dict[str, Any], raw_obj: Any) -> str:
    return json.dumps(
        {
            "id": canonical_id,
            "lvl": entry.get("lvl"),
            "domain": entry.get("domain"),
            "topic_file": entry.get("topic_file"),
            "sha256": entry.get("sha256"),
            "data": raw_obj,
        },
        ensure_ascii=False,
        indent=2,
        sort_keys=True,
    )


def kb_show(
    kb_data_dir: Path,
    target_id: str,
    *,
    page: int = 1,
    page_size_chars: int = 4000,
) -> dict[str, Any]:
    """Show a KB entry (resolving legacy aliases) or a full domain tree with pagination."""
    if page < 1:
        raise ValueError(f"page must be >= 1, got {page}")
    if page_size_chars <= 0:
        raise ValueError(f"page_size_chars must be > 0, got {page_size_chars}")
    if not isinstance(target_id, str) or not target_id.strip():
        raise KeyError("Empty target_id")

    data_dir = Path(kb_data_dir)
    entries, raw_objects, domain_tree, alias_map = _scan_sources(data_dir)
    canonical_id, aliased_from = _resolve_alias_chain(target_id, alias_map)

    if canonical_id in domain_tree and canonical_id not in entries:
        dinfo = domain_tree[canonical_id]
        full_content = _format_domain_tree(dinfo, entries)
        content_sha = dinfo["sha256"]
        kind = "domain_tree"
    elif canonical_id in entries:
        entry = entries[canonical_id]
        raw_obj = raw_objects.get(canonical_id, entry)
        full_content = _format_entry_content(canonical_id, entry, raw_obj)
        content_sha = str(entry["sha256"])
        kind = "entry"
    elif canonical_id in domain_tree:
        dinfo = domain_tree[canonical_id]
        full_content = _format_domain_tree(dinfo, entries)
        content_sha = dinfo["sha256"]
        kind = "domain_tree"
    else:
        raise KeyError(f"KB entry or domain not found: {target_id!r}")

    total_pages = max(1, math.ceil(len(full_content) / page_size_chars))
    start = (page - 1) * page_size_chars
    end = start + page_size_chars
    page_content = full_content[start:end] if start < len(full_content) else ""

    return {
        "canonical_id": canonical_id,
        "aliased_from": aliased_from,
        "kind": kind,
        "page": page,
        "total_pages": total_pages,
        "content": page_content,
        "sha256": content_sha,
    }


def resolve_entry(
    entry_or_dir: str | Path,
    target_id: str | Path | None = None,
    *,
    kb_data_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Convenience resolver mapping canonical or legacy KB IDs to canonical content & sha256.

    Supports both `resolve_entry(entry_id, kb_data_dir=...)` and `resolve_entry(kb_data_dir, entry_id)`.
    """
    if target_id is None:
        resolved_id = str(entry_or_dir)
        data_dir = Path(kb_data_dir) if kb_data_dir is not None else DEFAULT_KB_DATA_DIR
    else:
        first_path = Path(entry_or_dir)
        second_path = Path(target_id)
        if isinstance(entry_or_dir, Path) or (first_path.exists() and first_path.is_dir()):
            data_dir = first_path
            resolved_id = str(target_id)
        elif isinstance(target_id, Path) or (second_path.exists() and second_path.is_dir()):
            resolved_id = str(entry_or_dir)
            data_dir = second_path
        else:
            resolved_id = str(entry_or_dir)
            data_dir = Path(kb_data_dir) if kb_data_dir is not None else Path(target_id)

    entries, raw_objects, domain_tree, alias_map = _scan_sources(data_dir)
    canonical_id, aliased_from = _resolve_alias_chain(resolved_id, alias_map)

    if canonical_id in entries:
        entry = entries[canonical_id]
        raw_obj = raw_objects.get(canonical_id, entry)
        return {
            "canonical_id": canonical_id,
            "aliased_from": aliased_from,
            "kind": "entry",
            "lvl": entry.get("lvl"),
            "domain": entry.get("domain"),
            "title": entry.get("title"),
            "summary": entry.get("summary"),
            "topic_file": entry.get("topic_file"),
            "sha256": entry["sha256"],
            "content": _format_entry_content(canonical_id, entry, raw_obj),
            "entry": raw_obj,
        }

    if canonical_id in domain_tree:
        dinfo = domain_tree[canonical_id]
        return {
            "canonical_id": canonical_id,
            "aliased_from": aliased_from,
            "kind": "domain_tree",
            "lvl": "L0",
            "domain": canonical_id,
            "title": dinfo["title"],
            "summary": dinfo.get("mission", ""),
            "topic_file": dinfo.get("domain_file"),
            "sha256": dinfo["sha256"],
            "content": _format_domain_tree(dinfo, entries),
            "entry": dinfo,
        }

    raise KeyError(f"KB entry not found: {resolved_id!r}")


def _has_method_evidence(method_obj: dict[str, Any]) -> bool:
    for key in (
        "refnotes",
        "implementations",
        "gain_sources",
        "gain_estimate",
        "validation_plan",
        "evidence",
    ):
        val = method_obj.get(key)
        if isinstance(val, list) and len(val) > 0:
            return True
        if isinstance(val, dict) and len(val) > 0:
            return True
        if isinstance(val, str) and val.strip():
            return True
    return False


def _scan_text_privacy_and_logs(rel_path: str, text: str) -> list[str]:
    errs: list[str] = []
    if _PRIVATE_IPV4_RE.search(text):
        errs.append(f"{rel_path}: private IPv4 address leaked")
    if _PERSONAL_PATH_RE.search(text):
        errs.append(f"{rel_path}: personal home directory path leaked")
    if _CREDENTIAL_RE.search(text):
        errs.append(f"{rel_path}: sensitive credential/private key pattern leaked")
    if len(_LOG_TIMESTAMP_RE.findall(text)) >= 5:
        errs.append(f"{rel_path}: raw timestamped log dump detected (>=5 lines)")
    if "Traceback (most recent call last):" in text:
        errs.append(f"{rel_path}: raw Python traceback dump detected")
    return errs


def kb_lint(kb_data_dir: Path) -> tuple[bool, list[str]]:
    """Validate KB ID uniqueness, acyclic alias_map, method traits/evidence, and privacy."""
    data_dir = Path(kb_data_dir)
    errors: list[str] = []

    if not data_dir.is_dir():
        return False, [f"KB data directory does not exist: {data_dir}"]

    canonical_ids: set[str] = set()
    alias_sources: list[tuple[str, str, str]] = []  # (alias, target, source_file)
    known_refnotes: set[str] = set()

    # Load refnotes if present.
    refnotes_path = data_dir / "refnotes.json"
    if refnotes_path.is_file():
        try:
            raw_text = refnotes_path.read_text(encoding="utf-8")
            errors.extend(_scan_text_privacy_and_logs("refnotes.json", raw_text))
            rdata = json.loads(raw_text)
            rlist = rdata if isinstance(rdata, list) else rdata.get("refnotes", [])
            for rn in rlist:
                if not isinstance(rn, dict):
                    continue
                rn_id = str(rn.get("rn_id") or rn.get("id") or "").strip()
                if not rn_id:
                    errors.append("refnotes.json: entry missing rn_id")
                    continue
                if rn_id in canonical_ids:
                    errors.append(f"refnotes.json: duplicate ID {rn_id!r}")
                canonical_ids.add(rn_id)
                known_refnotes.add(rn_id)
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"refnotes.json: failed to parse ({exc})")

    # Check principles.json.
    principles_path = data_dir / "principles.json"
    if principles_path.is_file():
        try:
            raw_text = principles_path.read_text(encoding="utf-8")
            errors.extend(_scan_text_privacy_and_logs("principles.json", raw_text))
            pdata = json.loads(raw_text)
            plist = pdata.get("principles", []) if isinstance(pdata, dict) else pdata
            if not isinstance(plist, list):
                errors.append("principles.json: expected list under 'principles'")
            else:
                for p in plist:
                    if not isinstance(p, dict) or not p.get("id"):
                        errors.append("principles.json: principle missing id")
                        continue
                    pid = str(p["id"])
                    if pid in canonical_ids:
                        errors.append(f"principles.json: duplicate ID {pid!r}")
                    canonical_ids.add(pid)
                    for old in _collect_alias_pairs(p, pid):
                        alias_sources.append((old, pid, "principles.json"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"principles.json: failed to parse ({exc})")

    # Check domains/*.json.
    domains_dir = data_dir / "domains"
    if domains_dir.is_dir():
        for df in sorted(domains_dir.glob("*.json")):
            rel = f"domains/{df.name}"
            try:
                raw_text = df.read_text(encoding="utf-8")
                errors.extend(_scan_text_privacy_and_logs(rel, raw_text))
                ddata = json.loads(raw_text)
                if not isinstance(ddata, dict) or not ddata.get("id"):
                    errors.append(f"{rel}: domain missing id")
            except (OSError, json.JSONDecodeError) as exc:
                errors.append(f"{rel}: failed to parse ({exc})")

    # Check topics/*.json.
    topics_dir = data_dir / "topics"
    if topics_dir.is_dir():
        for tf in sorted(topics_dir.glob("*.json")):
            rel = f"topics/{tf.name}"
            try:
                raw_text = tf.read_text(encoding="utf-8")
                errors.extend(_scan_text_privacy_and_logs(rel, raw_text))
                tdata = json.loads(raw_text)
            except (OSError, json.JSONDecodeError) as exc:
                errors.append(f"{rel}: failed to parse ({exc})")
                continue

            if not isinstance(tdata, dict):
                errors.append(f"{rel}: topic file must be a JSON object")
                continue

            tid = str(tdata.get("id") or tf.stem)
            if tid in canonical_ids:
                errors.append(f"{rel}: duplicate topic ID {tid!r}")
            canonical_ids.add(tid)
            for old in _collect_alias_pairs(tdata, tid):
                alias_sources.append((old, tid, rel))

            methods = tdata.get("methods")
            if not isinstance(methods, list):
                methods = tdata.get("entries") if isinstance(tdata.get("entries"), list) else []

            for m in methods:
                if not isinstance(m, dict):
                    errors.append(f"{rel}: method entry must be an object")
                    continue
                mid = str(m.get("id") or "").strip()
                if not mid:
                    errors.append(f"{rel}: method missing 'id'")
                    continue
                if mid in canonical_ids:
                    errors.append(f"{rel}: duplicate method ID {mid!r}")
                canonical_ids.add(mid)

                if not str(m.get("title") or "").strip():
                    errors.append(f"{rel} ({mid}): missing title")
                if not str(m.get("summary") or "").strip():
                    errors.append(f"{rel} ({mid}): missing summary")

                rt = m.get("requires_traits")
                if not isinstance(rt, list) or not any(
                    isinstance(x, str) and x.strip() for x in rt
                ):
                    errors.append(f"{rel} ({mid}): requires_traits must be a non-empty list")

                if not _has_method_evidence(m):
                    errors.append(
                        f"{rel} ({mid}): missing statistical, implementation, or validation evidence"
                    )

                if known_refnotes:
                    for rn_ref in m.get("refnotes") or []:
                        if str(rn_ref) not in known_refnotes:
                            errors.append(f"{rel} ({mid}): dangling refnote reference {rn_ref!r}")

                for old in _collect_alias_pairs(m, mid):
                    alias_sources.append((old, mid, rel))

    # Check index.json (including standalone index fixtures).
    index_path = data_dir / "index.json"
    if index_path.is_file():
        try:
            raw_text = index_path.read_text(encoding="utf-8")
            errors.extend(_scan_text_privacy_and_logs("index.json", raw_text))
            idx_data = json.loads(raw_text)
            if isinstance(idx_data, dict):
                if not canonical_ids:
                    raw_entries = idx_data.get("entries")
                    if isinstance(raw_entries, dict):
                        for eid, eobj in raw_entries.items():
                            cid = str(eobj.get("id") or eid) if isinstance(eobj, dict) else str(eid)
                            canonical_ids.add(cid)
                            if isinstance(eobj, dict):
                                for old in _collect_alias_pairs(eobj, cid):
                                    alias_sources.append((old, cid, "index.json"))
                    for lk in ("topics", "methods"):
                        items = idx_data.get(lk)
                        if isinstance(items, list):
                            for item in items:
                                if isinstance(item, dict) and item.get("id"):
                                    cid = str(item["id"])
                                    canonical_ids.add(cid)
                                    for old in _collect_alias_pairs(item, cid):
                                        alias_sources.append((old, cid, "index.json"))
                for am_key in ("alias_map", "aliases"):
                    am = idx_data.get(am_key)
                    if isinstance(am, dict):
                        for old_id, target in am.items():
                            old_s, tgt_s = str(old_id).strip(), str(target).strip()
                            if old_s == tgt_s:
                                errors.append(
                                    f"index.json: self-cycle alias {old_s!r} -> {tgt_s!r}"
                                )
                            else:
                                alias_sources.append((old_s, tgt_s, "index.json"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"index.json: failed to parse ({exc})")

    # Validate alias_map uniqueness, conflict with canonical IDs, target existence, and acyclicity.
    alias_map: dict[str, str] = {}
    for old_id, target, src in alias_sources:
        if old_id in canonical_ids:
            errors.append(f"{src}: alias {old_id!r} conflicts with canonical ID")
        if old_id in alias_map and alias_map[old_id] != target:
            errors.append(
                f"{src}: conflicting alias {old_id!r} -> {target!r} (already -> {alias_map[old_id]!r})"
            )
        alias_map[old_id] = target

    for old_id in sorted(alias_map):
        cur = old_id
        visited: set[str] = set()
        while cur in alias_map:
            if cur in visited:
                errors.append(f"alias cycle detected involving {old_id!r}")
                break
            visited.add(cur)
            cur = alias_map[cur]
        else:
            if cur not in canonical_ids:
                errors.append(f"dangling alias {old_id!r} -> missing target {cur!r}")

    return len(errors) == 0, errors
