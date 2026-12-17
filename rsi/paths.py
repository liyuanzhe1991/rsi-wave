"""Canonical path resolution, sandbox boundary checks, and external seal paths."""

from __future__ import annotations

import contextlib
import os
import re
import stat
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any, NoReturn

from rsi.contracts import G04_PATH_BOUNDS_OR_SYMLINK, GateError, validate_task_id

DEFAULT_SEAL_ROOT = Path.home() / ".config" / "devin" / "rsi_seals"
_G04, _OV_PREF = G04_PATH_BOUNDS_OR_SYMLINK, "devin-overflows-"
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _g04(msg: str, **data: Any) -> NoReturn:
    raise GateError(_G04, msg, data=data or None)


def _res(p: str | Path) -> Path:
    return Path(p).expanduser().resolve(strict=False)


def dedup_paths(paths: Iterable[Path]) -> list[Path]:
    out: list[Path] = []
    seen: set[Path] = set()
    for p in paths:
        rp = p.resolve()
        if rp not in seen:
            seen.add(rp)
            out.append(p)
    return out


def task_worktree(case_dir: Path, task_id: str) -> Path:
    return case_dir / f"wt_{validate_task_id(task_id)}"


def attempt_key(round_id: int, attempt_id: int) -> str:
    return f"r{round_id}_a{attempt_id}"


def attempt_dir(case_dir: Path, round_id: int, attempt_id: int) -> Path:
    return case_dir / "rounds" / f"r{round_id}" / f"attempt_{attempt_id}"


def attempt_ids(directory: Path) -> tuple[int, int] | None:
    """Only a canonical rN/attempt_M path can identify a frozen attempt."""
    match = re.fullmatch(
        r"r([1-9]\d*)/attempt_([1-9]\d*)", f"{directory.parent.name}/{directory.name}"
    )
    return (int(match[1]), int(match[2])) if match else None


def prior_attempts(case_dir: Path, round_id: int, attempt_id: int) -> list[tuple[int, int, Path]]:
    root = case_dir / "rounds"
    if root.is_symlink() or not root.is_dir():
        return []
    found = []
    for rnd in root.glob("r*"):
        if rnd.is_symlink() or not rnd.is_dir():
            continue
        for directory in rnd.glob("attempt_*"):
            ids = attempt_ids(directory)
            if (
                ids
                and ids < (round_id, attempt_id)
                and not directory.is_symlink()
                and directory.is_dir()
            ):
                found.append((*ids, directory))
    return sorted(found)


def _find_overflow_root(path: Path) -> Path | None:
    exp = Path(os.path.expanduser(str(path)))
    if not exp.is_absolute():
        return None
    res = exp.resolve(strict=False)
    cands = (Path(tempfile.gettempdir()), Path("/tmp"), Path("/var/tmp"))
    temps = tuple(dict.fromkeys(v for c in cands for v in (c, c.resolve(strict=False))))
    if not any(res.is_relative_to(tr) for tr in temps):
        return None
    for i, part in enumerate(res.parts):
        if part.startswith(_OV_PREF) and len(part) > len(_OV_PREF):
            root = Path(*res.parts[: i + 1])
            if any(root != tr and root.is_relative_to(tr) for tr in temps):
                return root
    return None


def is_readonly_overflow_path(raw: str | Path) -> bool:
    """Return True if *raw* targets a temporary ``devin-overflows-*`` directory."""
    try:
        s = os.fspath(raw)
    except TypeError:
        return False
    return bool(s) and "\x00" not in s and _find_overflow_root(Path(s)) is not None


def _walk_checked(anchor: Path, parts: tuple[str, ...], roots: tuple[Path, ...]) -> Path:
    cur = anchor
    for part in parts:
        if part in ("", "."):
            continue
        if part == "..":
            par = cur.parent
            if not par.is_relative_to(anchor) or not any(par.is_relative_to(r) for r in roots):
                _g04(f"Path traversal ('..') escapes {anchor}", anchor=str(anchor))
            cur = par
            continue
        cand = cur / part
        try:
            st = os.lstat(cand)
        except (FileNotFoundError, NotADirectoryError):
            cur = cand
            continue
        except OSError as exc:
            raise GateError(_G04, f"Unable to lstat {cand}: {exc}") from exc
        if stat.S_ISLNK(st.st_mode):
            try:
                tgt = cand.resolve(strict=False)
            except OSError as exc:
                raise GateError(_G04, f"Symlink resolution failed for {cand}: {exc}") from exc
            if not any(tgt.is_relative_to(r) for r in roots):
                _g04(f"Symlink {cand} escapes -> {tgt}", symlink=str(cand), target=str(tgt))
            cur = tgt
        else:
            disk = part
            with contextlib.suppress(OSError):
                if part not in (ents := os.listdir(cur)):
                    disk = next((e for e in ents if e.casefold() == part.casefold()), part)
            cur = cur / disk
    if not any((res := cur.resolve(strict=False)).is_relative_to(r) for r in roots):
        _g04(f"Resolved path {res} is outside allowed roots", resolved=str(res))
    return res


def _fold_prefixes(
    parts: tuple[str, ...], prefs: tuple[tuple[str, ...], ...]
) -> tuple[tuple[str, ...], bool]:
    folded, rem = False, parts
    cf = [(len(p), tuple(c.casefold() for c in p)) for p in prefs if p]
    while rem:
        for n, pcf in cf:
            if len(rem) >= n and tuple(c.casefold() for c in rem[:n]) == pcf:
                rem, folded = rem[n:], True
                break
        else:
            break
    return rem, folded


def _match_anchor(
    raw_p: Path, bases: list[tuple[Path, Path]]
) -> tuple[Path, tuple[str, ...]] | None:
    for rb, real_b in bases:
        for b in (rb, real_b):
            if raw_p.is_relative_to(b):
                return real_b, raw_p.relative_to(b).parts
    for _, real_b in bases:
        for k in range(1, len(raw_p.parts) + 1):
            try:
                if Path(*raw_p.parts[:k]).resolve(strict=False) == real_b:
                    return real_b, raw_p.parts[k:]
            except OSError:
                break
    return None


def resolve_case_path(
    case_dir: Path,
    repo_root: Path,
    raw: str | Path,
    *,
    must_exist: bool = True,
    expect_dir: bool = False,
    allow_readonly_overflow: bool = False,
) -> Path:
    """Resolve and validate a path against *case_dir* and *repo_root* (raises G04)."""
    if not isinstance(raw, (str, Path)):
        _g04(f"Path must be str or Path, got {type(raw).__name__}")
    if not (raw_s := os.fspath(raw)) or not raw_s.strip() or "\x00" in raw_s:
        _g04("Empty or NUL-containing path is forbidden")
    c_raw, r_raw = Path(case_dir).expanduser(), Path(repo_root).expanduser()
    c_real, r_real = c_raw.resolve(strict=False), r_raw.resolve(strict=False)
    roots = (c_real, r_real)
    prefs: list[tuple[str, ...]] = []
    if c_real.is_relative_to(r_real) and c_real != r_real:
        prefs.append(c_real.relative_to(r_real).parts)
    if c_real.name and ("cases", c_real.name) not in prefs:
        prefs.append(("cases", c_real.name))
    raw_p, pc = Path(os.path.expanduser(raw_s)), tuple(prefs)

    if raw_p.is_absolute():
        if matched := _match_anchor(raw_p, [(c_raw, c_real), (r_raw, r_real)]):
            anchor, parts = matched
            folded, was_f = _fold_prefixes(parts, pc)
            if anchor == c_real or was_f:
                anchor, parts = c_real, folded
            res = _walk_checked(anchor, parts, roots)
        elif allow_readonly_overflow and (ov := _find_overflow_root(raw_p)):
            if (ov_m := _match_anchor(raw_p, [(ov, ov)])) is None:
                _g04(f"Failed to anchor overflow path: {raw_s}")
            res = _walk_checked(ov, ov_m[1], (ov,))
        else:
            _g04(f"Absolute path outside allowed roots: {raw_s}")
    else:
        parts = raw_p.parts
        folded, was_f = _fold_prefixes(parts, pc)
        if was_f:
            res = _walk_checked(c_real, folded, roots)
        else:
            if parts and parts[0] == "..":
                _g04(f"Relative traversal outside case root is forbidden: {raw_s}")
            c_ex = os.path.lexists(c_real.joinpath(*parts) if parts else c_real)
            r_in = os.path.lexists(r_real.joinpath(*parts) if parts else r_real)
            r_dir = bool(parts) and (r_real / parts[0]).is_dir()
            r_ex = r_in or (r_dir and not os.path.lexists(c_real / parts[0]))
            res = _walk_checked(r_real if (not c_ex and parts and r_ex) else c_real, parts, roots)

    if must_exist and not res.exists():
        _g04(f"Resolved path does not exist: {res}", path=str(res))
    if expect_dir and res.exists() and not res.is_dir():
        _g04(f"Expected directory but found non-directory: {res}", path=str(res))
    return res


def get_seal_dir(
    seal_root: Path, case_instance_id: str, *, create: bool = False, repo_root: Path | None = None
) -> Path:
    """Return external HMAC seal directory ``<seal_root>/<case_instance_id>``."""
    cid, sr_s = case_instance_id, os.fspath(seal_root)
    if not isinstance(cid, str) or "\x00" in cid or ".." in cid or not _SAFE_ID_RE.fullmatch(cid):
        _g04(f"Invalid case_instance_id: {cid!r}")
    if not sr_s or "\x00" in sr_s or (sr_raw := Path(sr_s).expanduser()).is_symlink():
        _g04(f"Invalid or symlink seal_root: {seal_root}")
    sr_real = sr_raw.resolve(strict=False)
    if repo_root and sr_real.is_relative_to(_res(repo_root)):
        _g04(f"seal_root {sr_real} must reside outside repo_root {repo_root}")
    target = sr_real / cid
    if target.parent != sr_real or not target.is_relative_to(sr_real) or target.is_symlink():
        _g04(f"Invalid seal directory: {target}")
    if create:
        sr_real.mkdir(parents=True, exist_ok=True)
        target.mkdir(mode=0o700, parents=False, exist_ok=True)
        os.chmod(target, 0o700)
        if target.is_symlink() or not target.is_dir():
            _g04(f"Invalid seal directory after creation: {target}")
    return target
