"""Canonical path resolution, sandbox boundary checks, and external seal paths.

Zero hardware, model, engine, or hostname hardcoding. All boundary, traversal,
and symlink violations raise ``GateError(G04_PATH_BOUNDS_OR_SYMLINK, ...)``.
"""

from __future__ import annotations

import os
import re
import stat
import tempfile
from pathlib import Path

from rsi.contracts import G04_PATH_BOUNDS_OR_SYMLINK, GateError

DEFAULT_SEAL_ROOT = Path.home() / ".config" / "devin" / "rsi_seals"
_OVERFLOW_PREFIX = "devin-overflows-"
_SAFE_INSTANCE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _temp_roots() -> tuple[Path, ...]:
    candidates = [
        Path(tempfile.gettempdir()),
        Path("/tmp"),
        Path("/var/tmp"),
    ]
    roots: list[Path] = []
    seen: set[Path] = set()
    for cand in candidates:
        for variant in (cand, cand.resolve(strict=False)):
            if variant not in seen:
                seen.add(variant)
                roots.append(variant)
    return tuple(roots)


def _find_overflow_root(path: Path) -> Path | None:
    """Return the resolved ``devin-overflows-*`` directory root if *path* is inside one."""
    expanded = Path(os.path.expanduser(str(path)))
    if not expanded.is_absolute():
        return None
    resolved = expanded.resolve(strict=False)
    temp_roots = _temp_roots()

    in_temp = False
    for troot in temp_roots:
        if resolved.is_relative_to(troot):
            in_temp = True
            break
    if not in_temp:
        return None

    parts = resolved.parts
    for idx in range(len(parts)):
        part = parts[idx]
        if part.startswith(_OVERFLOW_PREFIX) and len(part) > len(_OVERFLOW_PREFIX):
            root = Path(*parts[: idx + 1])
            for troot in temp_roots:
                if root != troot and root.is_relative_to(troot):
                    return root
    return None


def is_readonly_overflow_path(raw: str | Path) -> bool:
    """Return True if *raw* targets a temporary ``devin-overflows-*`` directory."""
    try:
        raw_str = os.fspath(raw)
    except TypeError:
        return False
    if not raw_str or "\x00" in raw_str:
        return False
    return _find_overflow_root(Path(raw_str)) is not None


def _exact_disk_name(parent: Path, name: str) -> str:
    """Resolve true on-disk casing on case-insensitive filesystems."""
    try:
        entries = os.listdir(parent)
    except OSError:
        return name
    if name in entries:
        return name
    folded = name.casefold()
    for entry in entries:
        if entry.casefold() == folded:
            return entry
    return name


def _is_within_any(path: Path, allowed_roots: tuple[Path, ...]) -> bool:
    return any(path.is_relative_to(root) for root in allowed_roots)


def _walk_components_checked(
    anchor: Path,
    parts: tuple[str, ...],
    allowed_roots: tuple[Path, ...],
    *,
    strict_anchor_bound: bool = True,
) -> Path:
    """Walk path components from *anchor*, verifying ``lstat`` symlinks and ``..`` bounds."""
    current = anchor
    for part in parts:
        if part in ("", "."):
            continue
        if part == "..":
            parent = current.parent
            if strict_anchor_bound and not parent.is_relative_to(anchor):
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Path traversal ('..') escapes boundary {anchor}",
                    data={"anchor": str(anchor)},
                )
            if not _is_within_any(parent, allowed_roots):
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Path traversal ('..') escapes allowed roots: {parent}",
                    data={"anchor": str(anchor)},
                )
            current = parent
            continue

        candidate = current / part
        try:
            st = os.lstat(candidate)
        except FileNotFoundError:
            current = candidate
            continue
        except NotADirectoryError:
            current = candidate
            continue
        except OSError as exc:
            raise GateError(
                G04_PATH_BOUNDS_OR_SYMLINK,
                f"Unable to lstat path component {candidate}: {exc}",
            ) from exc

        if stat.S_ISLNK(st.st_mode):
            try:
                target_resolved = candidate.resolve(strict=False)
            except OSError as exc:
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Symlink resolution failed for {candidate}: {exc}",
                ) from exc
            if not _is_within_any(target_resolved, allowed_roots):
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Symlink {candidate} points outside allowed roots -> {target_resolved}",
                    data={"symlink": str(candidate), "target": str(target_resolved)},
                )
            current = target_resolved
        else:
            disk_name = _exact_disk_name(current, part)
            current = current / disk_name

    resolved = current.resolve(strict=False)
    if not _is_within_any(resolved, allowed_roots):
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Resolved path {resolved} is outside allowed roots",
            data={"resolved": str(resolved)},
        )
    return resolved


def _fold_case_prefixes(
    parts: tuple[str, ...],
    prefix_candidates: tuple[tuple[str, ...], ...],
) -> tuple[tuple[str, ...], bool]:
    """Strip one or more leading ``cases/<case_id>`` prefixes so equivalent forms align."""
    folded = False
    remaining = parts
    while remaining:
        matched = False
        for pref in prefix_candidates:
            plen = len(pref)
            if (
                plen > 0
                and len(remaining) >= plen
                and tuple(p.casefold() for p in remaining[:plen])
                == tuple(p.casefold() for p in pref)
            ):
                remaining = remaining[plen:]
                folded = True
                matched = True
                break
        if not matched:
            break
    return remaining, folded


def _match_absolute_anchor(
    raw_path: Path,
    bases: list[tuple[Path, Path]],
) -> tuple[Path, tuple[str, ...]] | None:
    """Match an absolute path against raw or OS-resolved base anchors without resolving leaves."""
    for raw_base, real_base in bases:
        for base in (raw_base, real_base):
            try:
                rel = raw_path.relative_to(base)
                return real_base, rel.parts
            except ValueError:
                pass

    raw_parts = raw_path.parts
    for _, real_base in bases:
        for k in range(1, len(raw_parts) + 1):
            prefix_path = Path(*raw_parts[:k])
            try:
                if prefix_path.resolve(strict=False) == real_base:
                    return real_base, raw_parts[k:]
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
    """Resolve and validate a path against *case_dir* and *repo_root*.

    Supports:
    - paths relative to ``case_dir``;
    - paths prefixed with ``cases/<case_id>/`` (including repeated prefixes);
    - absolute paths within ``case_dir`` or ``repo_root``;
    - temporary read-only ``devin-overflows-*`` paths when ``allow_readonly_overflow=True``.

    All violations (empty/NUL, ``..`` escape, out-of-bounds symlink, missing when
    ``must_exist=True``, non-directory when ``expect_dir=True``) raise
    ``GateError(G04_PATH_BOUNDS_OR_SYMLINK, ...)``.
    """
    if not isinstance(raw, (str, Path)):
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Path must be str or Path, got {type(raw).__name__}",
        )
    raw_str = os.fspath(raw)
    if not raw_str or not raw_str.strip():
        raise GateError(G04_PATH_BOUNDS_OR_SYMLINK, "Empty path is forbidden")
    if "\x00" in raw_str:
        raise GateError(G04_PATH_BOUNDS_OR_SYMLINK, "NUL byte in path is forbidden")

    case_raw = Path(case_dir).expanduser()
    repo_raw = Path(repo_root).expanduser()
    case_real = case_raw.resolve(strict=False)
    repo_real = repo_raw.resolve(strict=False)
    allowed_roots = (case_real, repo_real)

    case_id = case_real.name
    prefixes: list[tuple[str, ...]] = []
    if case_real.is_relative_to(repo_real):
        rel_case = case_real.relative_to(repo_real).parts
        if rel_case:
            prefixes.append(rel_case)
    std_prefix = ("cases", case_id)
    if case_id and std_prefix not in prefixes:
        prefixes.append(std_prefix)
    prefix_candidates = tuple(prefixes)

    expanded_str = os.path.expanduser(raw_str)
    raw_path = Path(expanded_str)

    if raw_path.is_absolute():
        matched = _match_absolute_anchor(
            raw_path,
            [(case_raw, case_real), (repo_raw, repo_real)],
        )
        if matched is not None:
            anchor, parts = matched
            if anchor == case_real:
                parts, _ = _fold_case_prefixes(parts, prefix_candidates)
            elif anchor == repo_real:
                folded_parts, was_folded = _fold_case_prefixes(parts, prefix_candidates)
                if was_folded:
                    anchor = case_real
                    parts = folded_parts
            resolved = _walk_components_checked(
                anchor,
                parts,
                allowed_roots,
                strict_anchor_bound=True,
            )
        elif allow_readonly_overflow:
            overflow_root = _find_overflow_root(raw_path)
            if overflow_root is None:
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Absolute path outside allowed roots and not in devin-overflows-*: {raw_str}",
                )
            overflow_match = _match_absolute_anchor(
                raw_path,
                [(overflow_root, overflow_root)],
            )
            if overflow_match is None:
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Failed to anchor overflow path: {raw_str}",
                )
            _, overflow_parts = overflow_match
            resolved = _walk_components_checked(
                overflow_root,
                overflow_parts,
                (overflow_root,),
                strict_anchor_bound=True,
            )
        else:
            raise GateError(
                G04_PATH_BOUNDS_OR_SYMLINK,
                f"Absolute path outside allowed roots: {raw_str}",
            )
    else:
        parts = raw_path.parts
        folded_parts, was_folded = _fold_case_prefixes(parts, prefix_candidates)
        if was_folded:
            anchor = case_real
            walk_parts = folded_parts
        else:
            if parts and parts[0] == "..":
                raise GateError(
                    G04_PATH_BOUNDS_OR_SYMLINK,
                    f"Relative path traversal outside case root is forbidden: {raw_str}",
                )
            # Prefer case_dir; fall back to repo_root for existing repo-level assets.
            case_probe = case_real.joinpath(*parts) if parts else case_real
            repo_probe = repo_real.joinpath(*parts) if parts else repo_real
            if os.path.lexists(case_probe):
                anchor = case_real
            elif parts and (
                os.path.lexists(repo_probe)
                or ((repo_real / parts[0]).is_dir() and not os.path.lexists(case_real / parts[0]))
            ):
                anchor = repo_real
            else:
                anchor = case_real
            walk_parts = parts

        resolved = _walk_components_checked(
            anchor,
            walk_parts,
            allowed_roots,
            strict_anchor_bound=True,
        )

    if must_exist and not resolved.exists():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Resolved path does not exist: {resolved}",
            data={"path": str(resolved)},
        )
    if expect_dir and resolved.exists() and not resolved.is_dir():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Expected directory but found non-directory: {resolved}",
            data={"path": str(resolved)},
        )

    return resolved


def get_seal_dir(
    seal_root: Path,
    case_instance_id: str,
    *,
    create: bool = False,
    repo_root: Path | None = None,
) -> Path:
    """Return the external HMAC seal directory ``<seal_root>/<case_instance_id>``."""
    if not isinstance(case_instance_id, str) or not case_instance_id:
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            "case_instance_id must be a non-empty string",
        )
    if "\x00" in case_instance_id or ".." in case_instance_id:
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Unsafe case_instance_id: {case_instance_id!r}",
        )
    if not _SAFE_INSTANCE_ID_RE.fullmatch(case_instance_id):
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Invalid characters in case_instance_id: {case_instance_id!r}",
        )

    seal_root_str = os.fspath(seal_root)
    if not seal_root_str or "\x00" in seal_root_str:
        raise GateError(G04_PATH_BOUNDS_OR_SYMLINK, "Invalid seal_root")

    seal_root_raw = Path(seal_root_str).expanduser()
    if seal_root_raw.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"seal_root must not be a symlink: {seal_root_raw}",
        )
    seal_root_real = seal_root_raw.resolve(strict=False)

    if repo_root is not None:
        repo_real = Path(repo_root).expanduser().resolve(strict=False)
        if seal_root_real.is_relative_to(repo_real):
            raise GateError(
                G04_PATH_BOUNDS_OR_SYMLINK,
                f"seal_root {seal_root_real} must reside outside repo_root {repo_real}",
            )

    target = seal_root_real / case_instance_id
    if target.parent != seal_root_real or not target.is_relative_to(seal_root_real):
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Seal directory escapes seal_root: {target}",
        )
    if target.is_symlink():
        raise GateError(
            G04_PATH_BOUNDS_OR_SYMLINK,
            f"Seal directory must not be a symlink: {target}",
        )

    if create:
        seal_root_real.mkdir(parents=True, exist_ok=True)
        target.mkdir(mode=0o700, parents=False, exist_ok=True)
        os.chmod(target, 0o700)
        if target.is_symlink() or not target.is_dir():
            raise GateError(
                G04_PATH_BOUNDS_OR_SYMLINK,
                f"Invalid seal directory after creation: {target}",
            )

    return target
