"""Orphan-file sweep with a double-checked reachable set.

Reachable means: the manifest list of every snapshot still in the table metadata, the manifests
those lists name, the live data and delete files in those manifests, and the statistics files the
table metadata names. The set is computed twice, once from pyiceberg's ``inspect`` tables and
once by reading manifest lists, manifests and the raw metadata JSON directly. If the two disagree,
or a referenced path is missing or outside the table location, nothing is swept. Table metadata
JSON files are never candidates, and only ``data/`` files and ``metadata/*.avro`` are deleted.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path

from pyiceberg.table import Table

from icetidy.lake import table_root, to_local_path, utc, utcnow
from icetidy.safety import require_window

METADATA_JSON_SUFFIX = ".metadata.json"

REASON_DATA = "unreferenced_data_file"
REASON_MANIFEST = "unreferenced_manifest"
REASON_MANIFEST_LIST = "unreferenced_manifest_list"
REASON_OTHER = "unreferenced_other"  # reported, never deleted


class ReachabilityMismatch(Exception):
    """The two independent reachable-set computations disagree."""


class UnsafeLayout(Exception):
    """A referenced file is missing or does not resolve to a place under the table location."""


class SweepSafetyError(Exception):
    """A deletion was refused because the file is reachable or not ours to delete."""


def _statistics_paths(entries) -> list[str]:
    return [to_local_path(e) for e in entries]


def reachable_via_inspect(table: Table) -> set[str]:
    """Reachable files according to the ``inspect`` tables and the loaded table metadata."""
    found: set[str] = set()
    found.update(
        to_local_path(p) for p in table.inspect.snapshots().column("manifest_list").to_pylist()
    )
    found.update(to_local_path(p) for p in table.inspect.all_manifests().column("path").to_pylist())
    found.update(
        to_local_path(p) for p in table.inspect.all_files().column("file_path").to_pylist()
    )
    found.update(_statistics_paths(s.statistics_path for s in table.metadata.statistics))
    found.update(_statistics_paths(s.statistics_path for s in table.metadata.partition_statistics))
    return found


def reachable_via_manifests(table: Table) -> set[str]:
    """Reachable files by walking manifest lists and manifests, and the raw metadata JSON."""
    found: set[str] = set()
    seen_manifests: set[str] = set()
    for snapshot in table.metadata.snapshots:
        found.add(to_local_path(snapshot.manifest_list))
        for manifest in snapshot.manifests(table.io):
            found.add(to_local_path(manifest.manifest_path))
            if manifest.manifest_path in seen_manifests:
                continue
            seen_manifests.add(manifest.manifest_path)
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                found.add(to_local_path(entry.data_file.file_path))
    raw = json.loads(Path(to_local_path(table.metadata_location)).read_text())
    for key in ("statistics", "partition-statistics"):
        found.update(_statistics_paths(item["statistics-path"] for item in raw.get(key, [])))
    return found


def _resolve(path: str | Path) -> str:
    return os.path.realpath(path)


def reachable_set(table: Table) -> set[str]:
    """Resolved (``realpath``) reachable files; refuses if it cannot be trusted.

    The two methods must agree, and every reachable path must exist and resolve to a place under
    the table location. Otherwise the walk of the table directory and the paths in the metadata
    may be spelled differently (a symlinked root, a moved table), which would make live files
    look unreferenced.
    """
    table.refresh()
    via_inspect = reachable_via_inspect(table)
    via_manifests = reachable_via_manifests(table)
    if via_inspect != via_manifests:
        only_inspect = sorted(via_inspect - via_manifests)
        only_walk = sorted(via_manifests - via_inspect)
        raise ReachabilityMismatch(
            f"inspect and manifest walk disagree: {len(only_inspect)} only in inspect "
            f"(e.g. {only_inspect[:2]}), {len(only_walk)} only in walk (e.g. {only_walk[:2]})"
        )
    root = Path(_resolve(table_root(table)))
    resolved: set[str] = set()
    problems: list[str] = []
    for path in sorted(via_inspect):
        real = _resolve(path)
        if not Path(real).is_relative_to(root):
            problems.append(f"{path} resolves outside the table location")
        elif not os.path.exists(real):
            problems.append(f"{path} does not exist on disk")
        resolved.add(real)
    if problems:
        raise UnsafeLayout(
            f"refusing to sweep: {len(problems)} referenced file(s) are not where the table "
            f"says (table root {root}): {problems[:3]}"
        )
    return resolved


@dataclass(frozen=True)
class Candidate:
    path: str
    reason: str
    bytes: int
    age_minutes: int


def classify(path: Path, root: Path) -> str:
    relative = path.relative_to(root)
    top = relative.parts[0]
    if top == "data":
        return REASON_DATA
    if top == "metadata" and path.suffix == ".avro":
        return REASON_MANIFEST_LIST if path.name.startswith("snap-") else REASON_MANIFEST
    return REASON_OTHER


def is_deletable(path: Path, root: Path) -> bool:
    """Only files under ``data/`` and manifest Avro files under ``metadata/`` may be deleted.

    The decision is made on the resolved path, so ``<root>/data/../metadata/notes.txt`` is judged
    as the ``metadata/notes.txt`` it really is. A symlink itself is never deletable.
    """
    if path.is_symlink():
        return False
    real = Path(_resolve(path))
    if real.name.endswith(METADATA_JSON_SUFFIX):
        return False
    try:
        return classify(real, Path(_resolve(root))) != REASON_OTHER
    except ValueError:  # not under the table root
        return False


def find_candidates(
    table: Table, grace_minutes: int, now: datetime | None = None
) -> tuple[list[Candidate], list[Candidate], list[Candidate], int]:
    """(candidates, young unreferenced, unreferenced but never deleted, reachable count).

    The table directory is walked at its resolved location and compared with resolved reachable
    paths. Unreferenced files outside ``data/`` and ``metadata/*.avro`` (and symlinks) are only
    reported.
    """
    now = utc(now or utcnow())
    reachable = reachable_set(table)
    root = Path(_resolve(table_root(table)))
    candidates: list[Candidate] = []
    young: list[Candidate] = []
    left_alone: list[Candidate] = []
    for base, _dirs, names in os.walk(root):
        for name in sorted(names):
            path = Path(base, name)
            if name.endswith(METADATA_JSON_SUFFIX):
                continue
            if not path.is_symlink() and _resolve(path) in reachable:
                continue
            stat = path.lstat()
            age = now - datetime.fromtimestamp(stat.st_mtime, tz=now.tzinfo)
            reason = classify(path, root) if not path.is_symlink() else REASON_OTHER
            item = Candidate(str(path), reason, stat.st_size, int(age.total_seconds() // 60))
            if not is_deletable(path, root):
                left_alone.append(item)
            elif age > timedelta(minutes=grace_minutes):
                candidates.append(item)
            else:
                young.append(item)

    def by_path(c: Candidate) -> str:
        return c.path

    return (
        sorted(candidates, key=by_path),
        sorted(young, key=by_path),
        sorted(left_alone, key=by_path),
        len(reachable),
    )


def sweep_manifest(
    table: Table,
    candidates: list[Candidate],
    young: list[Candidate],
    left_alone: list[Candidate],
    grace_minutes: int,
    reachable_count: int,
    now: datetime,
) -> dict:
    root = Path(_resolve(table_root(table)))
    summary: dict[str, dict[str, int]] = {}
    for c in candidates:
        entry = summary.setdefault(c.reason, {"files": 0, "bytes": 0})
        entry["files"] += 1
        entry["bytes"] += c.bytes
    return {
        "table_location": str(root),
        "now": utc(now).isoformat(),
        "grace_minutes": grace_minutes,
        "reachable_files": reachable_count,
        "reachable_methods_agree": True,
        "candidates": [
            {**asdict(c), "path": str(Path(c.path).relative_to(root))} for c in candidates
        ],
        "skipped_younger_than_grace": [str(Path(c.path).relative_to(root)) for c in young],
        "unreferenced_not_deleted": [
            {"path": str(Path(c.path).relative_to(root)), "bytes": c.bytes} for c in left_alone
        ],
        "summary": dict(sorted(summary.items())),
    }


def plan_sweep(
    table: Table,
    grace_minutes: int,
    now: datetime | None = None,
    unsafe_grace: bool = False,
) -> tuple[dict, list[Candidate]]:
    require_window("grace", grace_minutes, unsafe_grace)
    now = utc(now or utcnow())
    candidates, young, left_alone, count = find_candidates(table, grace_minutes, now)
    manifest = sweep_manifest(table, candidates, young, left_alone, grace_minutes, count, now)
    return manifest, candidates


def delete_candidates(table: Table, candidates: list[Candidate]) -> list[str]:
    """Delete ``candidates``, re-checking each against the reachable set just before unlinking.

    The whole list is checked first, so one reachable path, or one file that is not under
    ``data/`` or a manifest Avro under ``metadata/``, stops the sweep before any file is removed.
    If the table commits while the sweep runs, the reachable set is recomputed.
    """
    reachable = reachable_set(table)
    location = table.metadata_location
    root = Path(_resolve(table_root(table)))
    refused = [
        c.path
        for c in candidates
        if _resolve(c.path) in reachable
        or not Path(_resolve(c.path)).is_relative_to(root)
        or not is_deletable(Path(c.path), root)
    ]
    if refused:
        raise SweepSafetyError(
            f"refusing to delete {len(refused)} reachable or unmanaged file(s): {refused[:3]}"
        )
    deleted = []
    for candidate in candidates:
        table.refresh()
        if table.metadata_location != location:
            reachable = reachable_set(table)
            location = table.metadata_location
        if _resolve(candidate.path) in reachable:
            raise SweepSafetyError(f"refusing to delete reachable file: {candidate.path}")
        os.unlink(candidate.path)
        deleted.append(candidate.path)
    return deleted


def write_manifest(manifest: dict, path: Path) -> None:
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
