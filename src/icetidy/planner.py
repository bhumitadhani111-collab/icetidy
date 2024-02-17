"""The compaction planner: bin-pack small files, then pick partitions under a byte budget.

Within a partition, files below the target size are packed first-fit-decreasing into groups of
at most the target; a group of one file is dropped because rewriting it gains nothing. A
partition's benefit is the files it stops having (files in groups minus groups) weighted by how
often the partition is read per day; its cost is the bytes it rewrites. Partitions are taken
greedily by benefit per byte until the budget is spent. A partition written within the quiet
window is skipped so compaction does not race the writer.
"""

from __future__ import annotations

import csv
import json
from datetime import datetime, timedelta
from pathlib import Path

from icetidy.inspector import FileInfo

PLAN_VERSION = 1
MIB = 1024 * 1024


class PlanError(Exception):
    pass


def ffd_groups(files: list[tuple[str, int]], target_bytes: int) -> list[list[tuple[str, int]]]:
    """First-fit-decreasing packing of ``(name, size)`` files strictly below the target.

    Groups never exceed ``target_bytes``. A file at or above the target is left out, and a group
    with a single file is dropped. Ties are broken by name so the result is deterministic.
    """
    small = sorted((f for f in files if f[1] < target_bytes), key=lambda f: (-f[1], f[0]))
    bins: list[list[tuple[str, int]]] = []
    loads: list[int] = []
    for item in small:
        for i, load in enumerate(loads):
            if load + item[1] <= target_bytes:
                bins[i].append(item)
                loads[i] += item[1]
                break
        else:
            bins.append([item])
            loads.append(item[1])
    return [b for b in bins if len(b) > 1]


def load_access_log(path: Path | None) -> dict[str, float]:
    """``partition_day,reads_per_day`` rows; a missing file means every partition reads once."""
    if path is None or not Path(path).exists():
        return {}
    with Path(path).open(newline="") as fh:
        return {row["partition_day"]: float(row["reads_per_day"]) for row in csv.DictReader(fh)}


def _number(value: float) -> int | float:
    return int(value) if float(value).is_integer() else round(value, 6)


def build_plan(
    files: list[FileInfo],
    reads_per_day: dict[str, float],
    *,
    target_bytes: int,
    budget_bytes: int,
    quiet_minutes: int,
    now: datetime,
    snapshot_id: int | None = None,
    default_reads: float = 1.0,
) -> dict:
    """The compaction plan as a JSON-ready dict. The same inputs always give the same bytes."""
    if target_bytes <= 0:
        raise PlanError("target size must be positive")
    by_partition: dict[str, list[FileInfo]] = {}
    for f in files:
        by_partition.setdefault(f.partition, []).append(f)
    cutoff = now - timedelta(minutes=quiet_minutes)

    entries = []
    for name in sorted(by_partition):
        group_files = by_partition[name]
        sizes = {f.path: f.size for f in group_files}
        groups = ffd_groups([(f.path, f.size) for f in group_files], target_bytes)
        in_groups = sum(len(g) for g in groups)
        rewritten = sum(size for g in groups for _, size in g)
        reads = reads_per_day.get(name, default_reads)
        avoided = in_groups - len(groups)
        benefit = avoided * reads
        quiet = max(f.last_write for f in group_files) > cutoff
        entry = {
            "partition": name,
            "files_before": len(group_files),
            "files_in_groups": in_groups,
            "groups": [
                {
                    "bytes": sum(size for _, size in g),
                    "files": [{"path": p, "bytes": sizes[p]} for p, _ in sorted(g)],
                }
                for g in groups
            ],
            "files_after": len(group_files) - avoided,
            "bytes_rewritten": rewritten,
            "files_avoided": avoided,
            "reads_per_day": _number(reads),
            "benefit": _number(benefit),
            "benefit_per_mib": round(benefit / (rewritten / MIB), 6) if rewritten else 0,
            "status": "candidate",
        }
        if not groups:
            entry["status"] = "nothing_to_merge"
        elif quiet:
            entry["status"] = "skipped_quiet"
        entries.append(entry)

    ranked = sorted(
        (e for e in entries if e["status"] == "candidate"),
        key=lambda e: (-e["benefit"] / e["bytes_rewritten"], e["partition"]),
    )
    spent = 0
    selected = []
    for e in ranked:
        if spent + e["bytes_rewritten"] <= budget_bytes:
            e["status"] = "selected"
            spent += e["bytes_rewritten"]
            selected.append(e["partition"])
        else:
            e["status"] = "over_budget"
    order = {p: i for i, p in enumerate(selected)}
    entries.sort(key=lambda e: (order.get(e["partition"], len(order)), e["partition"]))
    return {
        "version": PLAN_VERSION,
        "snapshot_id": snapshot_id,
        "target_bytes": target_bytes,
        "budget_bytes": budget_bytes,
        "quiet_minutes": quiet_minutes,
        "selected": selected,
        "bytes_selected": spent,
        "partitions": entries,
    }


def dump_plan(plan: dict) -> str:
    return json.dumps(plan, indent=2, sort_keys=True) + "\n"


def selected_partitions(plan: dict) -> list[dict]:
    return [e for e in plan["partitions"] if e["status"] == "selected"]
