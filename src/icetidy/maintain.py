"""The full maintenance run: plan, compact, expire, sweep, with the checksum proof between steps."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan
from pyiceberg.table import Table

from icetidy import compactor, expirer, planner, sweeper, verify
from icetidy.inspector import InvalidTarget, inspect_table, list_files, metadata_bytes
from icetidy.lake import UnsupportedLake, lake_paths, load_table, utc, utcnow
from icetidy.safety import UnsafeWindow, require_window


class MaintenanceFailed(Exception):
    """A step failed or a retained snapshot stopped reading its original rows."""


# Errors the steps raise on purpose; the run reports them instead of crashing with a traceback.
HANDLED_ERRORS = (
    verify.VerificationError,
    compactor.CompactionError,
    planner.PlanError,
    InvalidTarget,
    expirer.ExpiryRefused,
    sweeper.ReachabilityMismatch,
    sweeper.UnsafeLayout,
    sweeper.SweepSafetyError,
    UnsupportedLake,
    UnsafeWindow,
    NoSuchTableError,
)


@dataclass
class Options:
    target_bytes: int
    budget_bytes: int
    quiet_minutes: int = 30
    retain_last: int = 3
    older_than: datetime | None = None
    grace_minutes: int = 60
    delete: bool = False
    now: datetime | None = None
    unsafe_windows: bool = False  # allow grace/quiet windows below the safety floor


def benchmark_window(reads: dict[str, float]) -> tuple[str, str] | None:
    """Day range [first, last+1) of the most-read partitions; None without an access log."""
    if not reads:
        return None
    top = max(reads.values())
    days = sorted(d for d, r in reads.items() if r == top)
    return days[0], (date.fromisoformat(days[-1]) + timedelta(days=1)).isoformat()


def benchmark_query(table: Table, window: tuple[str, str] | None) -> dict:
    """Planned files for the hot-days scan, and its wall time through DuckDB (reported only)."""
    if window is None:
        scan = table.scan()
    else:
        low, high = window
        scan = table.scan(
            row_filter=And(
                GreaterThanOrEqual("reading_ts", f"{low}T00:00:00+00:00"),
                LessThan("reading_ts", f"{high}T00:00:00+00:00"),
            )
        )
    planned = len(list(scan.plan_files()))
    started = time.perf_counter()
    arrow = scan.to_arrow()
    scanned = time.perf_counter()
    con = duckdb.connect()
    con.register("readings", arrow)
    con.execute(
        "SELECT building_id, avg(temperature_c) AS avg_temp, count(*) AS n "
        "FROM readings GROUP BY building_id"
    ).fetchall()
    finished = time.perf_counter()
    con.close()
    return {
        "window": list(window) if window else None,
        "planned_files": planned,
        "rows": arrow.num_rows,
        "scan_seconds": round(scanned - started, 4),
        "duckdb_seconds": round(finished - scanned, 4),
    }


def table_stats(table: Table, target_bytes: int, window: tuple[str, str] | None) -> dict:
    table.refresh()
    inspected = inspect_table(table, target_bytes)
    t = inspected["table"]
    files = t["files"]
    return {
        "files": files,
        "mean_file_bytes": round(t["bytes"] / files) if files else 0,
        "bytes": t["bytes"],
        "manifests": t["manifests"],
        "snapshots": t["snapshots"],
        "metadata_bytes": metadata_bytes(table),
        "small_files": sum(p["small_files"] for p in inspected["partitions"]),
        "benchmark": benchmark_query(table, window),
    }


def run_maintenance(lake: Path, opts: Options) -> dict:
    """Run every step, verifying all retained snapshots and tags after each one.

    Raises MaintenanceFailed at the first mismatch (naming the snapshot) and for any refusal or
    error the steps raise on purpose. The report is written to the lake directory only when
    every step verified.
    """
    try:
        return _run_maintenance(lake, opts)
    except MaintenanceFailed:
        raise
    except HANDLED_ERRORS as exc:
        raise MaintenanceFailed(f"{type(exc).__name__}: {exc}") from exc


def _run_maintenance(lake: Path, opts: Options) -> dict:
    require_window("quiet", opts.quiet_minutes, opts.unsafe_windows)
    require_window("grace", opts.grace_minutes, opts.unsafe_windows)
    paths = lake_paths(lake)
    table = load_table(lake)
    now = utc(opts.now or utcnow())
    reads = planner.load_access_log(paths["access_log"])
    window = benchmark_window(reads)

    before = table_stats(table, opts.target_bytes, window)
    baseline = verify.capture(table)
    steps: list[dict] = []
    gone: set[int] = set()  # snapshots expired on purpose; every later step expects them absent

    def checked(step: str) -> None:
        try:
            count = verify.verify(table, baseline, step, expected_gone=gone)
        except verify.VerificationError as exc:
            raise MaintenanceFailed(str(exc)) from exc
        steps.append({"step": step, "snapshots_verified": count, "tags": sorted(baseline.tags)})

    plan = planner.build_plan(
        list_files(table),
        reads,
        target_bytes=opts.target_bytes,
        budget_bytes=opts.budget_bytes,
        quiet_minutes=opts.quiet_minutes,
        now=now,
        snapshot_id=table.current_snapshot().snapshot_id if table.current_snapshot() else None,
    )

    try:
        outcome = compactor.compact(table, plan, head_before=baseline.head)
    except verify.VerificationError as exc:
        raise MaintenanceFailed(str(exc)) from exc
    try:
        verify.adopt_equivalent(
            table, baseline, [p.snapshot_id for p in outcome.committed if p.snapshot_id], "compact"
        )
    except verify.VerificationError as exc:
        raise MaintenanceFailed(str(exc)) from exc
    checked("compact")

    doomed = expirer.select_expiry(table, opts.retain_last, opts.older_than)
    try:
        expired = expirer.expire(table, doomed)
    except expirer.ExpiryRefused as exc:
        raise MaintenanceFailed(f"expiry refused: {exc}") from exc
    gone.update(expired)
    checked("expire")

    try:
        manifest, candidates = sweeper.plan_sweep(
            table, opts.grace_minutes, now, opts.unsafe_windows
        )
        deleted: list[str] = []
        if opts.delete:
            deleted = sweeper.delete_candidates(table, candidates)
    except (sweeper.ReachabilityMismatch, sweeper.SweepSafetyError) as exc:
        raise MaintenanceFailed(f"sweep stopped: {exc}") from exc
    checked("sweep")
    manifest["deleted"] = len(deleted)
    manifest["dry_run"] = not opts.delete

    after = table_stats(table, opts.target_bytes, window)
    report = {
        "options": {
            "target_bytes": opts.target_bytes,
            "budget_bytes": opts.budget_bytes,
            "quiet_minutes": opts.quiet_minutes,
            "retain_last": opts.retain_last,
            "grace_minutes": opts.grace_minutes,
            "delete": opts.delete,
        },
        "before": before,
        "after": after,
        "plan": plan,
        "compaction": [vars(p) for p in outcome.partitions],
        "expired_snapshots": expired,
        "sweep": manifest,
        "verification": {
            "steps": steps,
            "baseline_snapshots": len(baseline.snapshots),
            "head_checksum": baseline.head.hex,
            "head_rows": baseline.head.rows,
            "tags": {name: baseline.tags[name] for name in sorted(baseline.tags)},
        },
    }
    paths["report"].write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return report
