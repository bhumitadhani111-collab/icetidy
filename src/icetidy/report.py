"""Rendering a maintenance report for the terminal."""

from __future__ import annotations

from rich.console import Group
from rich.table import Table

KIB = 1024


def _kib(value: float) -> str:
    return f"{value / KIB:,.1f} KiB"


def before_after(report: dict) -> Table:
    b, a = report["before"], report["after"]
    view = Table(title="Before / after", header_style="bold")
    for column, justify in (("metric", "left"), ("before", "right"), ("after", "right")):
        view.add_column(column, justify=justify)
    rows = [
        ("data files", f"{b['files']}", f"{a['files']}"),
        ("mean file size", _kib(b["mean_file_bytes"]), _kib(a["mean_file_bytes"])),
        ("manifests", f"{b['manifests']}", f"{a['manifests']}"),
        ("snapshots", f"{b['snapshots']}", f"{a['snapshots']}"),
        ("metadata JSON", _kib(b["metadata_bytes"]), _kib(a["metadata_bytes"])),
        (
            "planned files, benchmark scan",
            f"{b['benchmark']['planned_files']}",
            f"{a['benchmark']['planned_files']}",
        ),
        (
            "DuckDB query wall time (not asserted)",
            f"{b['benchmark']['duckdb_seconds'] * 1000:.1f} ms",
            f"{a['benchmark']['duckdb_seconds'] * 1000:.1f} ms",
        ),
    ]
    for row in rows:
        view.add_row(*row)
    return view


def plan_table(plan: dict, limit: int = 8) -> Table:
    view = Table(title="Compaction plan (files = before, bytes = rewritten)", header_style="bold")
    for column in ("partition", "status", "files", "groups", "bytes", "reads/day", "benefit/MiB"):
        left = column in ("partition", "status")
        view.add_column(column, justify="left" if left else "right", no_wrap=True)
    for entry in plan["partitions"][:limit]:
        view.add_row(
            entry["partition"],
            entry["status"],
            str(entry["files_before"]),
            str(len(entry["groups"])),
            f"{entry['bytes_rewritten']:,}",
            f"{entry['reads_per_day']:g}",
            f"{entry['benefit_per_mib']:,.1f}",
        )
    return view


def sweep_table(report: dict) -> Table:
    sweep = report["sweep"]
    mode = "dry run" if sweep.get("dry_run", True) else f"deleted {sweep.get('deleted', 0)}"
    view = Table(
        title=f"Orphan sweep ({mode}, grace {sweep['grace_minutes']} min)", header_style="bold"
    )
    view.add_column("reason")
    view.add_column("files", justify="right")
    view.add_column("bytes", justify="right")
    for reason, item in sweep["summary"].items():
        view.add_row(reason, str(item["files"]), f"{item['bytes']:,}")
    view.add_row("skipped (younger than grace)", str(len(sweep["skipped_younger_than_grace"])), "")
    return view


def verification_table(report: dict) -> Table:
    proof = report["verification"]
    view = Table(
        title=f"Checksums verified (head {proof['head_rows']} rows, {proof['head_checksum']})",
        header_style="bold",
    )
    view.add_column("after step")
    view.add_column("snapshots re-read", justify="right")
    view.add_column("tags")
    for step in proof["steps"]:
        view.add_row(step["step"], str(step["snapshots_verified"]), ", ".join(step["tags"]))
    return view


def render(report: dict) -> Group:
    return Group(
        before_after(report),
        plan_table(report["plan"]),
        sweep_table(report),
        verification_table(report),
    )
