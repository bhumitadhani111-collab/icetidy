"""Budgeted Iceberg maintenance: simulate, inspect, plan, compact, expire, sweep, maintain."""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from icetidy import compactor, expirer, inspector, planner, sweeper, verify
from icetidy import report as report_view
from icetidy.lake import lake_paths, load_table, utc, utcnow
from icetidy.maintain import HANDLED_ERRORS, MaintenanceFailed, Options, run_maintenance
from icetidy.safety import require_window
from icetidy.synth import CONFIGS, simulate

app = typer.Typer(add_completion=False, no_args_is_help=True, help=__doc__)
console = Console(width=max(shutil.get_terminal_size((120, 24)).columns, 100))
err = Console(stderr=True)

LakeOpt = Annotated[Path, typer.Option("--lake", help="Lake directory.")]
TargetOpt = Annotated[int, typer.Option(help="Target data file size in bytes.")]
BudgetOpt = Annotated[int, typer.Option(help="Maximum bytes to rewrite in one run.")]
QuietOpt = Annotated[int, typer.Option(help="Skip partitions written in the last N minutes.")]
NowOpt = Annotated[datetime | None, typer.Option(help="Treat this ISO instant as now.")]
UnsafeOpt = Annotated[
    bool,
    typer.Option(
        "--unsafe-grace",
        help="Allow --grace-minutes/--quiet-minutes below the 5-minute safety floor.",
    ),
]
VerifyOpt = Annotated[bool, typer.Option("--verify/--no-verify", help="Check checksums around it.")]


def _fail(message: str) -> None:
    err.print(f"[bold red]error:[/] {message}")
    raise typer.Exit(1)


@contextmanager
def handled() -> Iterator[None]:
    """Turn the errors the tool raises on purpose into a one-line message and exit code 1."""
    try:
        yield
    except (*HANDLED_ERRORS, MaintenanceFailed) as exc:
        _fail(str(exc))


def _plan(
    lake: Path, table, target: int, budget: int, quiet: int, now, access_log, unsafe: bool
) -> dict:
    require_window("quiet", quiet, unsafe)
    snapshot = table.current_snapshot()
    return planner.build_plan(
        inspector.list_files(table),
        planner.load_access_log(access_log or lake_paths(lake)["access_log"]),
        target_bytes=target,
        budget_bytes=budget,
        quiet_minutes=quiet,
        now=utc(now or utcnow()),
        snapshot_id=snapshot.snapshot_id if snapshot else None,
    )


@app.command("simulate")
def simulate_cmd(
    lake: LakeOpt = Path("lake"),
    config: Annotated[str, typer.Option(help="small, tests or demo.")] = "tests",
    seed: int = 7,
) -> None:
    """Build a messy lake: micro-batch appends, a schema change, an audit tag, crash leftovers."""
    if config not in CONFIGS:
        _fail(f"unknown config {config!r}; choose from {', '.join(CONFIGS)}")
    try:
        record = simulate(lake, CONFIGS[config], seed)
    except FileExistsError as exc:
        _fail(str(exc))
    console.print(
        f"wrote {len(record['appends'])} appends, {record['rows_total']} rows, "
        f"{len(record['leftovers'])} uncommitted files, tag {record['tag']['name']} "
        f"to {lake}"
    )


@app.command("inspect")
def inspect_cmd(
    lake: LakeOpt = Path("lake"),
    target_bytes: TargetOpt = inspector.DEFAULT_TARGET_BYTES,
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON only.")] = False,
) -> None:
    """Per-partition file counts, sizes and small-file ratio, plus table metadata size."""
    with handled():
        result = inspector.inspect_table(load_table(lake), target_bytes)
    if as_json:
        typer.echo(json.dumps(result, indent=2, sort_keys=True))
        return
    console.print(inspector.render(result))
    t = result["table"]
    console.print(
        f"snapshots {t['snapshots']}  manifests {t['manifests']}  "
        f"metadata JSON {t['metadata_bytes']:,} bytes  files {t['files']}"
    )


@app.command("plan")
def plan_cmd(
    lake: LakeOpt = Path("lake"),
    target_bytes: TargetOpt = inspector.DEFAULT_TARGET_BYTES,
    budget_bytes: BudgetOpt = 1 << 30,
    quiet_minutes: QuietOpt = 30,
    access_log: Annotated[
        Path | None, typer.Option(help="CSV of partition_day,reads_per_day.")
    ] = None,
    out: Annotated[Path | None, typer.Option(help="Write the plan JSON here.")] = None,
    now: NowOpt = None,
    unsafe_grace: UnsafeOpt = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the plan JSON.")] = False,
) -> None:
    """Choose which partitions to compact under the byte budget."""
    with handled():
        table = load_table(lake)
        plan = _plan(
            lake, table, target_bytes, budget_bytes, quiet_minutes, now, access_log, unsafe_grace
        )
    text = planner.dump_plan(plan)
    if out:
        out.write_text(text)
    if as_json:
        typer.echo(text, nl=False)
    else:
        console.print(report_view.plan_table(plan, limit=len(plan["partitions"])))
        console.print(
            f"selected {len(plan['selected'])} partitions, {plan['bytes_selected']:,} bytes"
        )


@app.command("compact")
def compact_cmd(
    lake: LakeOpt = Path("lake"),
    plan_file: Annotated[Path | None, typer.Option("--plan", help="Plan JSON from `plan`.")] = None,
    target_bytes: TargetOpt = inspector.DEFAULT_TARGET_BYTES,
    budget_bytes: BudgetOpt = 1 << 30,
    quiet_minutes: QuietOpt = 30,
    now: NowOpt = None,
    unsafe_grace: UnsafeOpt = False,
    verify_all: VerifyOpt = True,
) -> None:
    """Rewrite the planned groups, one snapshot per partition."""
    with handled():
        table = load_table(lake)
        plan = (
            json.loads(plan_file.read_text())
            if plan_file
            else _plan(
                lake, table, target_bytes, budget_bytes, quiet_minutes, now, None, unsafe_grace
            )
        )
        baseline = verify.capture(table) if verify_all else None
        outcome = compactor.compact(table, plan, head_before=baseline.head if baseline else None)
        if baseline:
            ids = [p.snapshot_id for p in outcome.committed if p.snapshot_id]
            verify.adopt_equivalent(table, baseline, ids, "compact")
            checked = verify.verify(table, baseline, "compact")
            console.print(f"verified {checked} snapshots after compact")
    for p in outcome.partitions:
        console.print(
            f"{p.partition}: {p.status} {p.files_replaced} files -> {p.files_added} "
            f"({p.rows} rows) {p.detail}"
        )


@app.command("expire")
def expire_cmd(
    lake: LakeOpt = Path("lake"),
    retain_last: Annotated[int, typer.Option(help="Keep the last N snapshots.")] = 3,
    older_than: Annotated[
        datetime | None, typer.Option(help="Only expire older than this.")
    ] = None,
    snapshot_id: Annotated[list[int] | None, typer.Option(help="Expire these ids instead.")] = None,
    verify_all: VerifyOpt = True,
) -> None:
    """Expire snapshots; tagged snapshots and branch heads are never expired."""
    with handled():
        table = load_table(lake)
        baseline = verify.capture(table) if verify_all else None
        ids = snapshot_id or expirer.select_expiry(table, retain_last, older_than)
        done = expirer.expire(table, ids)
        if baseline:
            checked = verify.verify(table, baseline, "expire", expected_gone=set(done))
            console.print(f"verified {checked} retained snapshots after expire")
    console.print(f"expired {len(done)} snapshots; {len(table.snapshots())} remain")


@app.command("sweep")
def sweep_cmd(
    lake: LakeOpt = Path("lake"),
    grace_minutes: Annotated[int, typer.Option(help="Only files older than this.")] = 60,
    delete: Annotated[
        bool, typer.Option("--delete", help="Delete (default is a dry run).")
    ] = False,
    out: Annotated[Path | None, typer.Option(help="Write the sweep manifest here.")] = None,
    now: NowOpt = None,
    unsafe_grace: UnsafeOpt = False,
    verify_all: VerifyOpt = True,
) -> None:
    """List unreferenced files under the table location, and delete them with --delete."""
    with handled():
        table = load_table(lake)
        baseline = verify.capture(table) if (verify_all and delete) else None
        manifest, candidates = sweeper.plan_sweep(table, grace_minutes, now, unsafe_grace)
        deleted = sweeper.delete_candidates(table, candidates) if delete else []
        if baseline:
            checked = verify.verify(table, baseline, "sweep")
            console.print(f"verified {checked} snapshots after sweep")
    manifest["deleted"] = len(deleted)
    manifest["dry_run"] = not delete
    if out:
        sweeper.write_manifest(manifest, out)
    for reason, item in manifest["summary"].items():
        console.print(f"{reason}: {item['files']} files, {item['bytes']:,} bytes")
    console.print(
        f"{len(manifest['candidates'])} candidates, {len(manifest['skipped_younger_than_grace'])} "
        f"younger than grace, {len(manifest['unreferenced_not_deleted'])} unreferenced but "
        f"never deleted, {'deleted ' + str(len(deleted)) if delete else 'dry run'}"
    )


@app.command("maintain")
def maintain_cmd(
    lake: LakeOpt = Path("lake"),
    target_bytes: TargetOpt = inspector.DEFAULT_TARGET_BYTES,
    budget_bytes: BudgetOpt = 1 << 30,
    quiet_minutes: QuietOpt = 30,
    retain_last: Annotated[int, typer.Option(help="Keep the last N snapshots.")] = 3,
    older_than: Annotated[
        datetime | None, typer.Option(help="Only expire older than this.")
    ] = None,
    grace_minutes: Annotated[int, typer.Option(help="Sweep only files older than this.")] = 60,
    delete: Annotated[bool, typer.Option("--delete", help="Really delete swept files.")] = False,
    now: NowOpt = None,
    unsafe_grace: UnsafeOpt = False,
) -> None:
    """Compact, expire and sweep, re-reading every retained snapshot and tag after each step."""
    options = Options(
        target_bytes=target_bytes,
        budget_bytes=budget_bytes,
        quiet_minutes=quiet_minutes,
        retain_last=retain_last,
        older_than=older_than,
        grace_minutes=grace_minutes,
        delete=delete,
        now=now,
        unsafe_windows=unsafe_grace,
    )
    with handled():
        result = run_maintenance(lake, options)
    console.print(report_view.render(result))


@app.command("report")
def report_cmd(
    lake: LakeOpt = Path("lake"),
    as_json: Annotated[bool, typer.Option("--json", help="Print the stored report JSON.")] = False,
) -> None:
    """Show the before/after report written by the last `maintain` run."""
    path = lake_paths(lake)["report"]
    if not path.exists():
        _fail(f"no maintenance report in {lake}; run `icetidy maintain` first")
    if as_json:
        typer.echo(path.read_text(), nl=False)
        return
    console.print(report_view.render(json.loads(path.read_text())))


if __name__ == "__main__":
    app()
