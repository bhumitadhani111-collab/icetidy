from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyiceberg.table import Table

from icetidy import compactor, expirer, inspector, planner, sweeper, verify
from icetidy.lake import lake_paths, load_table, to_local_path
from icetidy.synth import SMALL, TESTS, load_simulation, simulate

TARGET = 65_536
GRACE_MINUTES = 10

_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


def squash(text: str) -> str:
    """Drop ANSI codes and all whitespace, so assertions survive colour and 80-column wrapping."""
    return re.sub(r"\s+", "", _ANSI.sub("", text))


def has(output: str, needle: str) -> bool:
    """True if ``needle`` appears in CLI ``output``, however Rich wrapped or coloured it."""
    return squash(needle) in squash(output)


def norm(paths) -> set[str]:
    return {to_local_path(p) for p in paths}


def sim_now(lake: Path) -> datetime:
    """A fixed 'now' just after the simulator's anchor, so no test depends on wall-clock timing."""
    return datetime.fromisoformat(load_simulation(lake)["anchor"]) + timedelta(minutes=1)


def plan_for(
    lake: Path, table: Table, *, target=TARGET, budget=1 << 30, quiet=30, now=None
) -> dict:
    return planner.build_plan(
        inspector.list_files(table),
        planner.load_access_log(lake_paths(lake)["access_log"]),
        target_bytes=target,
        budget_bytes=budget,
        quiet_minutes=quiet,
        now=now or sim_now(lake),
        snapshot_id=table.current_snapshot().snapshot_id,
    )


@pytest.fixture(scope="session")
def tests_lake(tmp_path_factory) -> tuple[Path, dict]:
    """One untouched tests-size lake shared by every read-only test."""
    lake = tmp_path_factory.mktemp("pristine") / "lake"
    return lake, simulate(lake, TESTS, seed=7)


@pytest.fixture
def small_lake(tmp_path) -> tuple[Path, dict]:
    lake = tmp_path / "lake"
    return lake, simulate(lake, SMALL, seed=3)


@dataclass
class Pipeline:
    lake: Path
    record: dict
    table: Table
    baseline: verify.Baseline
    files_before: list
    plan: dict
    outcome: compactor.CompactionResult
    compaction_ids: list[int]
    # inspect output captured before expiry, for the independent expectation
    files_by_snapshot: dict[int, set[str]]
    manifests_by_snapshot: dict[int, set[str]]
    list_by_snapshot: dict[int, str]
    doomed: list[int]
    retained: list[int]
    sweep_manifest: dict
    now: datetime
    after_compaction: dict[int, verify.Fingerprint]
    candidates: list = field(default_factory=list)


@pytest.fixture(scope="session")
def pipeline(tmp_path_factory) -> Pipeline:
    """Simulate, compact and expire a tests-size lake; stop before the sweep deletes anything."""
    lake = tmp_path_factory.mktemp("pipeline") / "lake"
    record = simulate(lake, TESTS, seed=7)
    table = load_table(lake)
    baseline = verify.capture(table)
    files_before = inspector.list_files(table)
    plan = plan_for(lake, table)
    outcome = compactor.compact(table, plan, head_before=baseline.head)
    ids = [p.snapshot_id for p in outcome.committed]
    verify.adopt_equivalent(table, baseline, ids, "compact")
    verify.verify(table, baseline, "compact")
    # Read every snapshot again, independently of verify(), right after compaction.
    table.refresh()
    cache = verify.FingerprintCache(table)
    after_compaction = {s.snapshot_id: cache.snapshot(s.snapshot_id) for s in table.snapshots()}

    table.refresh()
    snapshots = table.inspect.snapshots().to_pylist()
    all_manifests = table.inspect.all_manifests().to_pylist()
    files_by_snapshot = {
        s["snapshot_id"]: norm(
            table.inspect.files(s["snapshot_id"]).column("file_path").to_pylist()
        )
        for s in snapshots
    }
    manifests_by_snapshot: dict[int, set[str]] = {s["snapshot_id"]: set() for s in snapshots}
    for row in all_manifests:
        manifests_by_snapshot[row["reference_snapshot_id"]].add(to_local_path(row["path"]))
    list_by_snapshot = {s["snapshot_id"]: to_local_path(s["manifest_list"]) for s in snapshots}

    doomed = expirer.select_expiry(table, retain_last=3)
    expirer.expire(table, doomed)
    retained = [s.snapshot_id for s in table.snapshots()]
    now = sim_now(lake)
    manifest, candidates = sweeper.plan_sweep(table, GRACE_MINUTES, now)
    return Pipeline(
        lake,
        record,
        table,
        baseline,
        files_before,
        plan,
        outcome,
        ids,
        files_by_snapshot,
        manifests_by_snapshot,
        list_by_snapshot,
        doomed,
        retained,
        manifest,
        now,
        after_compaction,
        candidates,
    )


@pytest.fixture(scope="session")
def swept(pipeline: Pipeline) -> list[str]:
    """Delete the dry-run candidates; every test that needs the post-sweep lake depends on this."""
    deleted = sweeper.delete_candidates(pipeline.table, pipeline.candidates)
    return deleted
