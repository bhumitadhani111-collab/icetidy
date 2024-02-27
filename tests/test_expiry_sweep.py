from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pytest

from icetidy import expirer, sweeper, verify
from icetidy.lake import lake_paths, load_table, table_root, to_local_path
from tests.conftest import GRACE_MINUTES, norm, sim_now


def test_retain_last_three_keeps_those_plus_the_tag(pipeline):
    table = pipeline.table
    remaining = {s.snapshot_id for s in table.snapshots()}
    assert remaining == set(pipeline.compaction_ids) | {pipeline.record["tag"]["snapshot_id"]}
    assert len(remaining) == 4
    assert len(pipeline.doomed) == 126 - 4
    assert table.current_snapshot().snapshot_id == pipeline.compaction_ids[-1]


def test_tagged_snapshot_keeps_reading_its_original_checksum(pipeline):
    tag_id = pipeline.record["tag"]["snapshot_id"]
    cache = verify.FingerprintCache(load_table(pipeline.lake))
    assert cache.snapshot(tag_id) == pipeline.baseline.snapshots[tag_id]
    assert pipeline.table.metadata.refs["audit-month-end"].snapshot_id == tag_id


def test_expiring_the_tagged_snapshot_by_id_is_refused(pipeline):
    tag_id = pipeline.record["tag"]["snapshot_id"]
    with pytest.raises(expirer.ExpiryRefused, match="audit-month-end"):
        expirer.expire(pipeline.table, [tag_id])
    with pytest.raises(expirer.ExpiryRefused, match="branch main"):
        expirer.expire(pipeline.table, [pipeline.table.current_snapshot().snapshot_id])
    assert tag_id in {s.snapshot_id for s in load_table(pipeline.lake).snapshots()}


def test_refusal_is_all_or_nothing(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    ordinary = record["snapshot_ids"]["1"]
    tagged = record["tag"]["snapshot_id"]
    with pytest.raises(expirer.ExpiryRefused):
        expirer.expire(table, [ordinary, tagged])
    assert ordinary in {s.snapshot_id for s in load_table(lake).snapshots()}


def test_select_expiry_never_returns_protected_snapshots(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    ids = expirer.select_expiry(table, retain_last=1)
    protected = set(expirer.protected_snapshots(table))
    assert not set(ids) & protected
    assert len(ids) == len(table.snapshots()) - 1 - 1  # head + the tag
    assert ids == sorted(ids, key=lambda i: table.snapshot_by_id(i).timestamp_ms)


def test_older_than_narrows_the_expiry_set(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    everything = expirer.select_expiry(table, retain_last=1)
    cutoff = sim_now(lake) - timedelta(hours=40)
    narrower = expirer.select_expiry(table, retain_last=1, older_than=cutoff)
    assert set(narrower) < set(everything)
    assert all(table.snapshot_by_id(i).timestamp_ms < cutoff.timestamp() * 1000 for i in narrower)
    with pytest.raises(ValueError):
        expirer.select_expiry(table, retain_last=0)


def test_sweep_dry_run_candidates_equal_the_independent_expectation(pipeline):
    retained = set(pipeline.retained)
    doomed = set(pipeline.doomed)
    files_only_expired = set().union(
        *(pipeline.files_by_snapshot[s] for s in doomed)
    ) - set().union(*(pipeline.files_by_snapshot[s] for s in retained))
    manifests_only_expired = set().union(
        *(pipeline.manifests_by_snapshot[s] for s in doomed)
    ) - set().union(*(pipeline.manifests_by_snapshot[s] for s in retained))
    lists_only_expired = {pipeline.list_by_snapshot[s] for s in doomed}
    old_leftovers = {x["path"] for x in pipeline.record["leftovers"] if not x["young"]}
    assert len(old_leftovers) == 4

    expected = old_leftovers | files_only_expired | manifests_only_expired | lists_only_expired
    got = {c.path for c in pipeline.candidates}
    assert got == expected
    # Sanity: the expectation is not trivially empty in any of the three categories.
    assert files_only_expired and manifests_only_expired and len(lists_only_expired) == 122


def test_sweep_reasons_are_reported_per_candidate(pipeline):
    reasons = {c.path: c.reason for c in pipeline.candidates}
    assert set(reasons.values()) == {
        sweeper.REASON_DATA,
        sweeper.REASON_MANIFEST,
        sweeper.REASON_MANIFEST_LIST,
    }
    root = table_root(pipeline.table)
    for item in pipeline.sweep_manifest["candidates"]:
        assert item["reason"] == reasons[str(root / item["path"])]
    summary = pipeline.sweep_manifest["summary"]
    assert summary[sweeper.REASON_MANIFEST_LIST]["files"] == 122
    assert sum(v["files"] for v in summary.values()) == len(pipeline.candidates)


def test_no_candidate_is_referenced_by_any_remaining_snapshot(pipeline):
    live = norm(pipeline.table.inspect.all_files().column("file_path").to_pylist())
    manifests = norm(pipeline.table.inspect.all_manifests().column("path").to_pylist())
    lists = norm(pipeline.table.inspect.snapshots().column("manifest_list").to_pylist())
    candidates = {c.path for c in pipeline.candidates}
    assert not candidates & (live | manifests | lists)


def test_leftover_younger_than_grace_is_not_a_candidate(pipeline):
    young = next(x for x in pipeline.record["leftovers"] if x["young"])
    assert young["path"] not in {c.path for c in pipeline.candidates}
    assert (
        os.path.relpath(young["path"], table_root(pipeline.table))
        in pipeline.sweep_manifest["skipped_younger_than_grace"]
    )
    # ... and it becomes one once it has aged past the grace period.
    later = pipeline.now + timedelta(minutes=GRACE_MINUTES + 5)
    _, aged = sweeper.plan_sweep(pipeline.table, GRACE_MINUTES, later)
    assert young["path"] in {c.path for c in aged}


def test_metadata_json_files_are_never_candidates(pipeline):
    assert not [c for c in pipeline.candidates if c.path.endswith(".metadata.json")]
    far_future = pipeline.now + timedelta(days=365)
    _, everything = sweeper.plan_sweep(pipeline.table, 0, far_future, unsafe_grace=True)
    assert not [c for c in everything if c.path.endswith(".metadata.json")]
    assert not [c for c in everything if to_local_path(pipeline.table.metadata_location) == c.path]


def test_two_reachability_methods_agree_on_the_live_lake(pipeline):
    via_inspect = sweeper.reachable_via_inspect(pipeline.table)
    via_walk = sweeper.reachable_via_manifests(pipeline.table)
    assert via_inspect == via_walk
    assert sweeper.reachable_set(pipeline.table) == via_walk
    # 4 manifest lists + their manifests + live data files: the tag keeps the old small files.
    assert len(via_walk) == pipeline.sweep_manifest["reachable_files"]


def test_sweep_refuses_to_run_when_the_methods_disagree(pipeline, monkeypatch):
    real = sweeper.reachable_via_manifests
    monkeypatch.setattr(
        sweeper, "reachable_via_manifests", lambda t: real(t) - {next(iter(real(t)))}
    )
    with pytest.raises(sweeper.ReachabilityMismatch, match="disagree"):
        sweeper.plan_sweep(pipeline.table, GRACE_MINUTES, pipeline.now)


def test_deleting_candidates_leaves_every_retained_snapshot_readable(pipeline, swept):
    assert len(swept) == len(pipeline.candidates)
    assert not any(os.path.exists(p) for p in swept)
    young = next(x for x in pipeline.record["leftovers"] if x["young"])
    assert os.path.exists(young["path"])
    checked = verify.verify(
        load_table(pipeline.lake), pipeline.baseline, "sweep", expected_gone=set(pipeline.doomed)
    )
    assert checked == 4
    # A second sweep has nothing left to do except the still-young leftover.
    _, again = sweeper.plan_sweep(load_table(pipeline.lake), GRACE_MINUTES, pipeline.now)
    assert again == []


def test_safety_stop_refuses_a_reachable_candidate_and_changes_nothing(pipeline, swept):
    table = load_table(pipeline.lake)
    before = verify.capture(table)
    reachable_file = next(p for p in sorted(sweeper.reachable_set(table)) if p.endswith(".parquet"))
    victim = sweeper.Candidate(reachable_file, sweeper.REASON_DATA, 1, 10_000)
    decoy = Path(table_root(table)) / "data" / "decoy-orphan.parquet"
    decoy.write_bytes(b"x")
    os.utime(decoy, (1, 1))
    honest = sweeper.Candidate(str(decoy), sweeper.REASON_DATA, 1, 10_000)

    with pytest.raises(sweeper.SweepSafetyError, match="reachable"):
        sweeper.delete_candidates(table, [honest, victim])
    assert os.path.exists(reachable_file)
    assert decoy.exists(), "the whole list is checked before the first unlink"
    after = verify.capture(load_table(pipeline.lake))
    assert after.snapshots == before.snapshots
    decoy.unlink()
    assert lake_paths(pipeline.lake)["catalog_db"].exists()
