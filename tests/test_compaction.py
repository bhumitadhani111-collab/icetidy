from __future__ import annotations

import os
from collections import Counter

import pyarrow.parquet as pq
import pytest
from pyiceberg.exceptions import CommitFailedException

from icetidy import compactor, inspector, planner, verify
from icetidy.lake import load_table, to_local_path
from tests.conftest import plan_for


def test_plan_selects_cold_days_and_skips_the_day_still_being_written(pipeline):
    plan = pipeline.plan
    by_day = {p["partition"]: p for p in plan["partitions"]}
    days = sorted(by_day)
    assert by_day[days[3]]["status"] == "skipped_quiet"
    assert sorted(plan["selected"]) == days[:3]
    # Day 3 is read 20 times a day, so it outranks the once-a-day days 1 and 2.
    assert plan["selected"][0] == days[2]
    assert by_day[days[2]]["benefit_per_mib"] > 10 * by_day[days[0]]["benefit_per_mib"]


def test_compaction_adds_exactly_one_snapshot_per_compacted_partition(pipeline):
    committed = pipeline.outcome.committed
    assert len(committed) == 3
    assert len(pipeline.compaction_ids) == 3
    assert len(set(pipeline.compaction_ids)) == 3
    assert len(pipeline.baseline.snapshots) == 123 + 3
    originals = set(pipeline.record["snapshot_ids"].values())
    assert not originals & set(pipeline.compaction_ids)
    for snapshot_id in pipeline.compaction_ids:
        snap = pipeline.table.snapshot_by_id(snapshot_id)
        assert snap.summary.operation.value == "overwrite"


def test_file_count_drops_by_files_in_groups_minus_groups(pipeline):
    before = Counter(f.partition for f in pipeline.files_before)
    after = Counter(f.partition for f in inspector.list_files(pipeline.table))
    for entry in pipeline.plan["partitions"]:
        name = entry["partition"]
        if entry["status"] == "selected":
            in_groups = sum(len(g["files"]) for g in entry["groups"])
            expected = in_groups - len(entry["groups"])
            assert before[name] - after[name] == expected
        else:
            assert before[name] == after[name]


def test_current_snapshot_keeps_row_count_and_checksum(pipeline):
    assert pipeline.outcome.head_before == pipeline.baseline.head
    assert pipeline.outcome.head_after == pipeline.baseline.head
    assert pipeline.baseline.head.rows == pipeline.record["rows_total"]


def test_all_123_snapshots_from_before_compaction_read_identically_right_after_it(pipeline):
    originals = list(pipeline.record["snapshot_ids"].values())
    assert len(originals) == 123
    # Fingerprints re-read from disk straight after compaction (before any expiry), compared with
    # the ones captured before maintenance started.
    for snapshot_id in originals:
        assert pipeline.after_compaction[snapshot_id] == pipeline.baseline.snapshots[snapshot_id]
    assert len({pipeline.after_compaction[s] for s in originals}) == 123  # all distinct states
    assert set(pipeline.after_compaction) == set(originals) | set(pipeline.compaction_ids)
    assert {pipeline.after_compaction[s] for s in pipeline.compaction_ids} == {
        pipeline.baseline.head
    }


def test_snapshots_still_retained_after_expiry_read_identically(pipeline):
    checked = verify.verify(
        pipeline.table, pipeline.baseline, "after pipeline", expected_gone=set(pipeline.doomed)
    )
    assert checked == len(pipeline.retained) == 4


def test_rewritten_files_are_larger_than_the_micro_batch_files_they_replace(pipeline):
    originals = {f.path: f for f in pipeline.files_before}
    after = {f.path: f for f in inspector.list_files(pipeline.table)}
    for entry in pipeline.plan["partitions"]:
        if entry["status"] != "selected":
            continue
        replaced = [originals[f["path"]] for g in entry["groups"] for f in g["files"]]
        assert not {f.path for f in replaced} & set(after)
        new = [
            f
            for f in after.values()
            if f.partition == entry["partition"] and f.path not in originals
        ]
        assert len(new) == len(entry["groups"])
        assert sum(f.records for f in new) == sum(f.records for f in replaced)
        mean_old = sum(f.size for f in replaced) / len(replaced)
        assert sum(f.size for f in new) / len(new) > 2 * mean_old


def test_schema_spanning_day_gets_null_co2_for_old_rows_and_long_occupancy(pipeline):
    table = pipeline.table
    first_day = min(f.partition for f in inspector.list_files(table))
    rows = table.scan(row_filter=f"reading_ts < '{first_day}T23:59:59+00:00'").to_arrow()
    sensors = rows.column("sensor_id").to_pylist()
    co2 = rows.column("co2_ppm").to_pylist()
    old = [c for s, c in zip(sensors, co2, strict=True) if s.endswith("-s1")]
    late = [c for s, c in zip(sensors, co2, strict=True) if s.endswith("-s2")]
    assert len(old) == 40 * 96 and all(c is None for c in old)
    assert len(late) == 48 and all(c is not None for c in late)
    paths = [f.path for f in inspector.list_files(table) if f.partition == first_day]
    for path in paths:
        assert pq.read_schema(to_local_path(path)).field("occupancy").type == "int64"


def test_tagged_snapshot_still_reads_pre_rename_columns_after_compaction(pipeline):
    tag_id = pipeline.record["tag"]["snapshot_id"]
    rows = pipeline.table.scan(snapshot_id=tag_id).to_arrow()
    assert "energy_wh" in rows.column_names
    assert rows.num_rows == pipeline.baseline.snapshots[tag_id].rows


def test_stale_plan_is_skipped_not_forced(small_lake):
    lake, _ = small_lake
    table = load_table(lake)
    plan = plan_for(lake, table, target=8192, quiet=0)
    # A writer commits and the planned files are rewritten by someone else first.
    compactor.compact(table, plan, check_head=False)
    again = compactor.compact(table, plan, check_head=False)
    assert [p.status for p in again.partitions] == ["skipped_stale"] * len(again.partitions)
    assert again.partitions and again.committed == []


def test_failed_commit_leaves_files_for_the_sweep(small_lake, monkeypatch):
    lake, _ = small_lake
    table = load_table(lake)
    plan = plan_for(lake, table, target=8192, quiet=0)
    before = verify.capture(table)

    def refuse(*args, **kwargs):
        raise CommitFailedException("another writer won")

    monkeypatch.setattr("pyiceberg.table.Transaction.commit_transaction", refuse)
    outcome = compactor.compact(table, plan, check_head=False)
    monkeypatch.undo()
    assert outcome.committed == []
    assert {p.status for p in outcome.partitions} == {"commit_failed"}
    assert outcome.uncommitted_files
    for path in outcome.uncommitted_files:
        assert os.path.exists(to_local_path(path))
    # The table did not change: still the same snapshots, identical checksums.
    assert verify.verify(load_table(lake), before, "failed compact") == len(before.snapshots)


def test_compaction_refuses_to_commit_rows_that_differ(small_lake, monkeypatch):
    lake, _ = small_lake
    table = load_table(lake)
    plan = plan_for(lake, table, target=8192, quiet=0)
    real = pq.write_table

    def drop_a_row(tbl, where, **kwargs):
        return real(tbl.slice(1), where, **kwargs)

    monkeypatch.setattr("icetidy.parquetio.pq.write_table", drop_a_row)
    with pytest.raises(compactor.CompactionError, match="rewritten group holds"):
        compactor.compact(table, plan, check_head=False)
    monkeypatch.undo()
    assert len(load_table(lake).snapshots()) == len(table.snapshots())


def test_plan_for_untouched_small_lake_is_stable(small_lake):
    lake, _ = small_lake
    first = planner.dump_plan(plan_for(lake, load_table(lake), target=8192, quiet=0))
    again = planner.dump_plan(plan_for(lake, load_table(lake), target=8192, quiet=0))
    assert first == again
