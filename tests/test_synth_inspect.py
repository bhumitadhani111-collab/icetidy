from __future__ import annotations

import os

from icetidy import inspector, planner, verify
from icetidy.lake import AUDIT_TAG, lake_paths, load_table, to_local_path
from icetidy.synth import SMALL, TESTS, simulate


def test_simulation_has_the_documented_shape(tests_lake):
    lake, record = tests_lake
    table = load_table(lake)
    assert len(table.snapshots()) == 120 + 3
    assert record["rows_total"] == 40 * 96 * 4 + 3 * TESTS.late_rows
    assert len(record["leftovers"]) == 5
    assert sum(1 for x in record["leftovers"] if x["young"]) == 1
    assert [a["kind"] for a in record["appends"]].count("late") == 3
    tag = table.metadata.refs[AUDIT_TAG]
    assert tag.snapshot_id == record["snapshot_ids"]["50"] == record["tag"]["snapshot_id"]


def test_inspect_file_counts_equal_the_writer_record(tests_lake):
    lake, record = tests_lake
    result = inspector.inspect_table(load_table(lake), target_bytes=65_536)
    counts = {p["partition"]: p["files"] for p in result["partitions"]}
    assert counts == record["files_per_day"]
    assert sum(counts.values()) == 123
    # Three late appends landed in the first day.
    first_day = min(counts)
    assert counts[first_day] == 30 + 3


def test_inspect_reports_table_wide_metadata(tests_lake):
    lake, _ = tests_lake
    table = load_table(lake)
    result = inspector.inspect_table(table, target_bytes=65_536)
    info = result["table"]
    assert info["snapshots"] == 123
    assert info["manifests"] == 123  # fast appends add one manifest per commit
    assert info["metadata_bytes"] == os.path.getsize(to_local_path(table.metadata_location))
    for p in result["partitions"]:
        assert sum(p["size_histogram"].values()) == p["files"]
        assert p["small_file_ratio"] == 1.0  # every micro-batch file is under a quarter of 64 KiB


def test_small_file_ratio_uses_a_quarter_of_the_target(tests_lake):
    lake, _ = tests_lake
    table = load_table(lake)
    sizes = sorted(f.size for f in inspector.list_files(table))
    median = sizes[len(sizes) // 2]
    target = median * 4 + 1  # a quarter of this is just above the median file
    result = inspector.inspect_table(table, target_bytes=target)
    small = sum(p["small_files"] for p in result["partitions"])
    assert small == sum(1 for s in sizes if s < target // 4)
    assert 0 < small < len(sizes)


def test_generator_is_deterministic_in_its_seed(tmp_path):
    first = simulate(tmp_path / "a", SMALL, seed=11)
    second = simulate(tmp_path / "b", SMALL, seed=11)
    other = simulate(tmp_path / "c", SMALL, seed=12)

    def head(lake):
        return verify.head_fingerprint(load_table(lake))

    assert head(tmp_path / "a") == head(tmp_path / "b")
    assert head(tmp_path / "a") != head(tmp_path / "c")
    assert first["rows_total"] == second["rows_total"] == other["rows_total"]


def test_access_log_makes_the_last_two_days_hot(tests_lake):
    lake, record = tests_lake
    reads = planner.load_access_log(lake_paths(lake)["access_log"])
    days = sorted(reads)
    assert [reads[d] for d in days] == [1, 1, 20, 20]
    assert days == sorted(record["files_per_day"])


def test_old_snapshot_reads_original_column_names_and_new_one_the_renamed(tests_lake):
    lake, record = tests_lake
    table = load_table(lake)
    before = table.scan(snapshot_id=record["snapshot_ids"]["50"]).to_arrow()
    after = table.scan(snapshot_id=record["snapshot_ids"]["61"]).to_arrow()
    assert "energy_wh" in before.column_names and "energy_wh_import" not in before.column_names
    assert "co2_ppm" not in before.column_names
    assert "energy_wh_import" in after.column_names and "energy_wh" not in after.column_names
    assert after.schema.field("occupancy").type == "int64"
    # Only the single append after the evolution (128 rows) carries co2; the 60 before it do not.
    assert after.column("co2_ppm").null_count == after.num_rows - 128 == 60 * 128


def test_leftovers_are_not_in_any_snapshot(tests_lake):
    lake, record = tests_lake
    table = load_table(lake)
    committed = {
        to_local_path(p) for p in table.inspect.all_files().column("file_path").to_pylist()
    }
    for item in record["leftovers"]:
        assert item["path"] not in committed
