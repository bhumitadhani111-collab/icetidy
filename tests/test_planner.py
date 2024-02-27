from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from icetidy.inspector import FileInfo
from icetidy.planner import PlanError, build_plan, dump_plan, ffd_groups, load_access_log

KB = 1000
NOW = datetime(2026, 3, 6, 12, 0, tzinfo=UTC)
OLD = NOW - timedelta(days=2)


def make_files(partition: str, sizes: list[int], written=OLD) -> list[FileInfo]:
    return [
        FileInfo(f"{partition}/f{i:02d}-{s}.parquet", partition, s, 10, written)
        for i, s in enumerate(sizes)
    ]


def plan(files, reads, *, budget=10**9, quiet=30, target=100 * KB):
    return build_plan(
        files, reads, target_bytes=target, budget_bytes=budget, quiet_minutes=quiet, now=NOW
    )


def sizes_of(groups):
    return [[size for _, size in g] for g in groups]


def test_ffd_matches_hand_worked_groups():
    files = [(f"f{s}", s * KB) for s in (90, 60, 50, 40, 30, 20, 10)]
    groups = ffd_groups(files, 100 * KB)
    assert sizes_of(groups) == [[90 * KB, 10 * KB], [60 * KB, 40 * KB], [50 * KB, 30 * KB, 20 * KB]]


def test_file_at_or_above_target_stays_alone():
    files = [("big", 100 * KB), ("huge", 400 * KB), ("a", 30 * KB), ("b", 40 * KB)]
    groups = ffd_groups(files, 100 * KB)
    assert sizes_of(groups) == [[40 * KB, 30 * KB]]
    assert "big" not in [name for g in groups for name, _ in g]


def test_single_file_groups_are_dropped():
    # 70 and 60 cannot share a bin, so each would be a group of one: nothing to do.
    assert ffd_groups([("a", 70 * KB), ("b", 60 * KB)], 100 * KB) == []


def test_ffd_never_exceeds_target_and_uses_each_file_once():
    sizes = [(f"f{i}", 1 + (i * 37) % 95) for i in range(200)]
    groups = ffd_groups(sizes, 100)
    flat = [name for g in groups for name, _ in g]
    assert len(flat) == len(set(flat))
    assert all(sum(size for _, size in g) <= 100 and len(g) > 1 for g in groups)


def test_ffd_is_deterministic_under_input_order():
    files = [(f"f{i}", 10 + i % 7) for i in range(40)]
    assert ffd_groups(files, 60) == ffd_groups(list(reversed(files)), 60)


def test_hot_partition_is_chosen_before_cold_one_at_equal_file_counts():
    sizes = [20 * KB] * 10
    files = make_files("2026-03-03", sizes) + make_files("2026-03-04", sizes)
    reads = {"2026-03-03": 1, "2026-03-04": 20}
    both = plan(files, reads)
    assert both["selected"] == ["2026-03-04", "2026-03-03"]
    # With room for only one partition, the hot one wins.
    one = plan(files, reads, budget=200 * KB)
    assert one["selected"] == ["2026-03-04"]
    cold = next(p for p in one["partitions"] if p["partition"] == "2026-03-03")
    assert cold["status"] == "over_budget"


def test_budget_below_smallest_partition_selects_nothing():
    files = make_files("2026-03-03", [20 * KB] * 6) + make_files("2026-03-04", [30 * KB] * 4)
    smallest = min(p["bytes_rewritten"] for p in plan(files, {})["partitions"])
    result = plan(files, {}, budget=smallest - 1)
    assert result["selected"] == []
    assert result["bytes_selected"] == 0
    assert {p["status"] for p in result["partitions"]} == {"over_budget"}


def test_greedy_skips_what_does_not_fit_but_keeps_filling():
    big = make_files("2026-03-01", [25 * KB] * 8)  # rewrites 200 KB
    small = make_files("2026-03-02", [25 * KB] * 4)  # rewrites 100 KB
    result = plan(big + small, {"2026-03-01": 5, "2026-03-02": 1}, budget=150 * KB)
    assert result["selected"] == ["2026-03-02"]
    assert result["bytes_selected"] == 100 * KB


def test_benefit_and_cost_follow_the_definition():
    files = make_files(
        "2026-03-05", [60 * KB, 40 * KB, 50 * KB, 30 * KB, 20 * KB, 90 * KB, 10 * KB]
    )
    entry = plan(files, {"2026-03-05": 4})["partitions"][0]
    assert entry["files_before"] == 7
    assert entry["files_in_groups"] == 7
    assert len(entry["groups"]) == 3
    assert entry["files_avoided"] == 4
    assert entry["benefit"] == 16  # 4 files avoided x 4 reads/day
    assert entry["bytes_rewritten"] == 300 * KB
    assert entry["files_after"] == 3


def test_quiet_partition_is_skipped_even_if_it_is_the_best_one():
    files = make_files("2026-03-05", [20 * KB] * 8, written=NOW - timedelta(minutes=5))
    files += make_files("2026-03-04", [20 * KB] * 8)
    result = plan(files, {"2026-03-05": 50, "2026-03-04": 1}, quiet=30)
    assert result["selected"] == ["2026-03-04"]
    status = {p["partition"]: p["status"] for p in result["partitions"]}
    assert status["2026-03-05"] == "skipped_quiet"
    # The same partition is fair game once it has been quiet long enough.
    later = plan(files, {"2026-03-05": 50, "2026-03-04": 1}, quiet=3)
    assert later["selected"] == ["2026-03-05", "2026-03-04"]


def test_partition_with_nothing_to_merge_is_reported_not_selected():
    files = make_files("2026-03-02", [150 * KB, 120 * KB])
    entry = plan(files, {})["partitions"][0]
    assert entry["status"] == "nothing_to_merge"
    assert entry["groups"] == []


def test_plan_json_is_byte_identical_across_runs():
    files = make_files("2026-03-03", [20 * KB] * 7) + make_files("2026-03-04", [15 * KB] * 9)
    reads = {"2026-03-03": 2, "2026-03-04": 20}
    first = dump_plan(plan(files, reads))
    second = dump_plan(plan(list(reversed(files)), reads))
    assert first == second


def test_unknown_partitions_default_to_one_read_per_day():
    files = make_files("2026-03-03", [20 * KB] * 4)
    assert plan(files, {})["partitions"][0]["reads_per_day"] == 1


def test_invalid_target_is_rejected():
    with pytest.raises(PlanError):
        plan([], {}, target=0)


def test_access_log_parsing(tmp_path):
    path = tmp_path / "log.csv"
    path.write_text("partition_day,reads_per_day\n2026-03-01,1\n2026-03-02,20\n")
    assert load_access_log(path) == {"2026-03-01": 1.0, "2026-03-02": 20.0}
    assert load_access_log(tmp_path / "missing.csv") == {}
