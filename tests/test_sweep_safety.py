from __future__ import annotations

import os
import uuid
from datetime import timedelta
from pathlib import Path

import pytest
from pyiceberg.table.statistics import PartitionStatisticsFile, StatisticsFile
from pyiceberg.table.update import SetPartitionStatisticsUpdate

from icetidy import safety, sweeper
from icetidy.lake import load_table, table_root, to_local_path
from tests.conftest import GRACE_MINUTES, sim_now


def age(path: Path, lake: Path, minutes: int) -> None:
    stamp = (sim_now(lake) - timedelta(minutes=minutes)).timestamp()
    os.utime(path, (stamp, stamp))


def plant(root: Path, relative: str, lake: Path, minutes: int = 600) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"not an iceberg file")
    age(path, lake, minutes)
    return path


def candidate_paths(table, lake) -> set[str]:
    _, candidates = sweeper.plan_sweep(table, GRACE_MINUTES, sim_now(lake))
    return {c.path for c in candidates}


def test_files_named_by_table_metadata_statistics_are_reachable(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    root = table_root(table)
    # An old file in data/ would be an ordinary orphan, except that the metadata names it.
    stats = plant(root, f"data/{uuid.uuid4()}.stats", lake)
    part_stats = plant(root, f"data/partition-stats-{uuid.uuid4()}.parquet", lake)
    snapshot_id = table.current_snapshot().snapshot_id
    with table.update_statistics() as update:
        update.set_statistics(
            StatisticsFile(
                **{
                    "snapshot-id": snapshot_id,
                    "statistics-path": f"file://{stats}",
                    "file-size-in-bytes": 19,
                    "file-footer-size-in-bytes": 1,
                    "blob-metadata": [],
                }
            )
        )
    table.refresh()
    update = SetPartitionStatisticsUpdate(
        partition_statistics=PartitionStatisticsFile(
            **{
                "snapshot-id": snapshot_id,
                "statistics-path": f"file://{part_stats}",
                "file-size-in-bytes": 19,
            }
        )
    )
    with table.transaction() as txn:
        txn._apply((update,))  # no public API sets partition statistics in this version
    table = load_table(lake)
    assert table.metadata.statistics and table.metadata.partition_statistics

    via_inspect = {os.path.realpath(p) for p in sweeper.reachable_via_inspect(table)}
    via_walk = {os.path.realpath(p) for p in sweeper.reachable_via_manifests(table)}
    assert str(stats) in via_inspect and str(stats) in via_walk
    assert str(part_stats) in via_inspect and str(part_stats) in via_walk
    found = candidate_paths(table, lake)
    assert str(stats) not in found and str(part_stats) not in found
    # The planted leftovers from the writer record are still found, so the sweep did run.
    assert {x["path"] for x in record["leftovers"] if not x["young"]} <= found


def test_unreferenced_files_outside_data_and_manifests_are_reported_not_deleted(small_lake):
    lake, _ = small_lake
    table = load_table(lake)
    root = table_root(table)
    notes = plant(root, "metadata/notes.txt", lake)
    stray = plant(root, "stray/file.bin", lake)
    puffin = plant(root, "metadata/orphan-stats.puffin", lake)

    manifest, candidates = sweeper.plan_sweep(table, GRACE_MINUTES, sim_now(lake))
    paths = {c.path for c in candidates}
    assert not paths & {str(notes), str(stray), str(puffin)}
    reported = {item["path"] for item in manifest["unreferenced_not_deleted"]}
    assert reported == {
        "metadata/notes.txt",
        "stray/file.bin",
        "metadata/orphan-stats.puffin",
    }

    sweeper.delete_candidates(table, candidates)
    assert notes.exists() and stray.exists() and puffin.exists()


def test_dotdot_candidate_cannot_pose_as_a_data_file(small_lake):
    lake, _ = small_lake
    table = load_table(lake)
    root = table_root(table)
    notes = plant(root, "metadata/notes.txt", lake)
    sneaky = root / "data" / ".." / "metadata" / "notes.txt"
    assert sneaky.exists() and sneaky.resolve() == notes
    assert not sweeper.is_deletable(sneaky, root)
    with pytest.raises(sweeper.SweepSafetyError, match="unmanaged"):
        sweeper.delete_candidates(
            table, [sweeper.Candidate(str(sneaky), sweeper.REASON_DATA, 1, 600)]
        )
    assert notes.exists()
    # The same spelling of a file that really is under data/ is judged by where it resolves.
    honest = plant(root, "data/real.parquet", lake)
    spelled = root / "metadata" / ".." / "data" / "real.parquet"
    assert sweeper.is_deletable(spelled, root)
    sweeper.delete_candidates(table, [sweeper.Candidate(str(spelled), sweeper.REASON_DATA, 1, 600)])
    assert not honest.exists()


def test_delete_refuses_a_candidate_that_is_not_data_or_manifest_avro(small_lake):
    lake, _ = small_lake
    table = load_table(lake)
    root = table_root(table)
    honest = plant(root, f"data/{uuid.uuid4()}.parquet", lake)
    notes = plant(root, "metadata/notes.txt", lake)
    bad = sweeper.Candidate(str(notes), sweeper.REASON_OTHER, 1, 600)
    ok = sweeper.Candidate(str(honest), sweeper.REASON_DATA, 1, 600)
    with pytest.raises(sweeper.SweepSafetyError, match="unmanaged"):
        sweeper.delete_candidates(table, [ok, bad])
    assert honest.exists() and notes.exists()
    # Metadata JSON is refused too, even when someone lists it by hand.
    current = Path(to_local_path(table.metadata_location))
    with pytest.raises(sweeper.SweepSafetyError):
        sweeper.delete_candidates(table, [sweeper.Candidate(str(current), "x", 1, 600)])
    assert current.exists()


def test_symlinked_table_root_gives_the_same_candidates_as_the_real_one(
    small_lake, tmp_path, monkeypatch
):
    lake, _ = small_lake
    table = load_table(lake)
    real_root = table_root(table)
    expected = candidate_paths(table, lake)
    assert expected and len(expected) < 13  # not "everything looks unreferenced"

    link = tmp_path / "linked-root"
    link.symlink_to(real_root, target_is_directory=True)
    monkeypatch.setattr(sweeper, "table_root", lambda _table: link)
    via_link = candidate_paths(load_table(lake), lake)
    assert via_link == expected
    assert all(Path(p).is_relative_to(os.path.realpath(real_root)) for p in via_link)


def test_sweep_refuses_when_a_referenced_path_resolves_outside_the_table_root(
    small_lake, tmp_path, monkeypatch
):
    lake, _ = small_lake
    table = load_table(lake)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.setattr(sweeper, "table_root", lambda _table: elsewhere)
    with pytest.raises(sweeper.UnsafeLayout, match="outside the table location"):
        sweeper.plan_sweep(table, GRACE_MINUTES, sim_now(lake))


def test_sweep_refuses_when_a_referenced_file_is_missing_on_disk(small_lake):
    lake, _ = small_lake
    table = load_table(lake)
    victim = table.inspect.files().column("file_path").to_pylist()[0]
    os.unlink(to_local_path(victim))
    with pytest.raises(sweeper.UnsafeLayout, match="does not exist on disk"):
        sweeper.plan_sweep(table, GRACE_MINUTES, sim_now(lake))


def test_symlinks_inside_the_table_are_never_deleted(small_lake, tmp_path):
    lake, _ = small_lake
    table = load_table(lake)
    root = table_root(table)
    target = tmp_path / "outside.bin"
    target.write_bytes(b"x")
    link = root / "data" / "pointer.parquet"
    link.symlink_to(target)
    manifest, candidates = sweeper.plan_sweep(table, GRACE_MINUTES, sim_now(lake))
    assert str(link) not in {c.path for c in candidates}
    assert "data/pointer.parquet" in {i["path"] for i in manifest["unreferenced_not_deleted"]}
    sweeper.delete_candidates(table, candidates)
    assert link.is_symlink() and target.exists()


@pytest.mark.parametrize("minutes", [0, -1, 4])
def test_grace_below_the_floor_is_refused(small_lake, minutes):
    lake, _ = small_lake
    with pytest.raises(safety.UnsafeWindow, match="unsafe-grace"):
        sweeper.plan_sweep(load_table(lake), minutes, sim_now(lake))


def test_grace_at_the_floor_and_the_unsafe_override_are_accepted(small_lake):
    lake, _ = small_lake
    table = load_table(lake)
    sweeper.plan_sweep(table, safety.MIN_WINDOW_MINUTES, sim_now(lake))
    sweeper.plan_sweep(table, 0, sim_now(lake), unsafe_grace=True)
