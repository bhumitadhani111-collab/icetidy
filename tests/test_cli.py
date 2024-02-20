from __future__ import annotations

import json
import os

import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from icetidy import compactor, sweeper, verify
from icetidy.cli import app
from icetidy.lake import UnsupportedLake, lake_paths, load_table, to_local_path
from tests.conftest import has, sim_now, squash

runner = CliRunner()
NOW = "2026-12-31T00:00:00+00:00"


def now_iso(lake) -> str:
    return sim_now(lake).isoformat()


def run(*args: str):
    return runner.invoke(app, [str(a) for a in args])


@pytest.fixture
def cli_lake(tmp_path):
    lake = tmp_path / "lake"
    result = run("simulate", "--lake", lake, "--config", "small", "--seed", 5)
    assert result.exit_code == 0, result.output
    return lake


def test_simulate_refuses_to_overwrite_an_existing_lake(cli_lake):
    result = run("simulate", "--lake", cli_lake, "--config", "small")
    assert result.exit_code == 1
    assert has(result.output, "already holds a lake")


def test_simulate_rejects_unknown_config(tmp_path):
    result = run("simulate", "--lake", tmp_path / "x", "--config", "huge")
    assert result.exit_code == 1 and has(result.output, "unknown config")


def test_inspect_json_has_partitions_and_table_totals(cli_lake):
    result = run("inspect", "--lake", cli_lake, "--target-bytes", 8192, "--json")
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert [p["files"] for p in data["partitions"]] == [6 + 1, 6]
    assert data["table"]["snapshots"] == 13
    assert data["small_file_threshold_bytes"] == 2048


def test_inspect_table_output_lists_every_partition(cli_lake):
    result = run("inspect", "--lake", cli_lake, "--target-bytes", 8192)
    assert result.exit_code == 0
    assert squash(result.output).count("2026-") >= 2
    assert has(result.output, "snapshots 13")


def test_plan_json_is_byte_identical_across_cli_runs(cli_lake, tmp_path):
    args = ["plan", "--lake", cli_lake, "--target-bytes", 8192, "--now", NOW, "--json"]
    first, second = run(*args), run(*args)
    assert first.exit_code == 0 and first.output == second.output
    out = tmp_path / "plan.json"
    run(*args[:-1], "--out", out)
    assert out.read_text() == first.output


def test_compact_expire_sweep_run_individually_and_verify(cli_lake, tmp_path):
    plan_file = tmp_path / "plan.json"
    assert (
        run(
            "plan",
            "--lake",
            cli_lake,
            "--target-bytes",
            8192,
            "--quiet-minutes",
            5,
            "--now",
            now_iso(cli_lake),
            "--out",
            plan_file,
        ).exit_code
        == 0
    )
    compacted = run("compact", "--lake", cli_lake, "--plan", plan_file)
    assert compacted.exit_code == 0, compacted.output
    assert has(compacted.output, "verified 15 snapshots after compact")

    expired = run("expire", "--lake", cli_lake, "--retain-last", 2)
    assert expired.exit_code == 0, expired.output
    assert has(expired.output, "3 remain")

    manifest = tmp_path / "sweep.json"
    now = now_iso(cli_lake)
    dry = run("sweep", "--lake", cli_lake, "--grace-minutes", 10, "--now", now, "--out", manifest)
    assert dry.exit_code == 0, dry.output
    data = json.loads(manifest.read_text())
    assert data["dry_run"] is True and data["candidates"]
    assert {c["reason"] for c in data["candidates"]} <= {
        sweeper.REASON_DATA,
        sweeper.REASON_MANIFEST,
        sweeper.REASON_MANIFEST_LIST,
    }
    for item in data["candidates"]:
        assert os.path.exists(os.path.join(data["table_location"], item["path"]))

    wet = run(
        "sweep",
        "--lake",
        cli_lake,
        "--grace-minutes",
        10,
        "--now",
        now,
        "--delete",
        "--out",
        manifest,
    )
    assert wet.exit_code == 0, wet.output
    assert not any(
        os.path.exists(os.path.join(data["table_location"], c["path"])) for c in data["candidates"]
    )


def test_expire_by_id_of_the_tag_exits_non_zero(cli_lake):
    tag_id = load_table(cli_lake).metadata.refs["audit-month-end"].snapshot_id
    result = run("expire", "--lake", cli_lake, "--snapshot-id", tag_id)
    assert result.exit_code == 1
    assert has(result.output, "audit-month-end")


def test_sweep_exits_non_zero_when_a_reachable_file_is_among_the_candidates(cli_lake, monkeypatch):
    table = load_table(cli_lake)
    before = verify.capture(table)
    reachable = sorted(sweeper.reachable_set(table))[-1]
    real = sweeper.find_candidates

    def poisoned(tbl, grace, now=None):
        candidates, young, left_alone, count = real(tbl, grace, now)
        return (
            [*candidates, sweeper.Candidate(reachable, sweeper.REASON_DATA, 1, 99_999)],
            young,
            left_alone,
            count,
        )

    monkeypatch.setattr(sweeper, "find_candidates", poisoned)
    result = run(
        "sweep", "--lake", cli_lake, "--delete", "--grace-minutes", 10, "--now", now_iso(cli_lake)
    )
    assert result.exit_code == 1
    assert has(result.output, "reachable")
    assert os.path.exists(reachable)
    after = verify.capture(load_table(cli_lake))
    assert after.snapshots == before.snapshots


def test_maintain_then_report(cli_lake):
    assert run("report", "--lake", cli_lake).exit_code == 1  # nothing recorded yet
    result = run(
        "maintain",
        "--lake",
        cli_lake,
        "--target-bytes",
        8192,
        "--quiet-minutes",
        5,
        "--now",
        now_iso(cli_lake),
        "--grace-minutes",
        10,
        "--delete",
    )
    assert result.exit_code == 0, result.output
    stored = json.loads(lake_paths(cli_lake)["report"].read_text())
    assert stored["before"]["files"] > stored["after"]["files"]
    assert stored["before"]["snapshots"] == 13 and stored["after"]["snapshots"] == 4
    assert [s["step"] for s in stored["verification"]["steps"]] == ["compact", "expire", "sweep"]
    again = run("report", "--lake", cli_lake)
    assert again.exit_code == 0 and has(again.output, "Before / after")
    as_json = run("report", "--lake", cli_lake, "--json")
    assert json.loads(as_json.output) == stored


def test_maintain_stops_at_first_mismatch_and_names_the_snapshot(cli_lake, monkeypatch):
    real = compactor.compact

    def compact_then_corrupt(table, plan, **kwargs):
        outcome = real(table, plan, **kwargs)
        # A buggy step: a file the old snapshots still read is rewritten with a row dropped.
        old = next(iter(plan["partitions"][0]["groups"][0]["files"]))["path"]
        victim = to_local_path(old)
        pq.write_table(pq.read_table(victim).slice(1), victim)
        return outcome

    monkeypatch.setattr(compactor, "compact", compact_then_corrupt)
    result = run(
        "maintain",
        "--lake",
        cli_lake,
        "--target-bytes",
        8192,
        "--quiet-minutes",
        5,
        "--now",
        now_iso(cli_lake),
        "--grace-minutes",
        10,
        "--delete",
    )
    assert result.exit_code == 1
    assert has(result.output, "verification failed after compact")
    assert has(result.output, "snapshot ")
    assert not lake_paths(cli_lake)["report"].exists()
    # The later steps never ran: nothing was expired.
    assert len(load_table(cli_lake).snapshots()) > 4


def test_maintain_dry_run_deletes_nothing(cli_lake):
    table = load_table(cli_lake)
    root = to_local_path(table.location())
    count = sum(len(f) for _, _, f in os.walk(root))
    result = run(
        "maintain",
        "--lake",
        cli_lake,
        "--target-bytes",
        8192,
        "--quiet-minutes",
        5,
        "--now",
        now_iso(cli_lake),
        "--grace-minutes",
        10,
    )
    assert result.exit_code == 0, result.output
    stored = json.loads(lake_paths(cli_lake)["report"].read_text())
    assert stored["sweep"]["dry_run"] is True and stored["sweep"]["deleted"] == 0
    after = sum(len(f) for _, _, f in os.walk(root))
    assert after >= count - 1  # compaction and expiry added files; the sweep removed none


def leftover_paths(lake) -> list[str]:
    record = json.loads(lake_paths(lake)["simulation"].read_text())
    return [x["path"] for x in record["leftovers"] if not x["young"]]


@pytest.mark.parametrize("minutes", [0, -3, 4])
def test_sweep_delete_below_the_grace_floor_is_refused_and_deletes_nothing(cli_lake, minutes):
    result = run(
        "sweep",
        "--lake",
        cli_lake,
        "--delete",
        "--grace-minutes",
        minutes,
        "--now",
        now_iso(cli_lake),
    )
    assert result.exit_code == 1
    assert has(result.output, "unsafe-grace")
    assert "Traceback" not in result.output
    assert all(os.path.exists(p) for p in leftover_paths(cli_lake))


def test_unsafe_grace_override_allows_a_zero_window(cli_lake):
    result = run(
        "sweep",
        "--lake",
        cli_lake,
        "--delete",
        "--grace-minutes",
        0,
        "--unsafe-grace",
        "--now",
        now_iso(cli_lake),
    )
    assert result.exit_code == 0, result.output
    assert not any(os.path.exists(p) for p in leftover_paths(cli_lake))


def test_quiet_window_below_the_floor_is_refused_by_plan_compact_and_maintain(cli_lake):
    for command in ("plan", "compact", "maintain"):
        result = run(command, "--lake", cli_lake, "--target-bytes", 8192, "--quiet-minutes", 0)
        assert result.exit_code == 1, command
        assert has(result.output, "unsafe-grace"), command
    # Nothing was compacted by the refused runs.
    assert len(load_table(cli_lake).snapshots()) == 13
    allowed = run(
        "plan",
        "--lake",
        cli_lake,
        "--target-bytes",
        8192,
        "--quiet-minutes",
        0,
        "--unsafe-grace",
        "--now",
        now_iso(cli_lake),
    )
    assert allowed.exit_code == 0, allowed.output


def test_maintain_grace_floor_applies_before_anything_runs(cli_lake):
    result = run("maintain", "--lake", cli_lake, "--target-bytes", 8192, "--grace-minutes", 1)
    assert result.exit_code == 1 and has(result.output, "unsafe-grace")
    assert len(load_table(cli_lake).snapshots()) == 13
    assert not lake_paths(cli_lake)["report"].exists()


def maintain_args(lake, *extra):
    return (
        "maintain",
        "--lake",
        lake,
        "--target-bytes",
        8192,
        "--quiet-minutes",
        5,
        "--grace-minutes",
        10,
        "--now",
        now_iso(lake),
        *extra,
    )


def test_maintain_reports_a_compaction_error_without_a_traceback(cli_lake, monkeypatch):
    real = pq.write_table
    monkeypatch.setattr(
        "icetidy.parquetio.pq.write_table", lambda t, w, **kw: real(t.slice(1), w, **kw)
    )
    result = run(*maintain_args(cli_lake))
    assert result.exit_code == 1
    assert has(result.output, "CompactionError") and has(result.output, "rewritten group holds")
    assert "Traceback" not in result.output
    assert len(load_table(cli_lake).snapshots()) == 13


def test_maintain_reports_a_plan_error_cleanly(cli_lake):
    result = run("maintain", "--lake", cli_lake, "--target-bytes", 0, "--quiet-minutes", 5)
    assert result.exit_code == 1
    assert has(result.output, "target size must be positive")
    assert "Traceback" not in result.output
    plan = run("plan", "--lake", cli_lake, "--target-bytes", 0)
    assert plan.exit_code == 1 and has(plan.output, "target size must be positive")
    assert run("inspect", "--lake", cli_lake, "--target-bytes", 0).exit_code == 1


def test_maintain_reports_a_non_local_lake_cleanly(cli_lake, monkeypatch):
    def refuse(uri):
        raise UnsupportedLake(f"icetidy only maintains local file lakes, got {uri!r}")

    monkeypatch.setattr(sweeper, "to_local_path", refuse)
    result = run(*maintain_args(cli_lake))
    assert result.exit_code == 1
    assert has(result.output, "UnsupportedLake") and has(result.output, "local file lakes")
    assert "Traceback" not in result.output
    assert not lake_paths(cli_lake)["report"].exists()


def test_commands_on_a_missing_lake_fail_cleanly(tmp_path):
    missing = tmp_path / "nothing-here"
    for command in ("inspect", "plan", "maintain", "sweep", "expire", "compact"):
        result = run(command, "--lake", missing)
        assert result.exit_code == 1, command
        assert has(result.output, "error:"), command
        assert has(result.output, "no lake at"), command
        assert result.output.lstrip().startswith("error:"), command  # a message, not a trace
        assert "site-packages" not in result.output, command
        assert "Traceback" not in result.output, command
    assert not missing.exists(), "looking for a lake must not create one"
