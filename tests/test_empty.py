from __future__ import annotations

import json

from icetidy import inspector, sweeper
from icetidy import lake as lakemod
from icetidy.maintain import Options, run_maintenance


def test_maintenance_on_a_table_with_no_snapshots_is_a_clean_no_op(tmp_path):
    lake = tmp_path / "lake"
    table = lakemod.create_table(lake)
    assert inspector.inspect_table(table)["partitions"] == []

    report = run_maintenance(lake, Options(target_bytes=8192, budget_bytes=1 << 20, delete=True))
    assert report["before"]["files"] == report["after"]["files"] == 0
    assert report["compaction"] == [] and report["expired_snapshots"] == []
    assert report["verification"]["baseline_snapshots"] == 0
    assert json.loads(lakemod.lake_paths(lake)["report"].read_text())["sweep"]["candidates"] == []
    assert sweeper.reachable_set(lakemod.load_table(lake)) == set()
