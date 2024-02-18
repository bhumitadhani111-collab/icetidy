"""Seeded building-sensor telemetry and the micro-batch writer that makes the lake messy.

The writer reproduces what a streaming job does to an Iceberg table: one tiny Parquet file and one
snapshot per micro-batch, a few late batches landing in an old day, a schema change halfway
through, an audit tag on an early snapshot, and Parquet files left behind by a crashed writer.
Every fact the maintenance code has to recover is written to ``simulation.json``.
"""

from __future__ import annotations

import csv
import json
import math
import os
import random
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pyarrow as pa
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.table import Table
from pyiceberg.types import IntegerType, LongType

from icetidy import lake as lakemod
from icetidy.clock import SimClock, patched_snapshot_clock
from icetidy.parquetio import write_data_file

LAST_COMMIT_BEFORE_ANCHOR = timedelta(minutes=15)
LATE_APPEND_DELAY = timedelta(minutes=5)
YOUNG_LEFTOVER_AGE = timedelta(minutes=3)


@dataclass(frozen=True)
class SynthConfig:
    name: str
    buildings: int
    days: int
    appends: int  # regular micro-batches, spread evenly over the days
    late_after: tuple[int, ...]  # a late append into day 1 follows these regular appends
    evolve_after: int  # schema evolution after this many commits
    tag_at: int  # the audit tag lands on the snapshot of this commit
    hot_days: int  # the last N days are read often
    old_leftover_hours: tuple[int, ...] = (50, 72, 30, 26)
    interval_minutes: int = 15
    late_rows: int = 16
    hot_reads: int = 20
    cold_reads: int = 1

    @property
    def batches_per_day(self) -> int:
        return self.appends // self.days


TESTS = SynthConfig(
    name="tests",
    buildings=40,
    days=4,
    appends=120,
    late_after=(70, 90, 110),
    evolve_after=60,
    tag_at=50,
    hot_days=2,
)
DEMO = SynthConfig(
    name="demo",
    buildings=40,
    days=10,
    appends=600,
    late_after=(350, 450, 550),
    evolve_after=300,
    tag_at=250,
    hot_days=2,
)
# A few seconds to build: enough structure for a smoke run (two days, one tag, one late append).
SMALL = SynthConfig(
    name="small",
    buildings=4,
    days=2,
    appends=12,
    late_after=(6,),
    evolve_after=4,
    tag_at=3,
    hot_days=1,
    late_rows=4,
)
CONFIGS = {"small": SMALL, "tests": TESTS, "demo": DEMO}


def building_id(index: int) -> str:
    return f"B{index + 1:03d}"


def readings_for_day(cfg: SynthConfig, seed: int, day_index: int, start: date) -> list[dict]:
    """All readings of one day, ordered by (timestamp, building). Deterministic in the seed."""
    rng = random.Random(f"icetidy-{seed}-{day_index}")
    day_start = datetime.combine(start + timedelta(days=day_index), time(0), tzinfo=UTC)
    slots = 24 * 60 // cfg.interval_minutes
    profile = [
        (
            18.0 + 4.0 * (b % 5) / 4,  # base temperature
            20 + 15 * (b % 7),  # occupant capacity
            2000 + 350 * (b % 9),  # idle load in Wh per interval
        )
        for b in range(cfg.buildings)
    ]
    rows = []
    for slot in range(slots):
        ts = day_start + timedelta(minutes=cfg.interval_minutes * slot)
        hour = ts.hour + ts.minute / 60
        working = 1.0 if 7 <= hour < 19 and ts.weekday() < 5 else 0.1
        for b in range(cfg.buildings):
            base_temp, capacity, idle = profile[b]
            occupancy = max(0, round(capacity * working * rng.uniform(0.4, 1.0)))
            temperature = base_temp + 2.5 * math.sin((hour - 9) / 24 * 2 * math.pi)
            temperature += rng.gauss(0, 0.3)
            rows.append(
                {
                    "building_id": building_id(b),
                    "sensor_id": f"{building_id(b)}-s1",
                    "reading_ts": ts,
                    "temperature_c": round(temperature, 2),
                    "occupancy": occupancy,
                    "energy_wh": idle + occupancy * 38 + rng.randint(0, 400),
                    "co2_ppm": 420 + occupancy * 7 + rng.randint(0, 40),
                }
            )
    return rows


def late_rows_for(cfg: SynthConfig, seed: int, k: int, start: date) -> list[dict]:
    """Backfilled readings from a second sensor that was offline during day 1."""
    day = readings_for_day(cfg, seed, 0, start)
    per = cfg.late_rows
    first = (k * per) % len(day)
    picked = day[first : first + per]
    return [
        {
            **r,
            "sensor_id": r["sensor_id"].replace("-s1", "-s2"),
            "temperature_c": r["temperature_c"] + 0.5,
        }
        for r in picked
    ]


def arrow_batch(table: Table, rows: list[dict]) -> pa.Table:
    """Rows as Arrow in the table's *current* schema (renames and new columns included)."""
    schema = table.schema()
    names = {f.name for f in schema.fields}
    values: dict[str, list] = {}
    for field in schema.fields:
        source = "energy_wh" if field.name == "energy_wh_import" else field.name
        values[field.name] = [r[source] for r in rows]
    assert names == set(values)
    return pa.Table.from_pydict(values, schema=schema_to_pyarrow(schema))


def evolve_schema(table: Table) -> None:
    """Add co2_ppm, rename energy_wh, promote occupancy int -> long."""
    with table.update_schema() as update:
        update.add_column("co2_ppm", IntegerType(), required=False)
        update.rename_column("energy_wh", "energy_wh_import")
        update.update_column("occupancy", LongType())


def _listing(root: Path) -> set[str]:
    found: set[str] = set()
    for base, _dirs, files in os.walk(root):
        for name in files:
            found.add(os.path.join(base, name))
    return found


def _stamp(paths: set[str], instant: datetime) -> None:
    ts = instant.timestamp()
    for p in paths:
        os.utime(p, (ts, ts))


@dataclass
class AppendRecord:
    seq: int
    kind: str
    day: str
    snapshot_id: int
    committed_at: str
    rows: int
    files: list[str]


def _plan_events(cfg: SynthConfig, anchor: datetime) -> tuple[list[tuple], datetime]:
    """(kind, day_index, batch_index, commit_time) for each commit, in commit order."""
    per_day = cfg.batches_per_day
    if per_day * cfg.days != cfg.appends:
        raise ValueError("appends must divide evenly over days")
    last_regular = anchor - LAST_COMMIT_BEFORE_ANCHOR
    day = timedelta(days=1)
    events: list[tuple] = []
    late_k = 0
    for r in range(1, cfg.appends + 1):
        d, j = divmod(r - 1, per_day)
        # the last regular commit sits LAST_COMMIT_BEFORE_ANCHOR before the anchor
        offset = day * (cfg.days - d - (j + 1) / per_day)
        when = last_regular - offset
        events.append(("regular", d, j, when))
        if r in cfg.late_after:
            events.append(("late", 0, late_k, when + LATE_APPEND_DELAY))
            late_k += 1
    return events, last_regular


def simulate(
    lake: Path,
    cfg: SynthConfig = TESTS,
    seed: int = 7,
    anchor: datetime | None = None,
) -> dict:
    """Build a messy lake under ``lake`` and return the simulation record."""
    lake = Path(lake)
    paths = lakemod.lake_paths(lake)
    if paths["catalog_db"].exists():
        raise FileExistsError(f"{lake} already holds a lake; remove it or pick another path")
    anchor = lakemod.utc(anchor or lakemod.utcnow()).replace(microsecond=0)
    start = (anchor - timedelta(days=cfg.days)).date()
    events, _ = _plan_events(cfg, anchor)

    table = lakemod.create_table(lake)
    root = lakemod.table_root(table)
    clock = SimClock(events[0][3])
    seen: set[str] = set()
    day_rows: dict[int, list[list[dict]]] = {}
    appends: list[AppendRecord] = []
    files_per_day: dict[str, int] = {}
    snapshot_ids: dict[int, int] = {}
    tag: dict = {}
    evolution: dict = {}

    with patched_snapshot_clock(clock):
        for seq, (kind, d, j, when) in enumerate(events, start=1):
            clock.set(when)
            if kind == "regular":
                if d not in day_rows:
                    rows = readings_for_day(cfg, seed, d, start)
                    n = cfg.batches_per_day
                    size, extra = divmod(len(rows), n)
                    chunks, at = [], 0
                    for i in range(n):
                        step = size + (1 if i < extra else 0)
                        chunks.append(rows[at : at + step])
                        at += step
                    day_rows[d] = chunks
                batch = day_rows[d][j]
                day_index = d
            else:
                batch = late_rows_for(cfg, seed, j, start)
                day_index = 0
            table.append(arrow_batch(table, batch))
            snap = table.current_snapshot()
            assert snap is not None
            snapshot_ids[seq] = snap.snapshot_id
            fresh = _listing(root) - seen
            _stamp(fresh, when)
            seen |= fresh
            day = (start + timedelta(days=day_index)).isoformat()
            new_data = sorted(p for p in fresh if p.endswith(".parquet"))
            files_per_day[day] = files_per_day.get(day, 0) + len(new_data)
            appends.append(
                AppendRecord(
                    seq, kind, day, snap.snapshot_id, when.isoformat(), len(batch), new_data
                )
            )
            if seq == cfg.tag_at:
                table.manage_snapshots().create_tag(snap.snapshot_id, lakemod.AUDIT_TAG).commit()
                tag = {"name": lakemod.AUDIT_TAG, "snapshot_id": snap.snapshot_id, "seq": seq}
                fresh = _listing(root) - seen
                _stamp(fresh, when)
                seen |= fresh
            if seq == cfg.evolve_after:
                evolve_schema(table)
                evolution = {
                    "after_seq": seq,
                    "last_old_snapshot_id": snap.snapshot_id,
                    "renamed": {"energy_wh": "energy_wh_import"},
                }
                fresh = _listing(root) - seen
                _stamp(fresh, when)
                seen |= fresh

    leftovers = _plant_leftovers(table, cfg, seed, start, anchor)
    _write_access_log(paths["access_log"], cfg, start)
    record = {
        "config": asdict(cfg),
        "seed": seed,
        "anchor": anchor.isoformat(),
        "start_date": start.isoformat(),
        "table_location": str(root),
        "rows_total": sum(a.rows for a in appends),
        "snapshot_ids": {str(k): v for k, v in snapshot_ids.items()},
        "tag": tag,
        "evolution": evolution,
        "files_per_day": files_per_day,
        "appends": [asdict(a) for a in appends],
        "leftovers": leftovers,
    }
    paths["simulation"].write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    return record


def _plant_leftovers(
    table: Table, cfg: SynthConfig, seed: int, start: date, anchor: datetime
) -> list[dict]:
    """Parquet files a crashed writer left in the data directory without ever committing them."""
    root = lakemod.table_root(table)
    rng = random.Random(f"icetidy-leftover-{seed}")
    ages = [timedelta(hours=h) for h in cfg.old_leftover_hours] + [YOUNG_LEFTOVER_AGE]
    planted = []
    for i, age in enumerate(ages):
        day_index = i % cfg.days
        rows = readings_for_day(cfg, seed, day_index, start)
        sample = rng.sample(rows, 24)
        partition = f"{lakemod.PARTITION_FIELD}={(start + timedelta(days=day_index)).isoformat()}"
        name = f"00000-0-{uuid.UUID(int=rng.getrandbits(128), version=4)}.parquet"
        path = root / "data" / partition / name
        write_data_file(table, arrow_batch(table, sample), str(path))
        mtime = anchor - age
        os.utime(path, (mtime.timestamp(), mtime.timestamp()))
        planted.append(
            {
                "path": str(path),
                "age_minutes_at_anchor": int(age.total_seconds() // 60),
                "young": age == YOUNG_LEFTOVER_AGE,
            }
        )
    return planted


def _write_access_log(path: Path, cfg: SynthConfig, start: date) -> None:
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["partition_day", "reads_per_day"])
        for d in range(cfg.days):
            hot = d >= cfg.days - cfg.hot_days
            writer.writerow(
                [(start + timedelta(days=d)).isoformat(), cfg.hot_reads if hot else cfg.cold_reads]
            )


def load_simulation(lake: Path) -> dict:
    return json.loads(lakemod.lake_paths(lake)["simulation"].read_text())
