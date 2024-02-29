from __future__ import annotations

import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from icetidy import verify
from icetidy.lake import load_table, to_local_path
from icetidy.verify import Fingerprint, VerificationError, table_fingerprint


def small_table(**overrides) -> pa.Table:
    columns = {
        "a": pa.array([1, 2, 3], pa.int32()),
        "b": pa.array(["x", None, "z"], pa.string()),
        "c": pa.array([0.5, float("nan"), None], pa.float64()),
    }
    columns.update(overrides)
    return pa.table(columns)


def test_fingerprint_ignores_row_order_and_column_order():
    base = small_table()
    shuffled = base.take([2, 0, 1]).select(["c", "a", "b"])
    assert table_fingerprint(base) == table_fingerprint(shuffled)


def test_fingerprint_ignores_integer_width_and_string_type():
    wide = small_table(
        a=pa.array([1, 2, 3], pa.int64()), b=pa.array(["x", None, "z"], pa.large_string())
    )
    assert table_fingerprint(small_table()) == table_fingerprint(wide)


@pytest.mark.parametrize(
    "change",
    [
        {"a": pa.array([1, 2, 4], pa.int32())},
        {"b": pa.array(["x", "", "z"], pa.string())},
        {"c": pa.array([0.5, float("nan"), 0.0], pa.float64())},
    ],
)
def test_fingerprint_changes_when_one_value_changes(change):
    assert table_fingerprint(small_table()) != table_fingerprint(small_table(**change))


def test_fingerprint_counts_duplicates_and_distinguishes_null_from_text():
    once = pa.table({"v": pa.array(["a"])})
    twice = pa.table({"v": pa.array(["a", "a"])})
    assert table_fingerprint(once) != table_fingerprint(twice)
    assert table_fingerprint(twice).rows == 2
    null = pa.table({"v": pa.array([None], pa.string())})
    text = pa.table({"v": pa.array(["None"])})
    assert table_fingerprint(null) != table_fingerprint(text)


def test_fingerprints_add_modulo_two_to_the_64():
    a = Fingerprint(2, (1 << 64) - 1)
    b = Fingerprint(3, 5)
    assert a + b == Fingerprint(5, 4)
    assert table_fingerprint(pa.table({"v": pa.array([], pa.int64())})) == verify.EMPTY


def test_capture_names_every_snapshot_and_the_tag(small_lake):
    lake, record = small_lake
    baseline = verify.capture(load_table(lake))
    assert len(baseline.snapshots) == 13
    assert baseline.tags == {"audit-month-end": record["tag"]["snapshot_id"]}
    assert baseline.head.rows == record["rows_total"]
    assert "tag audit-month-end" in baseline.label(record["tag"]["snapshot_id"])
    # Row counts grow as appends land, so different snapshots have different fingerprints.
    assert len({f for f in baseline.snapshots.values()}) == 13


def test_verify_names_the_snapshot_when_a_file_it_needs_is_gone(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    baseline = verify.capture(table)
    tag_id = record["tag"]["snapshot_id"]
    needed = table.inspect.files(tag_id).column("file_path").to_pylist()[0]
    os.unlink(to_local_path(needed))
    with pytest.raises(VerificationError) as caught:
        verify.verify(table, baseline, "sweep")
    assert caught.value.step == "sweep"
    assert any(str(tag_id) in p and "audit-month-end" in p for p in caught.value.problems)


def test_verify_detects_a_silently_rewritten_file(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    baseline = verify.capture(table)
    victim = to_local_path(table.inspect.files().column("file_path").to_pylist()[0])
    original = pq.read_table(victim)
    temps = original.column("temperature_c").to_pylist()
    temps[0] += 1.0
    tampered = original.set_column(
        original.schema.get_field_index("temperature_c"),
        original.schema.field("temperature_c"),
        pa.array(temps, pa.float64()),
    )
    pq.write_table(tampered, victim)
    with pytest.raises(VerificationError, match="read .* rows, checksum"):
        verify.verify(load_table(lake), baseline, "compact")


def test_vanished_snapshot_is_a_failure_unless_it_was_expired_on_purpose(small_lake):
    from icetidy import expirer

    lake, record = small_lake
    table = load_table(lake)
    baseline = verify.capture(table)
    ids = expirer.select_expiry(table, retain_last=2)
    expirer.expire(table, ids)
    with pytest.raises(VerificationError, match="disappeared without being expired"):
        verify.verify(table, baseline, "expire")
    assert verify.verify(table, baseline, "expire", expected_gone=set(ids)) == 3


def test_a_moved_tag_is_a_failure(small_lake):
    lake, record = small_lake
    table = load_table(lake)
    baseline = verify.capture(table)
    table.manage_snapshots().remove_tag("audit-month-end").commit()
    with pytest.raises(VerificationError, match="tag audit-month-end was removed or moved"):
        verify.verify(table, baseline, "expire")
