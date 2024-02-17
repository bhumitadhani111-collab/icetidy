"""Table health: per-partition file statistics and table-wide metadata size."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pyiceberg.table import Table
from rich.table import Table as RichTable

from icetidy.lake import day_label, to_local_path

DEFAULT_TARGET_BYTES = 128 * 1024 * 1024
SMALL_FRACTION = 4  # "small" means below a quarter of the target size
HISTOGRAM_BUCKETS = ("<25%", "25-50%", "50-100%", ">=100%")


class InvalidTarget(ValueError):
    """The target file size is not a positive number of bytes."""


@dataclass(frozen=True)
class FileInfo:
    path: str
    partition: str
    size: int
    records: int
    last_write: datetime  # commit time of the snapshot that added the file


def list_files(table: Table) -> list[FileInfo]:
    """Live data files of the current snapshot with the time each was written.

    Sizes and partitions come from ``inspect.files()``; the adding snapshot of each file comes
    from ``inspect.entries()`` and its commit time from the snapshot metadata.
    """
    if table.current_snapshot() is None:
        return []
    added_by: dict[str, int] = {}
    for entry in table.inspect.entries().to_pylist():
        if entry["status"] != 2:
            added_by[entry["data_file"]["file_path"]] = entry["snapshot_id"]
    infos = []
    for row in table.inspect.files().to_pylist():
        if row["content"] != 0:
            continue
        snapshot = table.metadata.snapshot_by_id(added_by[row["file_path"]])
        if snapshot is not None:
            stamp = snapshot.timestamp_ms / 1000
        else:  # the snapshot that added the file was expired; the file's mtime is the next best
            stamp = Path(to_local_path(row["file_path"])).stat().st_mtime
        written = datetime.fromtimestamp(stamp, tz=UTC)
        (value,) = row["partition"].values()
        infos.append(
            FileInfo(
                path=row["file_path"],
                partition=day_label(value),
                size=row["file_size_in_bytes"],
                records=row["record_count"],
                last_write=written,
            )
        )
    return sorted(infos, key=lambda f: (f.partition, f.path))


def metadata_bytes(table: Table) -> int:
    return Path(to_local_path(table.metadata_location)).stat().st_size


def _bucket(size: int, target: int) -> str:
    ratio = size / target
    if ratio < 0.25:
        return HISTOGRAM_BUCKETS[0]
    if ratio < 0.5:
        return HISTOGRAM_BUCKETS[1]
    if ratio < 1.0:
        return HISTOGRAM_BUCKETS[2]
    return HISTOGRAM_BUCKETS[3]


def inspect_table(table: Table, target_bytes: int = DEFAULT_TARGET_BYTES) -> dict:
    if target_bytes <= 0:
        raise InvalidTarget("target size must be positive")
    files = list_files(table)
    by_partition: dict[str, list[FileInfo]] = {}
    for f in files:
        by_partition.setdefault(f.partition, []).append(f)
    small_limit = target_bytes // SMALL_FRACTION
    partitions = []
    for name in sorted(by_partition):
        group = by_partition[name]
        histogram = dict.fromkeys(HISTOGRAM_BUCKETS, 0)
        for f in group:
            histogram[_bucket(f.size, target_bytes)] += 1
        small = sum(1 for f in group if f.size < small_limit)
        partitions.append(
            {
                "partition": name,
                "files": len(group),
                "bytes": sum(f.size for f in group),
                "records": sum(f.records for f in group),
                "small_files": small,
                "small_file_ratio": round(small / len(group), 4),
                "size_histogram": histogram,
                "last_write": max(f.last_write for f in group).isoformat(),
            }
        )
    manifests = table.inspect.manifests()
    return {
        "target_bytes": target_bytes,
        "small_file_threshold_bytes": small_limit,
        "table": {
            "snapshots": table.inspect.snapshots().num_rows,
            "manifests": manifests.num_rows,
            "metadata_bytes": metadata_bytes(table),
            "files": len(files),
            "bytes": sum(f.size for f in files),
        },
        "partitions": partitions,
    }


def render(report: dict) -> RichTable:
    view = RichTable(title="Partitions", header_style="bold")
    for column in ("partition", "files", "MiB", "small ratio", *HISTOGRAM_BUCKETS):
        view.add_column(column, justify="left" if column == "partition" else "right")
    for p in report["partitions"]:
        view.add_row(
            p["partition"],
            str(p["files"]),
            f"{p['bytes'] / 2**20:.3f}",
            f"{p['small_file_ratio']:.2f}",
            *(str(p["size_histogram"][b]) for b in HISTOGRAM_BUCKETS),
        )
    return view
