"""Executing a compaction plan.

pyiceberg's own writer sizes files by in-memory Arrow bytes, so it cannot honour a plan. This
uses the two-stage pattern it recommends: read exactly one group's files with ``ArrowScan``,
write one Parquet file per group, adopt it with ``parquet_file_to_data_file`` and commit one
overwrite snapshot per partition. Row count and checksum of every group are compared before the
commit. Files written for a partition whose commit then fails stay on disk for the orphan sweep.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field

import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import ArrowScan, parquet_file_to_data_file
from pyiceberg.manifest import DataFile
from pyiceberg.table import FileScanTask, Table

from icetidy.lake import to_local_path
from icetidy.parquetio import write_data_file
from icetidy.planner import selected_partitions
from icetidy.verify import Fingerprint, VerificationError, head_fingerprint, table_fingerprint


class CompactionError(Exception):
    pass


@dataclass
class PartitionResult:
    partition: str
    status: str  # committed | skipped_stale | commit_failed
    groups: int = 0
    files_replaced: int = 0
    files_added: int = 0
    rows: int = 0
    snapshot_id: int | None = None
    detail: str = ""


@dataclass
class CompactionResult:
    partitions: list[PartitionResult] = field(default_factory=list)
    uncommitted_files: list[str] = field(default_factory=list)
    head_before: Fingerprint | None = None
    head_after: Fingerprint | None = None

    @property
    def committed(self) -> list[PartitionResult]:
        return [p for p in self.partitions if p.status == "committed"]


def _new_data_path(table: Table, partition_path: str) -> str:
    provider = table.location_provider()
    name = f"00000-0-{uuid.uuid4()}.parquet"
    return f"{provider.data_path}/{partition_path}/{name}"


def _read_group(table: Table, tasks: list[FileScanTask]):
    reader = ArrowScan(table.metadata, table.io, table.schema(), AlwaysTrue(), case_sensitive=True)
    rows = reader.to_table(tasks)
    # Clustering the rewritten file by time keeps its row-group statistics useful.
    return rows.sort_by(
        [("reading_ts", "ascending"), ("building_id", "ascending"), ("sensor_id", "ascending")]
    )


def compact(
    table: Table,
    plan: dict,
    *,
    head_before: Fingerprint | None = None,
    check_head: bool = True,
) -> CompactionResult:
    """Run every selected partition of ``plan``; one snapshot per compacted partition."""
    table.refresh()
    result = CompactionResult()
    chosen = selected_partitions(plan)
    if not chosen:
        return result
    if check_head:
        result.head_before = head_before or head_fingerprint(table)

    for entry in chosen:
        result.partitions.append(_compact_partition(table, entry, result))

    if check_head and result.committed:
        table.refresh()
        result.head_after = head_fingerprint(table)
        if result.head_after != result.head_before:
            raise VerificationError(
                "compact",
                [f"current snapshot reads {result.head_after}, expected {result.head_before}"],
            )
    return result


def _compact_partition(table: Table, entry: dict, result: CompactionResult) -> PartitionResult:
    name = entry["partition"]
    tasks_by_path = {t.file.file_path: t for t in table.scan().plan_files()}
    wanted = [f["path"] for g in entry["groups"] for f in g["files"]]
    missing = [p for p in wanted if p not in tasks_by_path]
    if missing:
        return PartitionResult(
            name, "skipped_stale", detail=f"{len(missing)} planned files are no longer in the table"
        )

    old_files: list[DataFile] = []
    new_files: list[DataFile] = []
    written: list[str] = []
    rows_total = 0
    for group in entry["groups"]:
        tasks = [tasks_by_path[f["path"]] for f in group["files"]]
        source = _read_group(table, tasks)
        expected = table_fingerprint(source)
        partition_path = table.spec().partition_to_path(tasks[0].file.partition, table.schema())
        path = _new_data_path(table, partition_path)
        written.append(path)
        write_data_file(table, source, path)
        # What is on disk must hold exactly the rows that were read.
        on_disk = table_fingerprint(pq.read_table(to_local_path(path)))
        if on_disk != expected:
            raise CompactionError(
                f"partition {name}: rewritten group holds {on_disk}, source held {expected}"
            )
        old_files.extend(t.file for t in tasks)
        new_files.append(parquet_file_to_data_file(table.io, table.metadata, path))
        rows_total += expected.rows

    try:
        with table.transaction() as txn:
            with txn.update_snapshot().overwrite() as overwrite:
                for data_file in old_files:
                    overwrite.delete_data_file(data_file)
                for data_file in new_files:
                    overwrite.append_data_file(data_file)
    except CommitFailedException as exc:
        result.uncommitted_files.extend(written)
        return PartitionResult(name, "commit_failed", detail=str(exc))

    snapshot = table.current_snapshot()
    return PartitionResult(
        partition=name,
        status="committed",
        groups=len(entry["groups"]),
        files_replaced=len(old_files),
        files_added=len(new_files),
        rows=rows_total,
        snapshot_id=snapshot.snapshot_id if snapshot else None,
    )
