"""The read-equivalence proof: an order-independent content checksum per snapshot and tag.

A snapshot's fingerprint is its row count plus the sum, modulo 2**64, of a 64-bit hash of each
canonicalised row. Rows are read the way a query engine would read that snapshot (its own
schema, through pyiceberg's scan), so a maintenance step that deleted or rewrote a file the
snapshot needs changes the fingerprint. Column order, physical int width and file layout do not.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import blake2b

import pyarrow as pa
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import ArrowScan
from pyiceberg.manifest import DataFile, ManifestContent
from pyiceberg.table import FileScanTask, Table

MOD = 1 << 64
_NULL = "\x00null"


class VerificationError(Exception):
    """A retained snapshot or tag no longer reads the rows it read before."""

    def __init__(self, step: str, problems: list[str]) -> None:
        self.step = step
        self.problems = problems
        shown = "; ".join(problems[:3])
        more = f" (and {len(problems) - 3} more)" if len(problems) > 3 else ""
        super().__init__(f"verification failed after {step}: {shown}{more}")


@dataclass(frozen=True)
class Fingerprint:
    rows: int
    checksum: int

    def __add__(self, other: Fingerprint) -> Fingerprint:
        return Fingerprint(self.rows + other.rows, (self.checksum + other.checksum) % MOD)

    @property
    def hex(self) -> str:
        return f"{self.checksum:016x}"

    def __str__(self) -> str:
        return f"{self.rows} rows, checksum {self.hex}"


EMPTY = Fingerprint(0, 0)


def _canonical_column(column: pa.ChunkedArray) -> list[str]:
    kind = column.type
    if pa.types.is_timestamp(kind):
        values = column.cast(pa.timestamp("us", tz="UTC")).cast(pa.int64()).to_pylist()
        return [_NULL if v is None else str(v) for v in values]
    if pa.types.is_floating(kind):
        return [_NULL if v is None else float(v).hex() for v in column.to_pylist()]
    return [_NULL if v is None else str(v) for v in column.to_pylist()]


def table_fingerprint(rows: pa.Table) -> Fingerprint:
    """Fingerprint of an Arrow table; independent of column order and of int/string widths."""
    if rows.num_rows == 0:
        return EMPTY
    names = sorted(rows.column_names)
    columns = [_canonical_column(rows.column(n)) for n in names]
    total = 0
    for record in zip(*columns, strict=True):
        text = "\x1f".join(f"{n}={v}" for n, v in zip(names, record, strict=True))
        total += int.from_bytes(blake2b(text.encode(), digest_size=8).digest(), "big")
    return Fingerprint(rows.num_rows, total % MOD)


class FingerprintCache:
    """Per-pass cache: a data file shared by many snapshots is read once per schema.

    Manifests are immutable, so their entries are also read once per pass. The head snapshot and
    every tagged snapshot are planned through pyiceberg's own ``scan().plan_files()``; the other
    snapshots are planned from the cached manifests (falling back to ``plan_files`` if a snapshot
    has delete files, which this tool does not otherwise handle).
    """

    def __init__(self, table: Table) -> None:
        self._table = table
        self._by_task: dict[tuple, Fingerprint] = {}
        self._entries: dict[str, list[DataFile]] = {}
        self._exact = {ref.snapshot_id for ref in table.metadata.refs.values()}

    def snapshot(self, snapshot_id: int) -> Fingerprint:
        table = self._table
        scan = table.scan(snapshot_id=snapshot_id)
        schema = scan.projection()
        schema_id = table.metadata.snapshot_by_id(snapshot_id).schema_id
        total = EMPTY
        for task in self._tasks(snapshot_id, scan):
            total = total + self._task(task, schema, schema_id)
        return total

    def _tasks(self, snapshot_id: int, scan) -> list[FileScanTask]:
        if snapshot_id in self._exact:
            return list(scan.plan_files())
        snapshot = self._table.metadata.snapshot_by_id(snapshot_id)
        manifests = snapshot.manifests(self._table.io)
        if any(m.content != ManifestContent.DATA for m in manifests):
            return list(scan.plan_files())
        tasks = []
        for manifest in manifests:
            files = self._entries.get(manifest.manifest_path)
            if files is None:
                entries = manifest.fetch_manifest_entry(self._table.io, discard_deleted=True)
                files = [e.data_file for e in entries]
                self._entries[manifest.manifest_path] = files
            tasks.extend(FileScanTask(f) for f in files)
        return tasks

    def _task(self, task: FileScanTask, schema, schema_id) -> Fingerprint:
        deletes = tuple(sorted(d.file_path for d in task.delete_files))
        key = (task.file.file_path, schema_id, deletes)
        cached = self._by_task.get(key)
        if cached is None:
            reader = ArrowScan(
                self._table.metadata, self._table.io, schema, AlwaysTrue(), case_sensitive=True
            )
            cached = table_fingerprint(reader.to_table([task]))
            self._by_task[key] = cached
        return cached


def head_fingerprint(table: Table) -> Fingerprint:
    snap = table.current_snapshot()
    return FingerprintCache(table).snapshot(snap.snapshot_id) if snap else EMPTY


@dataclass
class Baseline:
    """Fingerprints captured before maintenance: every snapshot, and which tag names which."""

    snapshots: dict[int, Fingerprint] = field(default_factory=dict)
    tags: dict[str, int] = field(default_factory=dict)
    head_id: int | None = None

    @property
    def head(self) -> Fingerprint:
        return self.snapshots[self.head_id] if self.head_id is not None else EMPTY

    def label(self, snapshot_id: int) -> str:
        names = sorted(n for n, sid in self.tags.items() if sid == snapshot_id)
        return f"snapshot {snapshot_id}" + (f" (tag {', '.join(names)})" if names else "")


def capture(table: Table) -> Baseline:
    table.refresh()
    cache = FingerprintCache(table)
    baseline = Baseline()
    for snap in table.snapshots():
        baseline.snapshots[snap.snapshot_id] = cache.snapshot(snap.snapshot_id)
    for name, ref in table.metadata.refs.items():
        if ref.snapshot_ref_type.value == "tag":
            baseline.tags[name] = ref.snapshot_id
    current = table.current_snapshot()
    baseline.head_id = current.snapshot_id if current else None
    return baseline


def verify(
    table: Table,
    baseline: Baseline,
    step: str,
    expected_gone: frozenset[int] | set[int] = frozenset(),
) -> int:
    """Re-read every baseline snapshot that should still exist; return how many were checked.

    Raises VerificationError naming the first offending snapshot. A baseline snapshot that is
    missing without having been expired on purpose, or a tag that moved, counts as a failure.
    """
    table.refresh()
    refs = table.metadata.refs
    problems: list[str] = []
    for name, snapshot_id in baseline.tags.items():
        ref = refs.get(name)
        if ref is None or ref.snapshot_id != snapshot_id:
            problems.append(f"{baseline.label(snapshot_id)}: tag {name} was removed or moved")
    present = {s.snapshot_id for s in table.snapshots()}
    cache = FingerprintCache(table)
    checked = 0
    for snapshot_id, before in baseline.snapshots.items():
        if snapshot_id not in present:
            if snapshot_id not in expected_gone:
                problems.append(f"{baseline.label(snapshot_id)}: disappeared without being expired")
            continue
        checked += 1
        try:
            after = cache.snapshot(snapshot_id)
        except Exception as exc:  # a missing or corrupt file is exactly what this proof must catch
            problems.append(
                f"{baseline.label(snapshot_id)}: cannot be read ({type(exc).__name__}: {exc})"
            )
            continue
        if after != before:
            problems.append(f"{baseline.label(snapshot_id)}: read {after}, expected {before}")
    if problems:
        raise VerificationError(step, problems)
    return checked


def adopt_equivalent(table: Table, baseline: Baseline, snapshot_ids: list[int], step: str) -> None:
    """Add snapshots created by a content-preserving step to the baseline.

    A compaction commit must leave the table's rows unchanged, so each snapshot it creates has
    to read exactly the pre-maintenance head. Each is read here; a snapshot that does not match
    raises VerificationError, and one that does joins the baseline so later steps re-check it.
    """
    table.refresh()
    cache = FingerprintCache(table)
    problems = []
    for snapshot_id in snapshot_ids:
        try:
            found = cache.snapshot(snapshot_id)
        except Exception as exc:
            problems.append(f"snapshot {snapshot_id}: cannot be read ({type(exc).__name__}: {exc})")
            continue
        if found != baseline.head:
            problems.append(f"snapshot {snapshot_id}: read {found}, expected {baseline.head}")
        else:
            baseline.snapshots[snapshot_id] = found
    if problems:
        raise VerificationError(step, problems)
