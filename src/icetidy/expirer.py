"""Snapshot expiry that can never touch a tag or a branch head."""

from __future__ import annotations

from datetime import datetime

from pyiceberg.table import Table

from icetidy.lake import utc


class ExpiryRefused(Exception):
    """The requested ids include a snapshot that a tag or branch still points at."""


def protected_snapshots(table: Table) -> dict[int, list[str]]:
    """Snapshot id -> names of the tags and branches that point at it."""
    held: dict[int, list[str]] = {}
    for name, ref in table.metadata.refs.items():
        held.setdefault(ref.snapshot_id, []).append(f"{ref.snapshot_ref_type.value} {name}")
    return held


def _ancestors(table: Table, snapshot_id: int | None) -> list[int]:
    chain = []
    while snapshot_id is not None:
        snapshot = table.metadata.snapshot_by_id(snapshot_id)
        if snapshot is None:  # the parent was expired earlier
            break
        chain.append(snapshot_id)
        snapshot_id = snapshot.parent_snapshot_id
    return chain


def select_expiry(table: Table, retain_last: int, older_than: datetime | None = None) -> list[int]:
    """Snapshot ids to expire, oldest first.

    A snapshot survives if it is one of the last ``retain_last`` on the main branch, if a tag or
    branch points at it, or (when ``older_than`` is given) if it is not older than that instant.
    """
    if retain_last < 1:
        raise ValueError("retain_last must be at least 1")
    current = table.current_snapshot()
    keep = set(_ancestors(table, current.snapshot_id if current else None)[:retain_last])
    keep |= set(protected_snapshots(table))
    cutoff_ms = int(utc(older_than).timestamp() * 1000) if older_than else None
    doomed = []
    for snapshot in sorted(table.snapshots(), key=lambda s: (s.timestamp_ms, s.sequence_number)):
        if snapshot.snapshot_id in keep:
            continue
        if cutoff_ms is not None and snapshot.timestamp_ms >= cutoff_ms:
            continue
        doomed.append(snapshot.snapshot_id)
    return doomed


def expire(table: Table, snapshot_ids: list[int]) -> list[int]:
    """Expire exactly ``snapshot_ids``; refuse the whole request if any is protected."""
    table.refresh()
    held = protected_snapshots(table)
    clashes = [
        f"snapshot {sid} is held by {', '.join(held[sid])}" for sid in snapshot_ids if sid in held
    ]
    if clashes:
        raise ExpiryRefused("; ".join(clashes))
    unknown = [sid for sid in snapshot_ids if table.metadata.snapshot_by_id(sid) is None]
    if unknown:
        raise ExpiryRefused(f"unknown snapshot ids: {unknown}")
    if not snapshot_ids:
        return []
    table.maintenance.expire_snapshots().by_ids(list(snapshot_ids)).commit()
    table.refresh()
    return list(snapshot_ids)
