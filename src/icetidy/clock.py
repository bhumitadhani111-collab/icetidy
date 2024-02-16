"""A controllable clock for the writer simulator.

pyiceberg stamps each snapshot with ``time.time()``. The simulator replays days of writer activity
in seconds, so it swaps that call for a simulated clock while it commits, and it back-dates the
mtime of every file it creates to the same instant. Maintenance then sees a lake that really did
accumulate over several days.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from unittest import mock

import pyiceberg.table.snapshots as _snapshots


class SimClock:
    def __init__(self, start: datetime) -> None:
        self._now = start

    @property
    def now(self) -> datetime:
        return self._now

    def set(self, instant: datetime) -> None:
        self._now = instant

    def time(self) -> float:
        return self._now.timestamp()


@contextmanager
def patched_snapshot_clock(clock: SimClock) -> Iterator[SimClock]:
    """Make pyiceberg timestamp new snapshots with ``clock`` for the duration of the block."""
    with mock.patch.object(_snapshots, "time", clock):
        yield clock
