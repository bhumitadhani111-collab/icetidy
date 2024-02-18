"""Floors on the time windows that keep maintenance away from a writer that is still working."""

from __future__ import annotations

MIN_WINDOW_MINUTES = 5


class UnsafeWindow(ValueError):
    """A grace or quiet window is shorter than the safety floor."""


def require_window(name: str, minutes: int, unsafe: bool = False) -> None:
    """Refuse a ``--<name>-minutes`` below the floor unless ``--unsafe-grace`` was given.

    Files and partitions younger than these windows may belong to a writer that has not
    committed yet. A zero window would let a sweep delete its in-flight files.
    """
    if not unsafe and minutes < MIN_WINDOW_MINUTES:
        raise UnsafeWindow(
            f"--{name}-minutes {minutes} is below the {MIN_WINDOW_MINUTES}-minute floor: files "
            "that young can belong to a writer that has not committed yet. "
            "Pass --unsafe-grace to override."
        )
