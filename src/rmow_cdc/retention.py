"""How close a table is to losing unloaded changes to CDC cleanup.

SQL Server's cleanup job deletes changes older than its retention (3 days by default), whether
or not they were loaded. A table whose watermark falls behind that point has a gap that only a
resnapshot can repair, so this check warns while there is still time to run a load.
https://learn.microsoft.com/sql/relational-databases/track-changes/administer-and-monitor-change-data-capture-sql-server#CleanupJob
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum

from rmow_cdc.models import Lsn, SourceTable
from rmow_cdc.protocols import ChangeSource

# Warn when cleanup will reach unloaded changes within this time. Long enough to cover a
# weekend; a constant rather than a setting, because one more knob is one more thing to keep.
RETENTION_WARNING = timedelta(hours=48)


class RetentionState(StrEnum):
    """Whether the changes after a watermark are safe, at risk, or already gone."""

    OK = "ok"
    WARN = "warn"
    GAP = "gap"


@dataclass(frozen=True)
class RetentionStatus:
    """The result of ``retention_headroom``.

    Attributes:
        state: ok, warn (cleanup is less than ``RETENTION_WARNING`` away) or gap.
        watermark: The last loaded LSN that was checked.
        min_lsn: The oldest LSN the source can still read.
        headroom: Time until cleanup reaches the watermark; ``None`` when there is a gap.
    """

    state: RetentionState
    watermark: Lsn
    min_lsn: Lsn
    headroom: timedelta | None


def retention_headroom(source: ChangeSource, table: SourceTable, watermark: Lsn) -> RetentionStatus:
    """Check whether the changes after ``watermark`` are still in the source, and for how long.

    Reads SQL Server only, so the Dagster retention check can run on skipped runs too.

    Args:
        source: The CDC source.
        table: The described source table.
        watermark: The last loaded LSN.
    """
    min_lsn = source.min_lsn(table)
    # The next read starts just after the watermark, so there is a gap only when that next
    # LSN has already been cleaned up. SQL Server's own recipe compares the same way.
    # https://learn.microsoft.com/sql/relational-databases/system-functions/sys-fn-cdc-get-min-lsn-transact-sql
    if watermark.next() < min_lsn:
        return RetentionStatus(RetentionState.GAP, watermark, min_lsn, headroom=None)
    headroom = source.time_until_cleanup(watermark)
    state = RetentionState.WARN if headroom < RETENTION_WARNING else RetentionState.OK
    return RetentionStatus(state, watermark, min_lsn, headroom)
