"""The three interfaces ``replicate_table`` works through.

``ChangeSource`` reads SQL Server CDC, ``Stager`` uploads files to a Snowflake stage, and
``Destination`` owns everything that must commit together in Snowflake: tables, data and the
watermark. The real implementations live in ``rmow_cdc.sqlserver`` and ``rmow_cdc.snowflake``;
the tests use in-memory fakes.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from datetime import timedelta
from typing import Protocol

import pyarrow as pa

from rmow_cdc.models import (
    ApplyResult,
    Column,
    Lsn,
    LsnWindow,
    SourceTable,
    StagedFiles,
    TableConfig,
    TableRef,
)


class ChangeSource(Protocol):
    """Reads one database's CDC changes. Never touches Snowflake."""

    def describe(self, table: TableConfig) -> SourceTable:
        """Return the table's columns, key and capture instances.

        The key is ``table.primary_key`` when set, otherwise the capture instance's index
        columns (empty if it has none). Columns come from the newest capture instance and are
        mapped with ``rmow_cdc.types.column_from_source``, which raises on unsupported types.
        """
        ...

    def max_lsn(self) -> Lsn:
        """Return the database's highest CDC LSN (``sys.fn_cdc_get_max_lsn()``)."""
        ...

    def min_lsn(self, table: SourceTable) -> Lsn:
        """Return the oldest LSN still readable for the table.

        This is ``sys.fn_cdc_get_min_lsn`` of the oldest capture instance, which CDC cleanup
        moves forward.
        """
        ...

    def has_changes(self, table: TableRef, after: Lsn) -> bool:
        """Return whether any capture instance of the table holds a change after ``after``."""
        ...

    def time_until_cleanup(self, lsn: Lsn) -> timedelta:
        """Return how long until CDC cleanup may remove changes just after ``lsn``.

        Negative when that time has passed. Computed from SQL Server's own clock, the commit
        time of ``lsn`` and the cleanup job's retention.
        """
        ...

    def read_changes(self, table: SourceTable, window: LsnWindow) -> Iterator[pa.RecordBatch]:
        """Yield every change in the window, in commit order.

        When the table has two capture instances the window is split at the newer one's
        start LSN. Every batch has the schema of ``table.columns`` (columns missing from the
        older instance are null) plus the CDC metadata columns.
        """
        ...

    def read_snapshot(self, table: SourceTable) -> Iterator[pa.RecordBatch]:
        """Yield every current row of the table, with ``_CDC_OP = 'S'``.

        Same batch schema as ``read_changes``. Rows changed during the read are fixed by
        replaying changes from the LSN taken before the read.
        """
        ...


class Stager(Protocol):
    """Uploads Parquet files to the table's folder in a Snowflake stage."""

    def clear(self, table: TableRef) -> None:
        """Remove every file in the table's stage folder, left over from failed runs.

        Must succeed on a table's first run, before ``Destination.ensure_objects`` has run.
        """
        ...

    def put(self, table: TableRef, run_id: str, batches: Iterable[pa.RecordBatch]) -> StagedFiles:
        """Write the batches as Parquet files under the run's folder and upload them.

        Consumes the batches as it goes, so a large table is never held in memory. Uploads no
        files when there are no rows.
        """
        ...

    def remove(self, staged: StagedFiles) -> None:
        """Remove a run's files once they are loaded."""
        ...


class Destination(Protocol):
    """Snowflake tables, data and watermark for one target schema."""

    def read_watermark(self, table: TableRef) -> Lsn | None:
        """Return the last loaded LSN from ``CDC_STATE``, or ``None`` if never loaded."""
        ...

    def ensure_objects(self, table: SourceTable) -> tuple[Column, ...]:
        """Create any missing objects and add new columns, outside any transaction.

        DDL commits any open transaction in Snowflake, so it must run before ``apply``.
        https://docs.snowflake.com/en/sql-reference/transactions#ddl

        Returns:
            The columns added to tables that already existed, chosen by
            ``rmow_cdc.types.plan_schema_change``. Empty when the tables were just created.

        Raises:
            SchemaDriftError: If a column's type changed incompatibly.
        """
        ...

    def apply(
        self,
        config: TableConfig,
        table: SourceTable,
        staged: StagedFiles,
        window: LsnWindow,
        *,
        expected_watermark: Lsn | None,
        run_id: str,
    ) -> ApplyResult:
        """Load the staged files and move the watermark, in one transaction.

        Copies the files into ``_CHANGES``, merges this run's rows into the current table,
        sets the watermark to ``window.up_to`` only if it still equals
        ``expected_watermark``, and prunes old history when the config asks for it. A
        snapshot (``window.after is None``) also soft-deletes rows it did not see.

        Raises:
            ConcurrentRunError: If the watermark changed since it was read. Nothing is
                committed.
        """
        ...
