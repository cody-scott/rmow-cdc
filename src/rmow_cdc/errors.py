"""Errors raised by the replication core.

Each message names the table, says what went wrong and says what to do next, because the
person reading it is usually an on-call engineer looking at a failed Dagster run.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from rmow_cdc.models import Lsn, TableRef


class ReplicationError(Exception):
    """Base class for every error this package raises on purpose."""


class CdcRetentionExceededError(ReplicationError):
    """CDC cleanup removed changes that were never loaded, so the history has a gap."""

    def __init__(self, table: TableRef, watermark: Lsn, min_lsn: Lsn) -> None:
        """Build the message from the table, its watermark and the oldest available LSN."""
        super().__init__(
            f"CDC retention exceeded for {table}: last loaded LSN {watermark.hex} is older "
            f"than the oldest available {min_lsn.hex}. "
            "Re-run with run config `resnapshot: true`."
        )
        self.table = table
        self.watermark = watermark
        self.min_lsn = min_lsn


class ConcurrentRunError(ReplicationError):
    """Another run moved the table's watermark while this run was loading."""

    def __init__(self, table: TableRef) -> None:
        """Build the message for the table whose watermark changed underneath this run."""
        super().__init__(
            f"concurrent run detected for {table}: its watermark in CDC_STATE changed while "
            "this run was loading, so nothing was committed. Make sure only one run per table "
            "is active at a time, then re-run."
        )
        self.table = table


class MissingPrimaryKeyError(ReplicationError):
    """The table has no key to merge on, or the configured key names unknown columns."""

    def __init__(self, table: TableRef, detail: str) -> None:
        """Build the message from the table and what is wrong with its key."""
        super().__init__(
            f"no usable primary key for {table}: {detail}. Give the capture instance a unique "
            "index (sys.sp_cdc_enable_table @index_name) or set `primary_key` for this table "
            "in the component YAML."
        )
        self.table = table


class UnsupportedTypeError(ReplicationError):
    """A source column has a SQL Server type that cannot be replicated."""

    def __init__(self, table: TableRef, column: str, source_type: str) -> None:
        """Build the message from the table, the column and its SQL Server type."""
        super().__init__(
            f"unsupported type for {table}: column {column} is {source_type}. Exclude the "
            "column from the capture instance (sys.sp_cdc_enable_table @captured_column_list) "
            "or convert it in SQL Server to a supported type."
        )
        self.table = table
        self.column = column
        self.source_type = source_type


class SchemaDriftError(ReplicationError):
    """A source column changed to a type the existing Snowflake column cannot hold."""

    def __init__(self, table: TableRef, column: str, snowflake_type: str, new_type: str) -> None:
        """Build the message from the column, its Snowflake type and the new source type."""
        super().__init__(
            f"schema drift for {table}: column {column} is {snowflake_type} in Snowflake but "
            f"the source now maps to {new_type}. Nothing was loaded. Change the column in "
            "Snowflake to a type that holds both (see the runbook), then re-run."
        )
        self.table = table
        self.column = column
        self.snowflake_type = snowflake_type
        self.new_type = new_type
