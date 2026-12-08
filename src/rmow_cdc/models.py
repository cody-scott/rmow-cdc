"""Plain, immutable values passed between the replication steps.

Nothing here talks to a database. Every class is a frozen dataclass so a value can be logged,
compared in tests and passed around without anyone changing it on the way.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self

# A SQL Server log sequence number is a 10-byte binary(10) value. Comparing the bytes compares
# the LSNs, because they are fixed length and big-endian.
# https://learn.microsoft.com/sql/relational-databases/system-functions/sys-fn-cdc-get-max-lsn-transact-sql
LSN_BYTES = 10


@dataclass(frozen=True, order=True)
class TableRef:
    """A source table, for example ``dbo.Orders``."""

    schema: str
    name: str

    def __post_init__(self) -> None:
        """Reject empty parts, which would build broken SQL later."""
        if not self.schema or not self.name:
            raise ValueError(f"table needs a schema and a name, got {self.schema!r}.{self.name!r}")

    @classmethod
    def parse(cls, qualified_name: str) -> Self:
        """Parse ``schema.table``; a bare table name is rejected so the schema is never guessed.

        Args:
            qualified_name: The table as written in the YAML, for example ``dbo.Orders``.

        Raises:
            ValueError: If the name does not have exactly one dot.
        """
        parts = qualified_name.split(".")
        if len(parts) != 2:
            raise ValueError(f"table name must be schema.table, got {qualified_name!r}")
        return cls(schema=parts[0], name=parts[1])

    def __str__(self) -> str:
        """Return ``schema.table``, the form used in logs and error messages."""
        return f"{self.schema}.{self.name}"


@dataclass(frozen=True)
class TableConfig:
    """One table from the component YAML.

    Attributes:
        table: The source table.
        primary_key: Key columns overriding the capture instance's index. Empty means use
            the index.
        changes_retention_days: Delete ``_CHANGES`` rows older than this many days. ``None``
            keeps history forever.
    """

    table: TableRef
    primary_key: tuple[str, ...] = ()
    changes_retention_days: int | None = None

    def __post_init__(self) -> None:
        """Reject settings that would silently do the wrong thing."""
        if any(not column for column in self.primary_key):
            raise ValueError(f"primary_key for {self.table} has an empty column name")
        if len(set(self.primary_key)) != len(self.primary_key):
            raise ValueError(f"primary_key for {self.table} repeats a column")
        if self.changes_retention_days is not None and self.changes_retention_days < 1:
            raise ValueError(f"changes_retention_days for {self.table} must be at least 1")


@dataclass(frozen=True, order=True)
class Lsn:
    """A SQL Server log sequence number: the position of a change in the transaction log."""

    value: bytes

    def __post_init__(self) -> None:
        """Reject values that are not 10 bytes, so comparisons stay meaningful."""
        if len(self.value) != LSN_BYTES:
            raise ValueError(f"an LSN is {LSN_BYTES} bytes, got {len(self.value)}")

    @classmethod
    def from_hex(cls, text: str) -> Self:
        """Parse the ``0x...`` form used in metadata and SQL Server Management Studio."""
        return cls(bytes.fromhex(text.removeprefix("0x")))

    @property
    def hex(self) -> str:
        """The ``0x0000002A000001F80003`` form, as SQL Server displays it."""
        return "0x" + self.value.hex().upper()

    def next(self) -> Lsn:
        """Return the next possible LSN, where a read that starts after this one begins.

        Same as ``sys.fn_cdc_increment_lsn``.
        https://learn.microsoft.com/sql/relational-databases/system-functions/sys-fn-cdc-increment-lsn-transact-sql
        """
        return Lsn((int.from_bytes(self.value) + 1).to_bytes(LSN_BYTES))

    def __str__(self) -> str:
        """Return the hex form, so f-strings in logs read like SQL Server."""
        return self.hex


@dataclass(frozen=True)
class LsnWindow:
    """The changes to load: LSNs greater than ``after`` and up to and including ``up_to``.

    ``after`` is ``None`` for a snapshot, which reads the whole table as of ``up_to``.
    """

    after: Lsn | None
    up_to: Lsn

    def __post_init__(self) -> None:
        """Reject a window that runs backwards, which means the source was restored."""
        if self.after is not None and self.after > self.up_to:
            raise ValueError(
                f"LSN window runs backwards: after {self.after} is past up_to {self.up_to}"
            )


@dataclass(frozen=True)
class Column:
    """A source column and the Snowflake type it is stored as.

    Attributes:
        name: The SQL Server column name, as written in the source.
        source_type: The SQL Server type as declared, for example ``nvarchar(max)``.
        snowflake_type: The Snowflake type of the current-state column.
        is_lob: CDC may report this column as NULL in an update row when it did not change,
            so the loader needs a ``_CDC_CHANGED__<COL>`` flag for it.
        is_spatial: ``geography`` or ``geometry``, extracted as WKB plus an SRID.
    """

    name: str
    source_type: str
    snowflake_type: str
    is_lob: bool
    is_spatial: bool


@dataclass(frozen=True)
class CaptureInstance:
    """One CDC capture instance of a table and the first LSN it holds."""

    name: str
    start_lsn: Lsn


@dataclass(frozen=True)
class SourceTable:
    """What the source reports about a table: its columns, key and capture instances.

    Attributes:
        table: The source table.
        columns: Columns captured by the newest capture instance, in source order.
        key: Key column names used to merge into the current-state table.
        capture_instances: One or two capture instances, oldest first. SQL Server allows at
            most two per table.
    """

    table: TableRef
    columns: tuple[Column, ...]
    key: tuple[str, ...]
    capture_instances: tuple[CaptureInstance, ...]

    def __post_init__(self) -> None:
        """Check the shape SQL Server guarantees, so later steps can rely on it."""
        # https://learn.microsoft.com/sql/relational-databases/system-stored-procedures/sys-sp-cdc-enable-table-transact-sql
        if not 1 <= len(self.capture_instances) <= 2:
            raise ValueError(
                f"{self.table} must have one or two capture instances, "
                f"got {len(self.capture_instances)}"
            )
        starts = [instance.start_lsn for instance in self.capture_instances]
        if starts != sorted(starts):
            raise ValueError(f"capture instances of {self.table} must be ordered oldest first")


@dataclass(frozen=True)
class StagedFiles:
    """Parquet files uploaded to the stage for one run of one table.

    ``paths`` is empty when the window had no rows; the load still runs so the watermark moves.
    """

    table: TableRef
    run_id: str
    paths: tuple[str, ...]
    rows: int
    bytes: int


@dataclass(frozen=True)
class ApplyResult:
    """Row counts from the transaction that loaded one run into Snowflake."""

    rows_inserted: int
    rows_updated: int
    rows_deleted: int
    rows_pruned: int


@dataclass(frozen=True)
class ReplicationResult:
    """The outcome of one ``replicate_table`` call, reported as Dagster metadata.

    Attributes:
        table: The source table.
        skipped: True when the run stopped before connecting to Snowflake.
        snapshot: True when the whole table was read instead of a window of changes.
        lsn_from: Changes after this LSN were loaded. ``None`` for a snapshot or a skip.
        lsn_to: The watermark after the run. On a skipped run this is the hint, unchanged,
            so the next run's hint still matches the watermark in Snowflake.
        rows_inserted: Current-state rows inserted by the MERGE.
        rows_updated: Current-state rows updated by the MERGE.
        rows_deleted: Current-state rows soft-deleted by the MERGE.
        files_staged: Parquet files uploaded.
        bytes_staged: Bytes uploaded.
        columns_added: Snowflake columns added because the source gained columns.
        rows_pruned: ``_CHANGES`` rows deleted by ``changes_retention_days``.
    """

    table: TableRef
    skipped: bool
    snapshot: bool
    lsn_from: Lsn | None
    lsn_to: Lsn | None
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_deleted: int = 0
    files_staged: int = 0
    bytes_staged: int = 0
    columns_added: tuple[str, ...] = ()
    rows_pruned: int = 0

    def as_metadata(self) -> dict[str, str | int | bool | list[str] | None]:
        """Return the values as plain types, with LSNs in hex, for Dagster metadata."""
        return {
            "skipped": self.skipped,
            "snapshot": self.snapshot,
            "lsn_from": self.lsn_from.hex if self.lsn_from else None,
            "lsn_to": self.lsn_to.hex if self.lsn_to else None,
            "rows_inserted": self.rows_inserted,
            "rows_updated": self.rows_updated,
            "rows_deleted": self.rows_deleted,
            "files_staged": self.files_staged,
            "bytes_staged": self.bytes_staged,
            "columns_added": list(self.columns_added),
            "rows_pruned": self.rows_pruned,
        }
