"""In-memory ChangeSource, Stager and Destination for testing replicate_table.

Each fake appends the name of every call to a shared ``calls`` list, so a test can check both
which calls happened and their order across all three.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace
from datetime import timedelta

import pyarrow as pa

from rmow_cdc.errors import ConcurrentRunError
from rmow_cdc.models import (
    ApplyResult,
    CaptureInstance,
    Column,
    Lsn,
    LsnWindow,
    SourceTable,
    StagedFiles,
    TableConfig,
    TableRef,
)
from rmow_cdc.naming import CDC_LSN, CDC_OP, OP_SNAPSHOT, column_name, stage_run_prefix
from rmow_cdc.types import column_from_source, plan_schema_change

ORDERS = TableRef("dbo", "Orders")


def lsn(number: int) -> Lsn:
    """Readable LSNs for tests: lsn(5) < lsn(6)."""
    return Lsn(number.to_bytes(10))


def orders_table(
    *, key: tuple[str, ...] = ("OrderId",), extra_columns: tuple[Column, ...] = ()
) -> SourceTable:
    return SourceTable(
        table=ORDERS,
        columns=(
            column_from_source(ORDERS, "OrderId", "int"),
            column_from_source(ORDERS, "Amount", "decimal(18,2)"),
            *extra_columns,
        ),
        key=key,
        capture_instances=(CaptureInstance("dbo_Orders", lsn(1)),),
    )


@dataclass(frozen=True)
class FakeChange:
    lsn: Lsn
    op: str
    order_id: int


class FakeChangeSource:
    """A source table with a fixed list of changes and current rows."""

    def __init__(
        self,
        calls: list[str],
        *,
        table: SourceTable | None = None,
        max_lsn: Lsn,
        min_lsn: Lsn | None = None,
        changes: Iterable[FakeChange] = (),
        current_ids: Iterable[int] = (),
        time_until_cleanup: timedelta = timedelta(days=7),
    ) -> None:
        self.calls = calls
        self.table = table or orders_table()
        self.current_max_lsn = max_lsn
        self.current_min_lsn = min_lsn or lsn(1)
        self.changes = list(changes)
        self.current_ids = list(current_ids)
        self.cleanup_in = time_until_cleanup

    def describe(self, table: TableConfig) -> SourceTable:
        self.calls.append("source.describe")
        if table.primary_key:
            return replace(self.table, key=table.primary_key)
        return self.table

    def max_lsn(self) -> Lsn:
        self.calls.append("source.max_lsn")
        return self.current_max_lsn

    def min_lsn(self, table: SourceTable) -> Lsn:
        self.calls.append("source.min_lsn")
        return self.current_min_lsn

    def has_changes(self, table: TableRef, after: Lsn) -> bool:
        self.calls.append("source.has_changes")
        return any(change.lsn > after for change in self.changes)

    def time_until_cleanup(self, lsn: Lsn) -> timedelta:
        self.calls.append("source.time_until_cleanup")
        return self.cleanup_in

    def read_changes(self, table: SourceTable, window: LsnWindow) -> Iterator[pa.RecordBatch]:
        self.calls.append("source.read_changes")
        assert window.after is not None
        in_window = [c for c in self.changes if window.after < c.lsn <= window.up_to]
        yield pa.RecordBatch.from_pydict(
            {
                "OrderId": [c.order_id for c in in_window],
                CDC_LSN: [c.lsn.value for c in in_window],
                CDC_OP: [c.op for c in in_window],
            }
        )

    def read_snapshot(self, table: SourceTable) -> Iterator[pa.RecordBatch]:
        self.calls.append("source.read_snapshot")
        yield pa.RecordBatch.from_pydict(
            {
                "OrderId": self.current_ids,
                CDC_LSN: [None] * len(self.current_ids),
                CDC_OP: [OP_SNAPSHOT] * len(self.current_ids),
            }
        )


class FakeStager:
    """Keeps uploaded batches in a dict keyed by stage path."""

    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.files: dict[str, list[pa.RecordBatch]] = {}

    def clear(self, table: TableRef) -> None:
        self.calls.append("stager.clear")
        self.files.clear()

    def put(self, table: TableRef, run_id: str, batches: Iterable[pa.RecordBatch]) -> StagedFiles:
        self.calls.append("stager.put")
        kept = [batch for batch in batches if batch.num_rows]
        rows = sum(batch.num_rows for batch in kept)
        paths: tuple[str, ...] = ()
        if rows:
            path = f"{stage_run_prefix(table, run_id)}part-0001.parquet"
            self.files[path] = kept
            paths = (path,)
        return StagedFiles(
            table=table,
            run_id=run_id,
            paths=paths,
            rows=rows,
            bytes=sum(batch.nbytes for batch in kept),
        )

    def remove(self, staged: StagedFiles) -> None:
        self.calls.append("stager.remove")
        for path in staged.paths:
            del self.files[path]


@dataclass(frozen=True)
class AppliedRun:
    """What one committed apply call loaded."""

    run_id: str
    paths: tuple[str, ...]
    snapshot: bool


class FakeDestination:
    """Watermarks, table columns and committed runs held in dicts.

    ``apply`` models the transaction: it changes nothing unless the conditional watermark
    update succeeds. ``during_apply`` runs inside the transaction, before that update, so a
    test can simulate another run committing first.
    """

    def __init__(
        self,
        calls: list[str],
        *,
        watermarks: dict[TableRef, Lsn] | None = None,
        columns: dict[TableRef, dict[str, str]] | None = None,
        during_apply: Callable[[], None] | None = None,
    ) -> None:
        self.calls = calls
        self.watermarks = dict(watermarks or {})
        self.columns = dict(columns or {})
        self.during_apply = during_apply
        self.applied: dict[TableRef, list[AppliedRun]] = {}

    def read_watermark(self, table: TableRef) -> Lsn | None:
        self.calls.append("destination.read_watermark")
        return self.watermarks.get(table)

    def ensure_objects(self, table: SourceTable) -> tuple[Column, ...]:
        self.calls.append("destination.ensure_objects")
        mapped = {column_name(c.name): c.snowflake_type for c in table.columns}
        existing = self.columns.get(table.table)
        if existing is None:
            self.columns[table.table] = mapped
            return ()
        to_add = plan_schema_change(table.table, existing, table.columns)
        self.columns[table.table] = existing | {
            column_name(c.name): c.snowflake_type for c in to_add
        }
        return to_add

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
        self.calls.append("destination.apply")
        if self.during_apply is not None:
            self.during_apply()
        if self.watermarks.get(config.table) != expected_watermark:
            raise ConcurrentRunError(config.table)
        self.watermarks[config.table] = window.up_to
        self.applied.setdefault(config.table, []).append(
            AppliedRun(run_id=run_id, paths=staged.paths, snapshot=window.after is None)
        )
        return ApplyResult(rows_inserted=staged.rows, rows_updated=0, rows_deleted=0, rows_pruned=0)
