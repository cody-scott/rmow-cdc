"""``replicate_table``: copy one table's CDC changes into Snowflake.

The function reads top to bottom in the same order as the Behaviour section of the design
(https://github.com/cody-scott/rmow-cdc/issues/1). Each numbered step is a small helper below.
"""

from __future__ import annotations

import logging

from rmow_cdc.errors import CdcRetentionExceededError, MissingPrimaryKeyError
from rmow_cdc.models import (
    ApplyResult,
    Lsn,
    LsnWindow,
    ReplicationResult,
    SourceTable,
    StagedFiles,
    TableConfig,
    TableRef,
)
from rmow_cdc.protocols import ChangeSource, Destination, Stager
from rmow_cdc.retention import RETENTION_WARNING, RetentionState, retention_headroom

log = logging.getLogger(__name__)


def replicate_table(
    source: ChangeSource,
    stager: Stager,
    destination: Destination,
    config: TableConfig,
    *,
    run_id: str,
    hint: Lsn | None,
    resnapshot: bool = False,
) -> ReplicationResult:
    """Load one table's changes since the last run into its history and current tables.

    Safe to re-run after any failure: data and watermark commit together in the last step,
    so a failed run leaves Snowflake as it was.

    Args:
        source: Reads SQL Server CDC.
        stager: Uploads files to the Snowflake stage.
        destination: Snowflake tables, data and watermark.
        config: The table and its settings.
        run_id: Unique per run. Names the staged files and tags Snowflake rows and queries.
        hint: ``lsn_to`` from the last successful run. Lets a run with no changes finish
            without connecting to Snowflake. ``None`` when unknown.
        resnapshot: Reload the whole table, for example after a retention gap.

    Returns:
        What happened, for logs and Dagster metadata.

    Raises:
        CdcRetentionExceededError: Unloaded changes were cleaned up; re-run with
            ``resnapshot=True``.
        ConcurrentRunError: Another run loaded the table at the same time.
        MissingPrimaryKeyError: The table has no key to merge on.
        UnsupportedTypeError: A column's type cannot be replicated.
        SchemaDriftError: A column's type changed incompatibly.
    """
    table = config.table

    # 1. Stop before touching Snowflake if nothing changed since the last run.
    if hint is not None and not resnapshot and _nothing_to_load(source, table, hint):
        return ReplicationResult(
            table=table, skipped=True, snapshot=False, lsn_from=None, lsn_to=hint
        )

    # 2. Describe the source table.
    source_table = _describe(source, config)

    # 3. Read the watermark; snapshot if there is none, otherwise check nothing was lost.
    watermark = destination.read_watermark(table)
    snapshot = resnapshot or watermark is None
    if watermark is not None and not snapshot:
        _check_retention(source, source_table, watermark)
    window = LsnWindow(after=None if snapshot else watermark, up_to=source.max_lsn())

    # 4. Clear leftovers, extract the window and upload it.
    staged = _stage_window(source, stager, source_table, window, run_id)

    # 5. Create objects and add new columns, outside the transaction.
    columns_added = destination.ensure_objects(source_table)
    if columns_added:
        log.warning("%s: added columns %s", table, ", ".join(c.name for c in columns_added))

    # 6. Load the data and move the watermark in one transaction.
    applied = destination.apply(
        config, source_table, staged, window, expected_watermark=watermark, run_id=run_id
    )

    # 7. Remove the staged files and report.
    stager.remove(staged)
    return _report(table, window, staged, applied, tuple(c.name for c in columns_added))


def _nothing_to_load(source: ChangeSource, table: TableRef, hint: Lsn) -> bool:
    """Whether the run can stop: no changes after the hint, and no retention risk.

    A quiet table's watermark only moves when a run loads, so a table that is skipped for
    days drifts toward CDC cleanup. Running a load (of zero rows) before cleanup reaches it
    moves the watermark forward instead of failing later with a retention gap.
    """
    if source.has_changes(table, after=hint):
        return False
    headroom = source.time_until_cleanup(hint)
    if headroom < RETENTION_WARNING:
        log.info(
            "%s: no changes after %s, but CDC cleanup reaches it in %s; loading to move "
            "the watermark",
            table,
            hint,
            headroom,
        )
        return False
    log.info("%s: skipped, no changes after %s", table, hint)
    return True


def _describe(source: ChangeSource, config: TableConfig) -> SourceTable:
    source_table = source.describe(config)
    if not source_table.key:
        raise MissingPrimaryKeyError(config.table, "the capture instance has no index")
    column_names = {column.name for column in source_table.columns}
    unknown = [key for key in source_table.key if key not in column_names]
    if unknown:
        raise MissingPrimaryKeyError(
            config.table, f"key columns {', '.join(unknown)} are not captured columns"
        )
    return source_table


def _check_retention(source: ChangeSource, table: SourceTable, watermark: Lsn) -> None:
    status = retention_headroom(source, table, watermark)
    if status.state is RetentionState.GAP:
        raise CdcRetentionExceededError(table.table, watermark, status.min_lsn)
    if status.state is RetentionState.WARN:
        log.warning("%s: CDC cleanup reaches the watermark in %s", table.table, status.headroom)


def _stage_window(
    source: ChangeSource, stager: Stager, table: SourceTable, window: LsnWindow, run_id: str
) -> StagedFiles:
    stager.clear(table.table)
    if window.after is None:
        log.info("%s: snapshot as of %s", table.table, window.up_to)
        batches = source.read_snapshot(table)
    else:
        log.info("%s: changes after %s up to %s", table.table, window.after, window.up_to)
        batches = source.read_changes(table, window)
    return stager.put(table.table, run_id, batches)


def _report(
    table: TableRef,
    window: LsnWindow,
    staged: StagedFiles,
    applied: ApplyResult,
    columns_added: tuple[str, ...],
) -> ReplicationResult:
    result = ReplicationResult(
        table=table,
        skipped=False,
        snapshot=window.after is None,
        lsn_from=window.after,
        lsn_to=window.up_to,
        rows_inserted=applied.rows_inserted,
        rows_updated=applied.rows_updated,
        rows_deleted=applied.rows_deleted,
        files_staged=len(staged.paths),
        bytes_staged=staged.bytes,
        columns_added=columns_added,
        rows_pruned=applied.rows_pruned,
    )
    log.info(
        "%s: loaded %d rows (%d inserted, %d updated, %d deleted), watermark now %s",
        table,
        staged.rows,
        result.rows_inserted,
        result.rows_updated,
        result.rows_deleted,
        window.up_to,
    )
    return result
