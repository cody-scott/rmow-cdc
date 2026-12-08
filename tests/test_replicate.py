import logging
from datetime import timedelta

import pytest
from fakes import (
    ORDERS,
    FakeChange,
    FakeChangeSource,
    FakeDestination,
    FakeStager,
    lsn,
    orders_table,
)

from rmow_cdc.errors import (
    CdcRetentionExceededError,
    ConcurrentRunError,
    MissingPrimaryKeyError,
    SchemaDriftError,
)
from rmow_cdc.models import ReplicationResult, TableConfig
from rmow_cdc.replicate import replicate_table
from rmow_cdc.types import column_from_source

CONFIG = TableConfig(ORDERS)
CHANGES = [FakeChange(lsn(3), "I", 1), FakeChange(lsn(6), "U", 1), FakeChange(lsn(8), "I", 2)]


def run(
    source: FakeChangeSource,
    stager: FakeStager,
    destination: FakeDestination,
    *,
    hint: int | None = None,
    resnapshot: bool = False,
    config: TableConfig = CONFIG,
) -> ReplicationResult:
    return replicate_table(
        source,
        stager,
        destination,
        config,
        run_id="run-1",
        hint=lsn(hint) if hint is not None else None,
        resnapshot=resnapshot,
    )


def test_hint_with_no_changes_skips_without_touching_snowflake() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9), changes=CHANGES)

    result = run(source, FakeStager(calls), FakeDestination(calls), hint=8)

    assert result == ReplicationResult(
        table=ORDERS, skipped=True, snapshot=False, lsn_from=None, lsn_to=lsn(8)
    )
    assert calls == ["source.has_changes", "source.time_until_cleanup"]


def test_hint_with_changes_loads_them() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9), changes=CHANGES)
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    result = run(source, FakeStager(calls), destination, hint=5)

    assert not result.skipped
    assert result.rows_inserted == 2


def test_quiet_table_near_cleanup_loads_anyway_to_move_the_watermark() -> None:
    calls: list[str] = []
    source = FakeChangeSource(
        calls, max_lsn=lsn(20), changes=CHANGES, time_until_cleanup=timedelta(hours=47)
    )
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(8)})

    result = run(source, FakeStager(calls), destination, hint=8)

    assert not result.skipped
    assert result.rows_inserted == 0
    assert result.files_staged == 0
    assert destination.watermarks[ORDERS] == lsn(20)


def test_first_run_snapshots_and_sets_watermark_to_max_lsn_taken_before_the_read() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9), current_ids=[1, 2, 3])
    stager = FakeStager(calls)
    destination = FakeDestination(calls)

    result = run(source, stager, destination)

    assert result.snapshot
    assert result.lsn_from is None
    assert result.lsn_to == lsn(9)
    assert result.rows_inserted == 3
    assert destination.watermarks[ORDERS] == lsn(9)
    assert destination.applied[ORDERS][0].snapshot
    assert calls.index("source.max_lsn") < calls.index("source.read_snapshot")


def test_incremental_run_loads_only_the_window_after_the_watermark() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9), changes=CHANGES)
    stager = FakeStager(calls)
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    result = run(source, stager, destination)

    assert not result.snapshot
    assert (result.lsn_from, result.lsn_to) == (lsn(5), lsn(9))
    assert result.rows_inserted == 2
    assert result.files_staged == 1
    assert result.bytes_staged > 0
    assert destination.applied[ORDERS][0].paths == ("DBO__ORDERS/run-1/part-0001.parquet",)
    assert destination.watermarks[ORDERS] == lsn(9)


def test_no_hint_and_no_changes_still_moves_the_watermark() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9))
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    result = run(source, FakeStager(calls), destination)

    assert result.files_staged == 0
    assert destination.watermarks[ORDERS] == lsn(9)


def test_retention_gap_raises_before_anything_is_staged() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(50), min_lsn=lsn(20), changes=CHANGES)
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    with pytest.raises(CdcRetentionExceededError) as raised:
        run(source, FakeStager(calls), destination)

    assert str(raised.value) == (
        "CDC retention exceeded for dbo.Orders: last loaded LSN 0x00000000000000000005 is "
        "older than the oldest available 0x00000000000000000014. "
        "Re-run with run config `resnapshot: true`."
    )
    assert "stager.clear" not in calls
    assert "destination.apply" not in calls


def test_resnapshot_bypasses_the_hint_and_the_retention_gap() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(50), min_lsn=lsn(20), current_ids=[1, 2])
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    result = run(source, FakeStager(calls), destination, hint=5, resnapshot=True)

    assert result.snapshot
    assert destination.watermarks[ORDERS] == lsn(50)
    assert "source.has_changes" not in calls
    assert "source.min_lsn" not in calls


def test_concurrent_watermark_change_raises_and_commits_nothing() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9), changes=CHANGES)
    stager = FakeStager(calls)
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    def other_run_commits() -> None:
        destination.watermarks[ORDERS] = lsn(7)

    destination.during_apply = other_run_commits

    with pytest.raises(ConcurrentRunError, match="concurrent run detected for dbo.Orders"):
        run(source, stager, destination)

    assert destination.watermarks[ORDERS] == lsn(7)
    assert ORDERS not in destination.applied
    assert "stager.remove" not in calls


def test_steps_run_in_order_with_ddl_before_apply() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9), changes=CHANGES)
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    run(source, FakeStager(calls), destination)

    assert calls == [
        "source.describe",
        "destination.read_watermark",
        "source.min_lsn",
        "source.time_until_cleanup",
        "source.max_lsn",
        "stager.clear",
        # put pulls batches from the source as it writes, so nothing is held in memory.
        "stager.put",
        "source.read_changes",
        "destination.ensure_objects",
        "destination.apply",
        "stager.remove",
    ]


def test_staged_files_are_removed_after_commit() -> None:
    calls: list[str] = []
    stager = FakeStager(calls)
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)})

    run(FakeChangeSource(calls, max_lsn=lsn(9), changes=CHANGES), stager, destination)

    assert stager.files == {}


def test_table_without_key_fails_naming_the_table() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, table=orders_table(key=()), max_lsn=lsn(9))

    with pytest.raises(MissingPrimaryKeyError, match="dbo.Orders"):
        run(source, FakeStager(calls), FakeDestination(calls))

    assert not any(call.startswith("destination") for call in calls)


def test_key_override_must_name_captured_columns() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9))
    config = TableConfig(ORDERS, primary_key=("OrderId", "LineNo"))

    with pytest.raises(MissingPrimaryKeyError, match="LineNo"):
        run(source, FakeStager(calls), FakeDestination(calls), config=config)


def test_new_source_column_is_added_and_reported(caplog: pytest.LogCaptureFixture) -> None:
    calls: list[str] = []
    note = column_from_source(ORDERS, "Note", "nvarchar(200)")
    source = FakeChangeSource(calls, table=orders_table(extra_columns=(note,)), max_lsn=lsn(9))
    existing = {"ORDERID": "NUMBER(38,0)", "AMOUNT": "NUMBER(38,2)", "_CDC_LSN": "BINARY(10)"}
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)}, columns={ORDERS: existing})

    with caplog.at_level(logging.WARNING):
        result = run(source, FakeStager(calls), destination)

    assert result.columns_added == ("Note",)
    assert destination.columns[ORDERS]["NOTE"] == "VARCHAR"
    assert "added columns Note" in caplog.text


def test_incompatible_type_change_fails_before_loading() -> None:
    calls: list[str] = []
    source = FakeChangeSource(calls, max_lsn=lsn(9))
    existing = {"ORDERID": "VARCHAR(16777216)", "AMOUNT": "NUMBER(38,2)"}
    destination = FakeDestination(calls, watermarks={ORDERS: lsn(5)}, columns={ORDERS: existing})

    with pytest.raises(SchemaDriftError, match="OrderId"):
        run(source, FakeStager(calls), destination)

    assert "destination.apply" not in calls
    assert destination.watermarks[ORDERS] == lsn(5)
