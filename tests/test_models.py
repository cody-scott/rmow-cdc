import pytest
from fakes import lsn

from rmow_cdc.models import (
    CaptureInstance,
    Lsn,
    LsnWindow,
    ReplicationResult,
    SourceTable,
    TableConfig,
    TableRef,
)

ORDERS = TableRef("dbo", "Orders")


def test_table_ref_parses_schema_dot_table() -> None:
    assert TableRef.parse("dbo.Orders") == ORDERS
    assert str(ORDERS) == "dbo.Orders"


@pytest.mark.parametrize("name", ["Orders", "db.dbo.Orders", ".Orders", "dbo."])
def test_table_ref_rejects_unqualified_names(name: str) -> None:
    with pytest.raises(ValueError, match="schema"):
        TableRef.parse(name)


def test_table_config_validates_key_and_retention() -> None:
    with pytest.raises(ValueError, match="repeats"):
        TableConfig(ORDERS, primary_key=("Id", "Id"))
    with pytest.raises(ValueError, match="empty"):
        TableConfig(ORDERS, primary_key=("",))
    with pytest.raises(ValueError, match="at least 1"):
        TableConfig(ORDERS, changes_retention_days=0)


def test_lsn_orders_by_value_and_prints_as_sql_server_hex() -> None:
    value = Lsn.from_hex("0x0000002A000001F80003")

    assert value.hex == "0x0000002A000001F80003"
    assert Lsn.from_hex(value.hex) == value
    assert lsn(5) < lsn(6) < lsn(256)
    assert lsn(255).next() == lsn(256)


def test_lsn_must_be_ten_bytes() -> None:
    with pytest.raises(ValueError, match="10 bytes"):
        Lsn(b"\x00")


def test_lsn_window_cannot_run_backwards() -> None:
    assert LsnWindow(after=lsn(5), up_to=lsn(5)).up_to == lsn(5)
    with pytest.raises(ValueError, match="backwards"):
        LsnWindow(after=lsn(6), up_to=lsn(5))


def test_source_table_has_one_or_two_capture_instances_oldest_first() -> None:
    old = CaptureInstance("dbo_Orders", lsn(1))
    new = CaptureInstance("dbo_Orders_v2", lsn(9))

    assert len(SourceTable(ORDERS, (), ("Id",), (old, new)).capture_instances) == 2
    with pytest.raises(ValueError, match="one or two"):
        SourceTable(ORDERS, (), ("Id",), ())
    with pytest.raises(ValueError, match="oldest first"):
        SourceTable(ORDERS, (), ("Id",), (new, old))


def test_replication_result_metadata_uses_hex_lsns() -> None:
    result = ReplicationResult(
        table=ORDERS,
        skipped=False,
        snapshot=False,
        lsn_from=lsn(5),
        lsn_to=lsn(9),
        rows_inserted=2,
        columns_added=("Note",),
    )

    assert result.as_metadata() == {
        "skipped": False,
        "snapshot": False,
        "lsn_from": "0x00000000000000000005",
        "lsn_to": "0x00000000000000000009",
        "rows_inserted": 2,
        "rows_updated": 0,
        "rows_deleted": 0,
        "files_staged": 0,
        "bytes_staged": 0,
        "columns_added": ["Note"],
        "rows_pruned": 0,
    }
