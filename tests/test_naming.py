from rmow_cdc import naming
from rmow_cdc.models import TableRef

ORDERS = TableRef("dbo", "Orders")


def test_table_names_are_uppercase_and_schema_prefixed() -> None:
    assert naming.current_table_name(ORDERS) == "DBO__ORDERS"
    assert naming.changes_table_name(ORDERS) == "DBO__ORDERS_CHANGES"
    assert naming.current_table_name(TableRef("Sales", "OrderLines")) == "SALES__ORDERLINES"


def test_column_names() -> None:
    assert naming.column_name("OrderId") == "ORDERID"
    assert naming.changed_flag_column("Notes") == "_CDC_CHANGED__NOTES"


def test_metadata_column_names() -> None:
    assert [
        naming.CDC_LSN,
        naming.CDC_SEQVAL,
        naming.CDC_OP,
        naming.CDC_LOADED_AT,
        naming.CDC_RUN_ID,
        naming.CDC_DELETED,
        naming.CDC_DELETED_AT,
    ] == [
        "_CDC_LSN",
        "_CDC_SEQVAL",
        "_CDC_OP",
        "_CDC_LOADED_AT",
        "_CDC_RUN_ID",
        "_CDC_DELETED",
        "_CDC_DELETED_AT",
    ]


def test_stage_paths() -> None:
    assert naming.stage_prefix(ORDERS) == "DBO__ORDERS/"
    assert naming.stage_run_prefix(ORDERS, "abc-123") == "DBO__ORDERS/abc-123/"


def test_query_tag() -> None:
    assert naming.query_tag(ORDERS, "abc-123") == "rmow_cdc:DBO__ORDERS:abc-123"
