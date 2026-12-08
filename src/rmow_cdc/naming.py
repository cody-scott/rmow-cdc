"""Snowflake names derived from source names. This is the one place naming rules live.

Snowflake identifiers are uppercase and prefixed with the source schema, so ``dbo.Orders``
becomes ``DBO__ORDERS`` and ``DBO__ORDERS_CHANGES``. SQL built from these names should quote
them (``"DBO__ORDERS"``): an uppercase quoted identifier is the same object as the unquoted
one, so users can still write ``select * from dbo__orders``, and quoting also lets source
columns named after reserved words (``Order``, ``Group``) work.
https://docs.snowflake.com/en/sql-reference/identifiers-syntax
"""

from __future__ import annotations

from rmow_cdc.models import TableRef

# Metadata columns written by the loader. Every one starts with _CDC_ so it cannot collide
# with a source column (SQL Server's own CDC columns start with __$ instead).
CDC_LSN = "_CDC_LSN"
CDC_SEQVAL = "_CDC_SEQVAL"
CDC_OP = "_CDC_OP"
CDC_LOADED_AT = "_CDC_LOADED_AT"
CDC_RUN_ID = "_CDC_RUN_ID"
CDC_DELETED = "_CDC_DELETED"
CDC_DELETED_AT = "_CDC_DELETED_AT"

# Values of _CDC_OP: insert, update, delete, and snapshot (a row read from the table itself).
OP_INSERT = "I"
OP_UPDATE = "U"
OP_DELETE = "D"
OP_SNAPSHOT = "S"

STATE_TABLE = "CDC_STATE"


def current_table_name(table: TableRef) -> str:
    """Name of the current-state table: ``dbo.Orders`` becomes ``DBO__ORDERS``.

    The source schema is kept in the name so ``dbo.Orders`` and ``sales.Orders`` can share one
    Snowflake schema without colliding.
    """
    return f"{table.schema}__{table.name}".upper()


def changes_table_name(table: TableRef) -> str:
    """Name of the append-only history table: ``DBO__ORDERS_CHANGES``."""
    return f"{current_table_name(table)}_CHANGES"


def column_name(source_column: str) -> str:
    """Snowflake name of a source column: the same name in uppercase."""
    return source_column.upper()


def changed_flag_column(source_column: str) -> str:
    """Name of the flag that says whether a large-object column changed in an update row.

    CDC can report an unchanged large-object column as NULL in an update, so the loader keeps
    the existing value unless this flag is true.
    https://learn.microsoft.com/sql/relational-databases/system-tables/cdc-capture-instance-ct-transact-sql
    """
    return f"_CDC_CHANGED__{column_name(source_column)}"


def stage_prefix(table: TableRef) -> str:
    """Stage folder holding every file for a table; cleared at the start of each run."""
    return f"{current_table_name(table)}/"


def stage_run_prefix(table: TableRef, run_id: str) -> str:
    """Stage folder for one run's files.

    Including the run id makes every file path unique, so ``COPY INTO`` never skips a file
    because it loaded one with the same name in the last 64 days.
    https://docs.snowflake.com/en/user-guide/data-load-considerations-load#load-metadata
    """
    return f"{stage_prefix(table)}{run_id}/"


def query_tag(table: TableRef, run_id: str) -> str:
    """``QUERY_TAG`` for every Snowflake session, so cost per table can be read from history.

    https://docs.snowflake.com/en/sql-reference/parameters#query-tag
    """
    return f"rmow_cdc:{current_table_name(table)}:{run_id}"
