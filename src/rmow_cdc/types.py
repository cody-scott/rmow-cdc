"""SQL Server to Snowflake type mapping, and which type changes the target can absorb.

Where Snowflake's storage does not depend on a size, the mapping uses the widest size, so a
DBA widening a source column (``int`` to ``bigint``, ``varchar(50)`` to ``varchar(200)``,
``decimal(10,2)`` to ``decimal(18,2)``) is not a schema change in Snowflake:

- string length does not affect storage or performance:
  https://docs.snowflake.com/en/sql-reference/data-types-text#varchar
- number precision does not affect storage (scale does matter, so it is kept):
  https://docs.snowflake.com/en/sql-reference/data-types-numeric#impact-of-precision-and-scale-on-storage-size

Mapping reference: https://learn.microsoft.com/sql/t-sql/data-types/data-types-transact-sql
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from rmow_cdc.errors import SchemaDriftError, UnsupportedTypeError
from rmow_cdc.models import Column, TableRef
from rmow_cdc.naming import column_name

_FIXED_TYPES = {
    "bigint": "NUMBER(38,0)",
    "int": "NUMBER(38,0)",
    "smallint": "NUMBER(38,0)",
    "tinyint": "NUMBER(38,0)",
    "money": "NUMBER(38,4)",
    "smallmoney": "NUMBER(38,4)",
    "bit": "BOOLEAN",
    "float": "FLOAT",
    "real": "FLOAT",
    "date": "DATE",
    "datetime": "TIMESTAMP_NTZ(3)",
    "smalldatetime": "TIMESTAMP_NTZ(0)",
    "uniqueidentifier": "VARCHAR(36)",
    "char": "VARCHAR",
    "varchar": "VARCHAR",
    "nchar": "VARCHAR",
    "nvarchar": "VARCHAR",
    "text": "VARCHAR",
    "ntext": "VARCHAR",
    "xml": "VARCHAR",
    "binary": "BINARY",
    "varbinary": "BINARY",
    "image": "BINARY",
    # rowversion is reported by sys.types under its old name, timestamp.
    "timestamp": "BINARY",
    "rowversion": "BINARY",
    "geography": "GEOGRAPHY",
    "geometry": "GEOMETRY",
}

# Types whose fractional-second precision is carried over: SQL Server's default is 7.
_TIME_TYPES = {
    "datetime2": "TIMESTAMP_NTZ",
    "datetimeoffset": "TIMESTAMP_TZ",
    "time": "TIME",
}
_DEFAULT_TIME_PRECISION = 7

# Columns that CDC may report as NULL in an update row when they did not change.
# https://learn.microsoft.com/sql/relational-databases/system-tables/cdc-capture-instance-ct-transact-sql
_ALWAYS_LOB = {"text", "ntext", "image", "xml", "geography", "geometry"}
_LOB_WHEN_MAX = {"varchar", "nvarchar", "varbinary"}
_SPATIAL = {"geography", "geometry"}

# A type as declared: a name and optional arguments, for example "decimal(18, 2)".
_DECLARATION = re.compile(r"^\s*(?P<name>\w+)\s*(?:\((?P<args>[^)]*)\))?\s*$")


def column_from_source(table: TableRef, name: str, source_type: str) -> Column:
    """Map one SQL Server column to the Snowflake type it is stored as.

    Args:
        table: The table the column belongs to, named in errors.
        name: The SQL Server column name.
        source_type: The type as declared, for example ``decimal(18,2)`` or ``nvarchar(max)``.

    Raises:
        UnsupportedTypeError: For ``hierarchyid`` and ``sql_variant``, which have no Snowflake
            type that keeps their meaning, and for any type not mapped here. The table fails
            before anything is loaded instead of loading a wrong value.
    """
    match = _DECLARATION.match(source_type)
    if match is None:
        raise UnsupportedTypeError(table, name, source_type)
    type_name = match["name"].lower()
    args = [arg.strip().lower() for arg in (match["args"] or "").split(",") if arg.strip()]
    snowflake_type = _snowflake_type(type_name, args)
    if snowflake_type is None:
        raise UnsupportedTypeError(table, name, source_type)
    return Column(
        name=name,
        source_type=source_type,
        snowflake_type=snowflake_type,
        is_lob=type_name in _ALWAYS_LOB or (type_name in _LOB_WHEN_MAX and args == ["max"]),
        is_spatial=type_name in _SPATIAL,
    )


def _snowflake_type(type_name: str, args: list[str]) -> str | None:
    if type_name in _FIXED_TYPES:
        return _FIXED_TYPES[type_name]
    if type_name in _TIME_TYPES:
        precision = args[0] if args else str(_DEFAULT_TIME_PRECISION)
        return f"{_TIME_TYPES[type_name]}({precision})"
    if type_name in ("decimal", "numeric"):
        # decimal(p) and bare decimal have scale 0.
        scale = args[1] if len(args) == 2 else "0"
        return f"NUMBER(38,{scale})"
    return None


def plan_schema_change(
    table: TableRef, existing: Mapping[str, str], columns: Iterable[Column]
) -> tuple[Column, ...]:
    """Decide which columns to add to an existing Snowflake table, or fail on a type change.

    Columns that exist only in Snowflake (dropped from the source, or ``_CDC_*`` metadata)
    are left alone; new loads write NULL to them.

    Args:
        table: The source table, named in errors.
        existing: Snowflake column name to type, as the destination reads it. Empty when the
            table does not exist yet.
        columns: The source columns, already mapped.

    Returns:
        The columns to add, in source order.

    Raises:
        SchemaDriftError: When a column's Snowflake type differs from its new mapping. The
            table fails before anything is loaded, because silently casting could corrupt data.
    """
    existing_types = {name.upper(): normalize_snowflake_type(t) for name, t in existing.items()}
    to_add = []
    for column in columns:
        current_type = existing_types.get(column_name(column.name))
        if current_type is None:
            to_add.append(column)
        elif current_type != normalize_snowflake_type(column.snowflake_type):
            raise SchemaDriftError(table, column.name, current_type, column.snowflake_type)
    return tuple(to_add)


# Snowflake reports a VARCHAR or BINARY declared without a length at its maximum length.
# https://docs.snowflake.com/en/sql-reference/data-types-text#varchar
_MAX_VARCHAR_LENGTH = 16_777_216
_MAX_BINARY_LENGTH = 8_388_608
_SIZED = re.compile(r"^(?P<name>VARCHAR|BINARY)\((?P<length>\d+)\)$")


def normalize_snowflake_type(snowflake_type: str) -> str:
    """Spell a Snowflake type the way this module does, so types compare as strings.

    ``number(38, 0)`` becomes ``NUMBER(38,0)``, and ``VARCHAR(16777216)`` (how Snowflake
    describes an unsized ``VARCHAR``) becomes ``VARCHAR``. Lengths at or above the default
    maximum are treated as unsized, so a raised Snowflake limit does not look like drift.
    """
    compact = re.sub(r"\s+", "", snowflake_type).upper()
    sized = _SIZED.match(compact)
    if sized:
        limit = _MAX_VARCHAR_LENGTH if sized["name"] == "VARCHAR" else _MAX_BINARY_LENGTH
        if int(sized["length"]) >= limit:
            return sized["name"]
    return compact
