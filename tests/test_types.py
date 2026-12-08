import pytest

from rmow_cdc.errors import SchemaDriftError, UnsupportedTypeError
from rmow_cdc.models import Column, TableRef
from rmow_cdc.types import column_from_source, normalize_snowflake_type, plan_schema_change

TABLE = TableRef("dbo", "Orders")


@pytest.mark.parametrize(
    ("source_type", "snowflake_type", "is_lob", "is_spatial"),
    [
        ("tinyint", "NUMBER(38,0)", False, False),
        ("smallint", "NUMBER(38,0)", False, False),
        ("int", "NUMBER(38,0)", False, False),
        ("bigint", "NUMBER(38,0)", False, False),
        ("decimal(18,2)", "NUMBER(38,2)", False, False),
        ("numeric(10, 4)", "NUMBER(38,4)", False, False),
        ("decimal(9)", "NUMBER(38,0)", False, False),
        ("decimal", "NUMBER(38,0)", False, False),
        ("money", "NUMBER(38,4)", False, False),
        ("smallmoney", "NUMBER(38,4)", False, False),
        ("bit", "BOOLEAN", False, False),
        ("float", "FLOAT", False, False),
        ("real", "FLOAT", False, False),
        ("char(10)", "VARCHAR", False, False),
        ("varchar(50)", "VARCHAR", False, False),
        ("nchar(10)", "VARCHAR", False, False),
        ("nvarchar(200)", "VARCHAR", False, False),
        ("varchar(max)", "VARCHAR", True, False),
        ("nvarchar(MAX)", "VARCHAR", True, False),
        ("text", "VARCHAR", True, False),
        ("ntext", "VARCHAR", True, False),
        ("date", "DATE", False, False),
        ("time", "TIME(7)", False, False),
        ("time(3)", "TIME(3)", False, False),
        ("datetime", "TIMESTAMP_NTZ(3)", False, False),
        ("smalldatetime", "TIMESTAMP_NTZ(0)", False, False),
        ("datetime2", "TIMESTAMP_NTZ(7)", False, False),
        ("datetime2(3)", "TIMESTAMP_NTZ(3)", False, False),
        ("datetimeoffset", "TIMESTAMP_TZ(7)", False, False),
        ("datetimeoffset(0)", "TIMESTAMP_TZ(0)", False, False),
        ("uniqueidentifier", "VARCHAR(36)", False, False),
        ("binary(16)", "BINARY", False, False),
        ("varbinary(100)", "BINARY", False, False),
        ("varbinary(max)", "BINARY", True, False),
        ("image", "BINARY", True, False),
        ("timestamp", "BINARY", False, False),
        ("rowversion", "BINARY", False, False),
        ("xml", "VARCHAR", True, False),
        ("geography", "GEOGRAPHY", True, True),
        ("geometry", "GEOMETRY", True, True),
        ("NVARCHAR(50)", "VARCHAR", False, False),
    ],
)
def test_column_mapping(
    source_type: str, snowflake_type: str, is_lob: bool, is_spatial: bool
) -> None:
    assert column_from_source(TABLE, "Col", source_type) == Column(
        name="Col",
        source_type=source_type,
        snowflake_type=snowflake_type,
        is_lob=is_lob,
        is_spatial=is_spatial,
    )


@pytest.mark.parametrize("source_type", ["hierarchyid", "sql_variant", "cursor", "decimal(18"])
def test_unsupported_type_names_table_and_column(source_type: str) -> None:
    with pytest.raises(UnsupportedTypeError) as raised:
        column_from_source(TABLE, "Path", source_type)

    message = str(raised.value)
    assert f"dbo.Orders: column Path is {source_type}" in message


@pytest.mark.parametrize(
    ("described", "normalized"),
    [
        ("VARCHAR(16777216)", "VARCHAR"),
        ("VARCHAR(134217728)", "VARCHAR"),
        ("VARCHAR(36)", "VARCHAR(36)"),
        ("BINARY(8388608)", "BINARY"),
        ("BINARY(10)", "BINARY(10)"),
        ("number(38, 2)", "NUMBER(38,2)"),
        ("TIMESTAMP_NTZ(3)", "TIMESTAMP_NTZ(3)"),
    ],
)
def test_normalize_snowflake_type(described: str, normalized: str) -> None:
    assert normalize_snowflake_type(described) == normalized


def columns(*declarations: tuple[str, str]) -> list[Column]:
    return [column_from_source(TABLE, name, source_type) for name, source_type in declarations]


def test_new_table_adds_every_column() -> None:
    source = columns(("Id", "int"), ("Name", "nvarchar(50)"))

    assert plan_schema_change(TABLE, {}, source) == tuple(source)


@pytest.mark.parametrize(
    ("old_type", "new_type"),
    [
        ("int", "bigint"),
        ("varchar(50)", "nvarchar(400)"),
        ("decimal(10,2)", "decimal(18,2)"),
        ("real", "float"),
        ("varbinary(100)", "varbinary(max)"),
    ],
)
def test_widening_the_source_type_is_allowed(old_type: str, new_type: str) -> None:
    existing = {"VALUE": column_from_source(TABLE, "Value", old_type).snowflake_type}

    assert plan_schema_change(TABLE, existing, columns(("Value", new_type))) == ()


@pytest.mark.parametrize(
    ("old_type", "new_type"),
    [
        ("decimal(18,2)", "decimal(18,4)"),
        ("int", "varchar(10)"),
        ("datetime2(3)", "datetime2(7)"),
        ("uniqueidentifier", "nvarchar(50)"),
        ("geometry", "geography"),
    ],
)
def test_incompatible_type_change_fails_naming_column_and_types(
    old_type: str, new_type: str
) -> None:
    old_snowflake = column_from_source(TABLE, "Value", old_type).snowflake_type
    new_snowflake = column_from_source(TABLE, "Value", new_type).snowflake_type

    with pytest.raises(SchemaDriftError) as raised:
        plan_schema_change(TABLE, {"VALUE": old_snowflake}, columns(("Value", new_type)))

    assert f"column Value is {old_snowflake} in Snowflake" in str(raised.value)
    assert f"now maps to {new_snowflake}" in str(raised.value)


def test_new_columns_are_added_and_dropped_or_metadata_columns_are_kept() -> None:
    existing = {"ID": "NUMBER(38,0)", "OLD": "VARCHAR(16777216)", "_CDC_LSN": "BINARY(10)"}
    source = columns(("Id", "int"), ("Added", "date"))

    assert plan_schema_change(TABLE, existing, source) == (source[1],)
