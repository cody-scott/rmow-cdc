# rmow-cdc

Batch replication of SQL Server tables into Snowflake using SQL Server Change Data Capture (CDC).

Each source table becomes two Snowflake tables: an append-only history of every change
(`DBO__ORDERS_CHANGES`) and a current-state table (`DBO__ORDERS`) where deletes are kept as
soft deletes. Runs are batch jobs (every few minutes, hourly or daily); a run with no source
changes does not touch Snowflake, so the warehouse stays suspended.

The core library has no Dagster dependency. An optional Dagster component turns a short YAML
file into one Dagster asset per table.

Design and decisions: [issue #1](https://github.com/cody-scott/rmow-cdc/issues/1).

## Architecture

`replicate_table(source, stager, destination, config, *, run_id, hint, resnapshot)` copies one
table. It works only through three protocols (`rmow_cdc/protocols.py`), so the core is tested
with in-memory fakes and never needs a database:

| Protocol | Does | Implemented by |
|---|---|---|
| `ChangeSource` | Describes the table and reads CDC changes or a snapshot as Arrow batches. | `rmow_cdc.sqlserver` (step 3) |
| `Stager` | Writes batches as Parquet and uploads them to the table's stage folder. | `rmow_cdc.snowflake` (step 4) |
| `Destination` | Creates tables, then loads data and moves the watermark in one transaction. | `rmow_cdc.snowflake` (step 4) |

Each run follows these steps, in this order:

1. **Hint skip.** If the last run's `lsn_to` is known and the source has no changes after it,
   stop without connecting to Snowflake, so the warehouse stays suspended. A quiet table
   still loads (zero rows) once CDC cleanup is within 48 hours of that LSN, which keeps its
   watermark ahead of cleanup.
2. **Describe** the source table. Fails on an unsupported type or a missing key.
3. **Watermark.** Read it from `CDC_STATE`. Snapshot if there is none or `resnapshot` is set.
   Otherwise fail if CDC cleanup already removed changes after it.
4. **Extract.** Clear the table's stage folder, then stream the window
   (watermark, `fn_cdc_get_max_lsn()`] into Parquet files on the stage.
5. **DDL.** Create missing objects and add new columns, outside the transaction.
6. **Apply.** In one transaction: `COPY INTO` the history table, MERGE into the current
   table, update the watermark only if it is unchanged, and prune old history if configured.
7. **Clean up.** Remove the staged files and return a `ReplicationResult`.

A failure before step 6 commits leaves data and watermark unchanged, so re-running is safe.

### Module map

Each concern lives in one place:

| Module | Owns |
|---|---|
| `rmow_cdc/replicate.py` | `replicate_table` and the steps above |
| `rmow_cdc/protocols.py` | `ChangeSource`, `Stager`, `Destination` |
| `rmow_cdc/models.py` | Values passed between steps: `TableRef`, `TableConfig`, `Lsn`, `SourceTable`, `ReplicationResult`, and others |
| `rmow_cdc/naming.py` | Snowflake table, column, `_CDC_*`, stage path and query tag names |
| `rmow_cdc/types.py` | SQL Server to Snowflake type mapping, and which type changes are allowed |
| `rmow_cdc/retention.py` | `retention_headroom`: how close a table is to losing changes to CDC cleanup |
| `rmow_cdc/errors.py` | Errors, each naming the table and the fix |
| `rmow_cdc/sqlserver/` | The SQL Server `ChangeSource` (step 3) |
| `rmow_cdc/snowflake/` | The Snowflake `Stager` and `Destination`, and every Snowflake SQL statement (step 4) |
| `rmow_cdc/dagster/` | The Dagster component; the only place Dagster is imported (step 5) |

Type mapping keeps the widest size where Snowflake's storage does not depend on it: strings
become `VARCHAR`, integers and decimals become `NUMBER(38, scale)`. Widening a source column
(`int` to `bigint`, `varchar(50)` to `varchar(200)`) is therefore not a Snowflake schema
change. A change Snowflake cannot hold, such as a new decimal scale, fails the table with
`SchemaDriftError`.

## Install

```sh
pip install rmow-cdc              # core library only
pip install "rmow-cdc[dagster]"   # core plus the Dagster component
```

The SQL Server connection uses `pyodbc`, which needs
[Microsoft ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server).

## Development

Requires [uv](https://docs.astral.sh/uv/). Python 3.12 is installed by uv if needed.

```sh
uv sync                       # installs the core, the dagster extra and dev tools

uv run ruff check             # lint
uv run ruff format --check    # formatting
uv run mypy                   # type check (strict)
uv run pytest                 # unit tests
uv run pytest -m integration  # SQL Server integration tests (needs Docker)
```

See [AGENTS.md](AGENTS.md) for code rules, the core/Dagster boundary and PR conventions.
