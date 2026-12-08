# rmow-cdc

Batch replication of SQL Server tables into Snowflake using SQL Server Change Data Capture (CDC).

Each source table becomes two Snowflake tables: an append-only history of every change
(`DBO__ORDERS_CHANGES`) and a current-state table (`DBO__ORDERS`) where deletes are kept as
soft deletes. Runs are batch jobs (every few minutes, hourly or daily); a run with no source
changes does not touch Snowflake, so the warehouse stays suspended.

The core library has no Dagster dependency. An optional Dagster component turns a short YAML
file into one Dagster asset per table.

Design and decisions: [issue #1](https://github.com/cody-scott/rmow-cdc/issues/1).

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
