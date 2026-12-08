# Working in rmow-cdc

`rmow_cdc` copies SQL Server CDC changes into Snowflake on batch schedules. The design and
every decision behind it are in the parent issue,
[#1 Batch CDC replication from SQL Server to Snowflake](https://github.com/cody-scott/rmow-cdc/issues/1).
Read it before changing behaviour; if a change contradicts a decision there, raise it first.

## Required checks

Every change passes all of these:

```sh
uv run ruff check
uv run ruff format --check
uv run mypy          # strict
uv run pytest        # unit tests; integration tests are deselected by default
```

SQL Server integration tests need Docker and are marked `integration`:
`uv run pytest -m integration`. Snowflake is never called in tests.

## Branches and pull requests

- One plan step per pull request, on its own branch from an up-to-date `main`
  (for example `step2-core`).
- The PR description says `Closes #N` for the step's issue.
- Tests ship with the code they cover. Every affected doc is updated in the same PR.
- No new runtime dependency without the reason written in the PR.

## Core / Dagster boundary

- The core (everything in `src/rmow_cdc/` except `src/rmow_cdc/dagster/`) must not import
  `dagster` or `dagster_snowflake`. Ruff rule `TID251` enforces this, and
  `tests/test_core_without_dagster.py` imports every core module with Dagster blocked.
- The core takes plain connection factories (`Callable[[], pyodbc.Connection]`,
  `Callable[[], snowflake.connector.SnowflakeConnection]`). Adapting Dagster resources to
  them happens in `rmow_cdc/dagster/`.
- `replicate_table` is the core's public API. There is no CLI.

## Readability rules

Code is written for a reader who knows Python and SQL but not this repo.

- Plain functions, frozen dataclasses and `typing.Protocol`. No metaclasses, decorators that
  hide control flow, deep inheritance or clever generics.
- `replicate_table` reads top to bottom in the same order as the Behaviour section of #1,
  with each step in a small named helper.
- Each SQL statement is built by one small, named function that returns the whole statement,
  and is pinned by a golden-file test, so reviewers read real SQL.
- Descriptive names. Public functions have Google-style docstrings that explain why, not what.
- Every CDC or Snowflake quirk gets a short comment with a link to the Microsoft or Snowflake docs.
- Ruff enforces `E,F,I,B,UP,SIM,N,C90,D,TID` (max complexity 10); mypy runs with `--strict`.

## Long-term cost rules

Weigh Snowflake spend, storage growth and maintenance in every design choice, not just build cost.

- **Compute:** runs with no source changes must not connect to Snowflake (the warehouse must not
  resume). Each table is merged once per run.
- **Cost visibility:** every Snowflake session sets `QUERY_TAG = 'rmow_cdc:<table>:<run_id>'`.
- **History stays cheap to read:** the MERGE reads only this run's slice of `_CHANGES`, filtered by
  `_CDC_LSN` range, so micro-partition pruning keeps it fast as history grows.
- **Storage:** history is append-only; `changes_retention_days` exists for fast-growing tables.
- **Maintenance:** few settings (each one is code to keep), few dependencies (locked in `uv.lock`),
  and all Dagster-specific code in `rmow_cdc/dagster/` so Dagster upgrades touch one module.
  Write known future cost drivers down in an issue rather than building for them early.
