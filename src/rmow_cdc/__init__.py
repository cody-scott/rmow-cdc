"""Batch replication of SQL Server CDC changes into Snowflake.

The core package has no Dagster dependency. The optional Dagster component lives in
``rmow_cdc.dagster`` and is installed with ``pip install "rmow-cdc[dagster]"``.
"""
