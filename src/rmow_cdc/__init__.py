"""Batch replication of SQL Server CDC changes into Snowflake.

``replicate_table`` is the public API. The core package has no Dagster dependency; the
optional Dagster component lives in ``rmow_cdc.dagster`` and is installed with
``pip install "rmow-cdc[dagster]"``.
"""

from rmow_cdc.models import Lsn, ReplicationResult, TableConfig, TableRef
from rmow_cdc.replicate import replicate_table

__all__ = ["Lsn", "ReplicationResult", "TableConfig", "TableRef", "replicate_table"]
