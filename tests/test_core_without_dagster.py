"""The core package must import with Dagster unavailable (see AGENTS.md, core/Dagster boundary)."""

import subprocess
import sys

# Setting a module to None in sys.modules makes any `import` of it raise ImportError.
# Every core module is imported, not just the package, so a stray Dagster import anywhere
# outside rmow_cdc.dagster fails this test.
IMPORT_CORE_WITH_DAGSTER_BLOCKED = """
import importlib
import pkgutil
import sys

sys.modules["dagster"] = None
sys.modules["dagster_snowflake"] = None

import rmow_cdc

for module in pkgutil.walk_packages(rmow_cdc.__path__, prefix="rmow_cdc."):
    if module.name == "rmow_cdc.dagster" or module.name.startswith("rmow_cdc.dagster."):
        continue
    importlib.import_module(module.name)
"""


def test_core_imports_without_dagster() -> None:
    result = subprocess.run(
        [sys.executable, "-c", IMPORT_CORE_WITH_DAGSTER_BLOCKED],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
