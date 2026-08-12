"""
onelake_reader.py
-----------------
Reads Delta tables directly from OneLake using the ``deltalake`` Python package
and a service-principal bearer token.

Usage:
    python discovery/onelake_reader.py                        # uses env defaults
    python discovery/onelake_reader.py --table customers      # specific table

Environment variables (loaded from .env via python-dotenv):
    FABRIC_TENANT_ID        – Azure AD tenant ID
    FABRIC_CLIENT_ID        – Service principal (app) client ID
    FABRIC_CLIENT_SECRET    – Service principal client secret
    FABRIC_WORKSPACE_ID     – Target Fabric workspace ID
    FABRIC_LAKEHOUSE_ID     – Target Fabric Lakehouse item ID

Dependencies:
    pip install deltalake pandas
"""

from __future__ import annotations

import argparse
import os
import sys
from typing import Any

# ---------------------------------------------------------------------------
# Allow running as `python discovery/onelake_reader.py` from the project root.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.dirname(__file__))

from dotenv import load_dotenv

from fabric_auth import get_onelake_token

# ---------------------------------------------------------------------------
# Environment
# ---------------------------------------------------------------------------
_env_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_env_path)

_REQUIRED_ENV = ("FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID")
_missing = [v for v in _REQUIRED_ENV if not os.getenv(v)]
if _missing:
    raise EnvironmentError(
        f"Missing required environment variable(s): {', '.join(_missing)}. "
        "Add them to your .env file."
    )

WORKSPACE_ID: str = os.environ["FABRIC_WORKSPACE_ID"]
LAKEHOUSE_ID: str = os.environ["FABRIC_LAKEHOUSE_ID"]


# ---------------------------------------------------------------------------
# OneLake path builder
# ---------------------------------------------------------------------------
def _onelake_table_path(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
) -> str:
    """Build the abfss:// path for a Delta table in OneLake.

    OneLake follows the ADLS Gen2 convention:
        abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/{table_name}
    """
    return (
        f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com"
        f"/{lakehouse_id}/Tables/{table_name}"
    )


def _storage_options(token: str) -> dict[str, str]:
    """Build the storage_options dict for deltalake with a bearer token."""
    return {
        "bearer_token": token,
        "use_fabric_endpoint": "true",
    }


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------
def get_table_schema(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
) -> list[dict[str, str]]:
    """Return column names and types from a Delta table's schema.

    No row scan is needed — this reads only the Delta log metadata.

    Parameters
    ----------
    workspace_id : str
        Fabric workspace ID (GUID).
    lakehouse_id : str
        Fabric Lakehouse item ID (GUID).
    table_name : str
        Name of the Delta table under /Tables/.

    Returns
    -------
    list[dict[str, str]]
        Each dict has keys ``name`` and ``type``, e.g.
        ``[{"name": "customer_id", "type": "int"}, ...]``

    Raises
    ------
    RuntimeError
        If the Delta table cannot be opened or read.
    """
    from deltalake import DeltaTable

    path = _onelake_table_path(workspace_id, lakehouse_id, table_name)
    token = get_onelake_token()

    try:
        dt = DeltaTable(path, storage_options=_storage_options(token))
        schema = dt.schema()
        return [
            {"name": field.name, "type": str(field.type)}
            for field in schema.fields
        ]
    except Exception as exc:
        raise RuntimeError(
            f"Failed to read schema for table '{table_name}' at {path}.\n"
            f"  Error: {type(exc).__name__}: {exc}"
        ) from exc


def get_table_preview(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
    n: int = 20,
) -> "pandas.DataFrame":
    """Return the first N rows of a Delta table as a pandas DataFrame.

    Parameters
    ----------
    workspace_id : str
        Fabric workspace ID (GUID).
    lakehouse_id : str
        Fabric Lakehouse item ID (GUID).
    table_name : str
        Name of the Delta table under /Tables/.
    n : int
        Maximum number of rows to return (default 20).

    Returns
    -------
    pandas.DataFrame
        First N rows from the table.

    Raises
    ------
    RuntimeError
        If the Delta table cannot be opened or read.
    """
    import pandas as pd
    from deltalake import DeltaTable

    path = _onelake_table_path(workspace_id, lakehouse_id, table_name)
    token = get_onelake_token()

    try:
        dt = DeltaTable(path, storage_options=_storage_options(token))
        # Convert to PyArrow table first, then take head rows, then to pandas
        arrow_table = dt.to_pyarrow_table()
        limited = arrow_table.slice(0, n)
        return limited.to_pandas()
    except Exception as exc:
        raise RuntimeError(
            f"Failed to read preview for table '{table_name}' at {path}.\n"
            f"  Error: {type(exc).__name__}: {exc}"
        ) from exc


# ---------------------------------------------------------------------------
# CLI / __main__
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Read a Delta table from OneLake and display schema + preview."
    )
    parser.add_argument(
        "--table",
        default=None,
        help="Table name to read (default: auto-detect from Fabric REST API)",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=10,
        help="Number of preview rows to display (default: 10)",
    )
    args = parser.parse_args()

    # If no table specified, try to discover one
    table_name = args.table
    if not table_name:
        print("No --table specified. Attempting to discover tables via Fabric REST API...")
        try:
            from fabric_auth import get_fabric_token
            import requests

            fabric_token = get_fabric_token()
            url = (
                f"https://api.fabric.microsoft.com/v1"
                f"/workspaces/{WORKSPACE_ID}/lakehouses/{LAKEHOUSE_ID}"
            )
            resp = requests.get(
                url,
                headers={"Authorization": f"Bearer {fabric_token}"},
                timeout=30,
            )
            resp.raise_for_status()
            lakehouse_name = resp.json().get("displayName", LAKEHOUSE_ID)
            print(f"Lakehouse: {lakehouse_name}")

            # Try listing tables (may fail for schema-enabled lakehouses)
            tables_url = f"{url}/tables"
            tables_resp = requests.get(
                tables_url,
                headers={"Authorization": f"Bearer {fabric_token}"},
                timeout=30,
            )
            if tables_resp.status_code == 200:
                tables = tables_resp.json().get("data", [])
                if tables:
                    table_name = tables[0].get("name")
                    print(f"Auto-selected first table: '{table_name}'")
                else:
                    print("No tables found in this Lakehouse.")
                    sys.exit(1)
            else:
                print(
                    "Could not list tables (schema-enabled Lakehouse). "
                    "Please specify --table explicitly."
                )
                sys.exit(1)
        except Exception as exc:
            print(f"Auto-discovery failed: {exc}")
            print("Please specify --table explicitly.")
            sys.exit(1)

    # ── Schema ──────────────────────────────────────────────────────────
    print(f"\n{'='*60}")
    print(f"  Table: {table_name}")
    print(f"  Workspace: {WORKSPACE_ID}")
    print(f"  Lakehouse: {LAKEHOUSE_ID}")
    print(f"{'='*60}")

    print("\n--- Schema ---")
    try:
        schema = get_table_schema(WORKSPACE_ID, LAKEHOUSE_ID, table_name)
        print(f"{'Column':<30}  Type")
        print("-" * 50)
        for col in schema:
            print(f"{col['name']:<30}  {col['type']}")
        print(f"\nTotal columns: {len(schema)}")
    except RuntimeError as exc:
        print(f"Schema read failed:\n  {exc}")
        sys.exit(1)

    # ── Preview rows ────────────────────────────────────────────────────
    print(f"\n--- Preview (first {args.rows} rows) ---")
    try:
        df = get_table_preview(WORKSPACE_ID, LAKEHOUSE_ID, table_name, n=args.rows)
        print(df.to_string(index=False))
        print(f"\nRows shown: {len(df)}")
    except RuntimeError as exc:
        print(f"Preview read failed:\n  {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
