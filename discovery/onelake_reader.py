"""
onelake_reader.py
-----------------
Reads Delta tables directly from OneLake using the ``deltalake`` Python package
and a service-principal bearer token.

Supports both flat (non-schema) and schema-enabled Lakehouses:
    Flat:           Tables/{table_name}
    Schema-enabled: Tables/{schema_name}/{table_name}

Usage:
    python discovery/onelake_reader.py --list                   # list all tables
    python discovery/onelake_reader.py --table customers        # flat Lakehouse
    python discovery/onelake_reader.py --table customers --schema dbo  # schema-enabled
    python discovery/onelake_reader.py                          # auto-detect first table
    python discovery/onelake_reader.py --profile-all            # profile every table in LAKEHOUSE_ID
    python discovery/onelake_reader.py --profile-all --lakehouse-id <id>  # override lakehouse

Environment variables (loaded from .env via python-dotenv):
    FABRIC_TENANT_ID        - Azure AD tenant ID
    FABRIC_CLIENT_ID        - Service principal (app) client ID
    FABRIC_CLIENT_SECRET    - Service principal client secret
    FABRIC_WORKSPACE_ID     - Target Fabric workspace ID
    FABRIC_LAKEHOUSE_ID     - Target Fabric Lakehouse item ID

Dependencies:
    pip install deltalake pandas requests msal python-dotenv
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from typing import Any

# ---------------------------------------------------------------------------
# Allow running as `python discovery/onelake_reader.py` from the project root.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.dirname(__file__))

import requests
from dotenv import load_dotenv

from fabric_auth import get_fabric_token, get_onelake_token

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
# Fabric REST API: list schemas and tables
# ---------------------------------------------------------------------------
def list_schemas_and_tables(
    workspace_id: str,
    lakehouse_id: str,
) -> list[dict[str, str | None]]:
    """List all tables in a Lakehouse, including schema names.

    Strategy:
        1. Try the Fabric REST API ``GET .../lakehouses/{id}/tables``.
        2. If that returns ``UnsupportedOperationForSchemasEnabledLakehouse``,
           fall back to scanning the OneLake filesystem (ADLS Gen2 path listing)
           to discover schemas and tables.

    Returns a list of dicts with keys ``schema_name`` (str or None) and
    ``table_name`` (str).

    Parameters
    ----------
    workspace_id : str
        Fabric workspace ID (GUID).
    lakehouse_id : str
        Fabric Lakehouse item ID (GUID).

    Returns
    -------
    list[dict[str, str | None]]
        Each dict: ``{"schema_name": "dbo" | None, "table_name": "customers"}``

    Raises
    ------
    RuntimeError
        If both strategies fail.
    """
    # ── Strategy 1: Fabric REST API (works for non-schema Lakehouses) ──
    token = get_fabric_token()
    rest_url = (
        f"https://api.fabric.microsoft.com/v1"
        f"/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables"
    )

    try:
        resp = requests.get(
            rest_url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=30,
        )
        # If the REST API works, use it
        if resp.status_code == 200:
            data = resp.json().get("data", [])
            results: list[dict[str, str | None]] = []
            for entry in data:
                results.append({
                    "schema_name": entry.get("schemaName") or None,
                    "table_name": entry.get("name", ""),
                })
            return results

        # Check if this is the schema-enabled error
        error_body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
        error_code = error_body.get("errorCode", "")
        if error_code != "UnsupportedOperationForSchemasEnabledLakehouse":
            raise RuntimeError(
                f"Fabric REST API returned {resp.status_code}.\n"
                f"  URL: {rest_url}\n"
                f"  Body: {resp.text[:500]}"
            )
    except requests.RequestException as exc:
        raise RuntimeError(
            f"Failed to reach Fabric REST API.\n"
            f"  URL: {rest_url}\n"
            f"  Error: {type(exc).__name__}: {exc}"
        ) from exc

    # ── Strategy 2: OneLake filesystem scan (schema-enabled Lakehouses) ─
    return _list_tables_via_filesystem(workspace_id, lakehouse_id)


# System directories in a schema-enabled Lakehouse that are NOT user tables
_SYSTEM_DIRS = frozenset({"Files", "Functions", "TableMaintenance", "Tables"})


def _list_onelake_dirs(
    workspace_id: str,
    lakehouse_id: str,
    directory: str,
    token: str,
) -> list[dict[str, str]]:
    """List immediate subdirectories under a path in OneLake via ADLS Gen2 API.
    
    The ADLS Gen2 filesystem is the workspace, and the directory path must
    be prefixed with the lakehouse ID.
    """
    url = f"https://onelake.dfs.fabric.microsoft.com/{workspace_id}"
    
    # If the directory doesn't already start with the lakehouse_id, prefix it.
    if not directory.startswith(lakehouse_id):
        full_dir = f"{lakehouse_id}/{directory}"
    else:
        full_dir = directory
        
    resp = requests.get(
        url,
        params={"resource": "filesystem", "directory": full_dir, "recursive": "false"},
        headers={"Authorization": f"Bearer {token}"},
        timeout=30,
    )
    if resp.status_code != 200:
        return []
    paths = resp.json().get("paths", [])
    return [
        p for p in paths
        if p.get("isDirectory") == "true"
    ]


def _list_tables_via_filesystem(
    workspace_id: str,
    lakehouse_id: str,
) -> list[dict[str, str | None]]:
    """Scan the OneLake filesystem to discover schemas and tables.

    Schema-enabled layout:
        Tables/{schema_name}/{table_name}/_delta_log/
    """
    storage_token = get_onelake_token()
    results: list[dict[str, str | None]] = []

    # List top-level items under /Tables/
    top_level = _list_onelake_dirs(workspace_id, lakehouse_id, "Tables", storage_token)

    for item in top_level:
        dir_name = item["name"].rsplit("/", 1)[-1]  # e.g. "dbo" from "Tables/dbo"

        # Skip known system directories
        if dir_name in _SYSTEM_DIRS:
            continue

        # Check if this is a schema directory by listing its children
        children = _list_onelake_dirs(
            workspace_id, lakehouse_id, item["name"], storage_token
        )

        # If children contain _delta_log, this dir IS a table (flat layout)
        child_names = {c["name"].rsplit("/", 1)[-1] for c in children}
        if "_delta_log" in child_names:
            results.append({"schema_name": None, "table_name": dir_name})
            continue

        # Otherwise, treat dir_name as a schema and look for tables inside
        schema_name = dir_name
        for child in children:
            child_dir_name = child["name"].rsplit("/", 1)[-1]
            if child_dir_name in _SYSTEM_DIRS:
                continue
            # Verify this child is a Delta table by checking for _delta_log
            grandchildren = _list_onelake_dirs(
                workspace_id, lakehouse_id, child["name"], storage_token
            )
            gc_names = {g["name"].rsplit("/", 1)[-1] for g in grandchildren}
            if "_delta_log" in gc_names:
                results.append({"schema_name": schema_name, "table_name": child_dir_name})
            else:
                # Still include it — might be a table that hasn't been written yet
                # but exists as a directory
                results.append({"schema_name": schema_name, "table_name": child_dir_name})

    return results


# ---------------------------------------------------------------------------
# OneLake path builder
# ---------------------------------------------------------------------------
def _onelake_table_path(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
    schema_name: str | None = None,
) -> str:
    """Build the abfss:// path for a Delta table in OneLake.

    For flat Lakehouses:
        abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/{table_name}

    For schema-enabled Lakehouses:
        abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Tables/{schema_name}/{table_name}
    """
    base = (
        f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com"
        f"/{lakehouse_id}/Tables"
    )
    if schema_name:
        return f"{base}/{schema_name}/{table_name}"
    return f"{base}/{table_name}"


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
    schema_name: str | None = None,
) -> list[dict[str, str]]:
    """Return column names and types from a Delta table's schema.

    No row scan is needed - this reads only the Delta log metadata.

    Parameters
    ----------
    workspace_id : str
        Fabric workspace ID (GUID).
    lakehouse_id : str
        Fabric Lakehouse item ID (GUID).
    table_name : str
        Name of the Delta table under /Tables/.
    schema_name : str or None
        Schema name for schema-enabled Lakehouses (e.g. "dbo").
        None for flat (non-schema) Lakehouses.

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

    path = _onelake_table_path(workspace_id, lakehouse_id, table_name, schema_name)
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
    schema_name: str | None = None,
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
    schema_name : str or None
        Schema name for schema-enabled Lakehouses (e.g. "dbo").
        None for flat (non-schema) Lakehouses.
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

    path = _onelake_table_path(workspace_id, lakehouse_id, table_name, schema_name)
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
# Profiling
# ---------------------------------------------------------------------------

def _normalize_type(dtype: Any) -> str:
    """Reduce a deltalake DataType to a clean type label.

    Primitives lose the ``PrimitiveType("...")`` wrapper (-> ``"string"``);
    complex types collapse to a simplified label (``array<...>``, ``map<...>``,
    ``struct``) instead of the raw repr.
    """
    try:
        cls = type(dtype).__name__
        if cls == "PrimitiveType":
            return str(getattr(dtype, "type"))
        if cls == "ArrayType":
            return f"array<{_normalize_type(getattr(dtype, 'element_type'))}>"
        if cls == "MapType":
            key = _normalize_type(getattr(dtype, "key_type"))
            val = _normalize_type(getattr(dtype, "value_type"))
            return f"map<{key},{val}>"
        if cls == "StructType":
            return "struct"
    except Exception:
        pass

    # Fallback: parse the repr string.
    s = str(dtype)
    m = re.match(r'PrimitiveType\("(.+?)"\)', s)
    if m:
        return m.group(1)
    low = s.lower()
    if low.startswith("array"):
        return "array"
    if low.startswith("map"):
        return "map"
    if low.startswith("struct"):
        return "struct"
    return s


def profile_table(
    workspace_id: str,
    lakehouse_id: str,
    schema_name: str | None,
    table_name: str,
) -> dict[str, Any]:
    """Profile a single Delta table: schema, row count, and sampled null percentages.

    Row count is derived from Delta log add-action statistics (no data scan).
    Falls back to ``count_rows()`` on the pyarrow dataset (reads parquet footers
    only) when those stats are absent.

    Null percentages are computed on a 5 000-row pyarrow head sample — not a
    full table scan — so large tables are safe to profile.

    Parameters
    ----------
    workspace_id : str
    lakehouse_id : str
    schema_name : str or None
    table_name : str

    Returns
    -------
    dict with keys:
        table_name   str
        schema_name  str | None
        row_count    int | None   (None when the count cannot be determined)
        column_count int
        columns      list[dict]   each entry has name / type / nullable / null_pct
        error        str | None
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    from deltalake import DeltaTable

    path = _onelake_table_path(workspace_id, lakehouse_id, table_name, schema_name)
    token = get_onelake_token()
    opts = _storage_options(token)

    result: dict[str, Any] = {
        "table_name": table_name,
        "schema_name": schema_name,
        "row_count": None,
        "column_count": 0,
        "columns": [],
        "error": None,
    }

    try:
        dt = DeltaTable(path, storage_options=opts)

        # ── Columns from Delta schema (authoritative, no data scan) ──────
        delta_schema = dt.schema()
        columns: list[dict[str, Any]] = [
            {
                "name": f.name,
                "type": _normalize_type(f.type),
                "nullable": f.nullable,
                "null_pct": None,
            }
            for f in delta_schema.fields
        ]
        result["column_count"] = len(columns)

        # ── Row count: sum num_records from Delta add-action stats ────────
        # This reads only the Delta log JSON files, not any parquet data.
        try:
            add_actions = dt.get_add_actions(flatten=True)
            nr_col = add_actions.column("num_records")
            if nr_col.null_count < len(nr_col):  # at least some files have stats
                total = pc.sum(nr_col).as_py()
                result["row_count"] = int(total) if total is not None else None
        except Exception:
            pass

        # Fallback: count_rows() reads parquet file footers, not row data
        if result["row_count"] is None:
            try:
                result["row_count"] = dt.to_pyarrow_dataset().count_rows()
            except Exception:
                pass

        # ── Null pct: head(5000) via pyarrow dataset (no full scan) ──────
        try:
            sample: pa.Table = dt.to_pyarrow_dataset().head(5_000)
            n_rows = sample.num_rows
            if n_rows > 0:
                for col_dict in columns:
                    arr = sample.column(col_dict["name"])
                    col_dict["null_pct"] = round(arr.null_count / n_rows * 100, 2)
        except Exception:
            pass  # null_pct stays None — non-fatal

        result["columns"] = columns

    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"

    return result


def list_all_tables_with_preview(
    workspace_id: str,
    lakehouse_id: str,
) -> list[dict[str, Any]]:
    """Profile every table in a Lakehouse and return a UI-ready list.

    Calls ``list_schemas_and_tables()`` then ``profile_table()`` for each
    entry.  Each item in the returned list has the same dict shape as
    ``profile_table()`` so callers can render it directly.

    Kept independent of ``get_table_schema()`` — that function is the fast
    single-table path used by the validator and should not be merged here.
    """
    tables = list_schemas_and_tables(workspace_id, lakehouse_id)
    return [
        profile_table(workspace_id, lakehouse_id, t["schema_name"], t["table_name"])
        for t in tables
    ]


# ---------------------------------------------------------------------------
# CLI / __main__
# ---------------------------------------------------------------------------
def _do_profile_all(workspace_id: str, lakehouse_id: str) -> None:
    """Profile all tables and print a summary table, then exit."""
    print(f"Profiling all tables in lakehouse {lakehouse_id} ...")
    print()
    profiles = list_all_tables_with_preview(workspace_id, lakehouse_id)

    if not profiles:
        print("No tables found.")
        return

    # Header
    col_w = max(len(p["table_name"]) for p in profiles)
    col_w = max(col_w, len("Table"))
    print(f"  {'Table':<{col_w}}  {'Rows':>10}  {'Cols':>5}  Columns with nulls")
    print(f"  {'-'*col_w}  {'-'*10}  {'-'*5}  {'-------------------'}")

    for p in profiles:
        schema_prefix = f"{p['schema_name']}." if p["schema_name"] else ""
        display_name = f"{schema_prefix}{p['table_name']}"
        row_count_str = str(p["row_count"]) if p["row_count"] is not None else "?"
        col_count = p["column_count"]

        if p["error"]:
            null_cols_str = f"ERROR: {p['error']}"
        else:
            # Columns where null_pct is known and > 0
            null_cols = [
                f"{c['name']}({c['null_pct']:.1f}%)"
                for c in p["columns"]
                if c["null_pct"] is not None and c["null_pct"] > 0
            ]
            null_cols_str = ", ".join(null_cols) if null_cols else "none"

        print(f"  {display_name:<{col_w}}  {row_count_str:>10}  {col_count:>5}  {null_cols_str}")

    print()


def _do_list() -> None:
    """List all schemas and tables in the Lakehouse, then exit."""
    print(f"Workspace: {WORKSPACE_ID}")
    print(f"Lakehouse: {LAKEHOUSE_ID}")

    # Fetch Lakehouse metadata for display
    try:
        meta_token = get_fabric_token()
        meta_url = (
            f"https://api.fabric.microsoft.com/v1"
            f"/workspaces/{WORKSPACE_ID}/lakehouses/{LAKEHOUSE_ID}"
        )
        meta_resp = requests.get(
            meta_url,
            headers={"Authorization": f"Bearer {meta_token}"},
            timeout=30,
        )
        if meta_resp.status_code == 200:
            meta = meta_resp.json()
            props = meta.get("properties", {})
            print(f"Name:      {meta.get('displayName', '?')}")
            default_schema = props.get("defaultSchema")
            if default_schema:
                print(f"Type:      Schema-enabled (default schema: {default_schema})")
            else:
                print(f"Type:      Flat (non-schema)")
    except Exception:
        pass  # metadata is nice-to-have, don't fail

    print()
    print("Querying for tables...")
    print()

    try:
        tables = list_schemas_and_tables(WORKSPACE_ID, LAKEHOUSE_ID)
    except RuntimeError as exc:
        print(f"Failed to list tables:\n  {exc}")
        sys.exit(1)

    if not tables:
        print("=" * 60)
        print("  No tables found in this Lakehouse.")
        print()
        print("  To create one:")
        print("    1. Go to https://app.fabric.microsoft.com")
        print("    2. Open your Lakehouse")
        print("    3. Upload a CSV to Files/, then right-click -> Load to Tables")
        print("    4. Or run a Spark notebook with df.write.saveAsTable(...)")
        print("=" * 60)
        return

    # Check if any table has a schema name
    has_schemas = any(t["schema_name"] for t in tables)

    print("=" * 60)
    if has_schemas:
        print("  Schema-enabled Lakehouse detected")
        print(f"  Tables found: {len(tables)}")
        print("=" * 60)
        print(f"  {'Schema':<20}  {'Table':<30}")
        print(f"  {'-'*20}  {'-'*30}")
        for t in tables:
            schema = t["schema_name"] or "(none)"
            print(f"  {schema:<20}  {t['table_name']:<30}")
    else:
        print("  Flat (non-schema) Lakehouse")
        print(f"  Tables found: {len(tables)}")
        print("=" * 60)
        for t in tables:
            print(f"  - {t['table_name']}")

    print("=" * 60)
    print()
    print("To read a table:")
    if has_schemas:
        first = tables[0]
        print(f"  python discovery/onelake_reader.py --schema {first['schema_name']} --table {first['table_name']}")
    else:
        print(f"  python discovery/onelake_reader.py --table {tables[0]['table_name']}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Read Delta tables from OneLake — supports schema-enabled Lakehouses.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python discovery/onelake_reader.py --list
  python discovery/onelake_reader.py --table customers
  python discovery/onelake_reader.py --schema dbo --table customers --rows 5
  python discovery/onelake_reader.py --profile-all
  python discovery/onelake_reader.py --profile-all --lakehouse-id <id>
        """,
    )
    parser.add_argument(
        "--list",
        action="store_true",
        dest="list_tables",
        help="List all schemas and tables in the Lakehouse (no read)",
    )
    parser.add_argument(
        "--profile-all",
        action="store_true",
        dest="profile_all",
        help="Profile every table: row count, column count, columns with nulls",
    )
    parser.add_argument(
        "--lakehouse-id",
        default=None,
        dest="lakehouse_id",
        help="Override FABRIC_LAKEHOUSE_ID env var for this run",
    )
    parser.add_argument(
        "--table",
        default=None,
        help="Table name to read",
    )
    parser.add_argument(
        "--schema",
        default=None,
        help="Schema name for schema-enabled Lakehouses (e.g. dbo)",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=10,
        help="Number of preview rows to display (default: 10)",
    )
    args = parser.parse_args()

    # Resolve lakehouse ID: CLI flag overrides env var
    effective_lakehouse_id = args.lakehouse_id or LAKEHOUSE_ID

    # ── --profile-all mode ───────────────────────────────────────────────
    if args.profile_all:
        _do_profile_all(WORKSPACE_ID, effective_lakehouse_id)
        return

    # ── --list mode ─────────────────────────────────────────────────────
    if args.list_tables:
        _do_list()
        return

    # ── Auto-discover if no table specified ─────────────────────────────
    table_name = args.table
    schema_name = args.schema

    if not table_name:
        print("No --table specified. Discovering tables via Fabric REST API...\n")
        try:
            tables = list_schemas_and_tables(WORKSPACE_ID, effective_lakehouse_id)
        except RuntimeError as exc:
            print(f"Auto-discovery failed: {exc}")
            print("Use --list to see details, or specify --table explicitly.")
            sys.exit(1)

        if not tables:
            print("No tables found in this Lakehouse.")
            print("Upload a CSV or create a table first, then retry.")
            print("Run with --list for more details.")
            sys.exit(1)

        first = tables[0]
        table_name = first["table_name"]
        schema_name = first["schema_name"]
        schema_label = f"{schema_name}." if schema_name else ""
        print(f"Auto-selected: {schema_label}{table_name}")

    # ── Schema ──────────────────────────────────────────────────────────
    schema_label = f"{schema_name}." if schema_name else ""
    path_display = _onelake_table_path(WORKSPACE_ID, effective_lakehouse_id, table_name, schema_name)

    print(f"\n{'='*60}")
    print(f"  Table:     {schema_label}{table_name}")
    print(f"  Path:      {path_display}")
    print(f"  Workspace: {WORKSPACE_ID}")
    print(f"  Lakehouse: {effective_lakehouse_id}")
    print(f"{'='*60}")

    print("\n--- Schema ---")
    try:
        schema = get_table_schema(WORKSPACE_ID, effective_lakehouse_id, table_name, schema_name)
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
        df = get_table_preview(WORKSPACE_ID, effective_lakehouse_id, table_name, schema_name, n=args.rows)
        print(df.to_string(index=False))
        print(f"\nRows shown: {len(df)}")
    except RuntimeError as exc:
        print(f"Preview read failed:\n  {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
