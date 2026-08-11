"""
schema_scanner.py
-----------------
Profiles all tables in a Microsoft Fabric Lakehouse and writes a human-readable
source-profile.md report to /output/source-profile.md.

Usage:
    python discovery/schema_scanner.py

Environment variables required (loaded from .env via python-dotenv):
    FABRIC_TENANT_ID        – Azure AD tenant ID
    FABRIC_CLIENT_ID        – Service principal (app) client ID
    FABRIC_CLIENT_SECRET    – Service principal client secret
    FABRIC_WORKSPACE_ID     – Target Fabric workspace ID
    FABRIC_LAKEHOUSE_ID     – Target Fabric Lakehouse item ID

What it does:
    1. Acquires an OAuth2 token via fabric_auth.get_fabric_token().
    2. Fetches the Lakehouse details to obtain the SQL analytics endpoint host.
    3. Lists all Delta tables via GET /v1/workspaces/{wid}/lakehouses/{lid}/tables.
    4. For each table, opens a pyodbc connection to the SQL analytics endpoint and:
        a. Queries INFORMATION_SCHEMA.COLUMNS for column names, types, nullability.
        b. Counts rows (COUNT(*)).
        c. Samples up to 10,000 rows and computes null % per column.
        d. Fetches TOP 5 rows as representative sample values.
        e. Redacts PII (emails, phone numbers, SSN-like patterns) from all sample values.
    5. Assembles a JSON schema dict for each table.
    6. Generates a Markdown report (source-profile.md) with one section per table:
        - Row count + column table (name / type / nullable / null %)
        - Redacted sample rows
        - One-paragraph plain-English summary inferred from column names & samples
    7. Any table that raises an exception is logged and skipped; the scan continues.
"""

from __future__ import annotations

import json
import logging
import os
import re
import struct
import sys
import textwrap
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Allow running as `python discovery/schema_scanner.py` from the project root.
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.dirname(__file__))

import msal
import pyodbc
import requests
from dotenv import load_dotenv

from fabric_auth import get_fabric_token

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Load environment
# ---------------------------------------------------------------------------
_env_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_env_path)

_REQUIRED_ENV = (
    "FABRIC_TENANT_ID",
    "FABRIC_CLIENT_ID",
    "FABRIC_CLIENT_SECRET",
    "FABRIC_WORKSPACE_ID",
    "FABRIC_LAKEHOUSE_ID",
)
_missing_env = [v for v in _REQUIRED_ENV if not os.getenv(v)]
if _missing_env:
    raise EnvironmentError(
        f"Missing required environment variable(s): {', '.join(_missing_env)}. "
        "Add them to your .env file."
    )

WORKSPACE_ID: str = os.environ["FABRIC_WORKSPACE_ID"]
LAKEHOUSE_ID: str = os.environ["FABRIC_LAKEHOUSE_ID"]
TENANT_ID: str = os.environ["FABRIC_TENANT_ID"]
CLIENT_ID: str = os.environ["FABRIC_CLIENT_ID"]
CLIENT_SECRET: str = os.environ["FABRIC_CLIENT_SECRET"]

_FABRIC_API = "https://api.fabric.microsoft.com/v1"
_SAMPLE_CAP = 10_000      # max rows sampled for null-% calculation
_TOP_N = 5                # rows shown as sample in the report
_ODBC_TIMEOUT = 60        # seconds

# ---------------------------------------------------------------------------
# PII redaction
# ---------------------------------------------------------------------------
_PII_PATTERNS: list[tuple[str, re.Pattern]] = [
    ("email",   re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+", re.IGNORECASE)),
    ("phone",   re.compile(r"(\+?1[-.\s]?)?(\(?\d{3}\)?[-.\s]?)?\d{3}[-.\s]?\d{4}", re.IGNORECASE)),
    ("ssn",     re.compile(r"\b\d{3}[-\s]?\d{2}[-\s]?\d{4}\b")),
    ("creditcard", re.compile(r"\b(?:\d{4}[-\s]?){3}\d{4}\b")),
]


def redact_pii(value: Any) -> Any:
    """Replace PII patterns in string values with '[REDACTED]'.
    Non-string values are returned unchanged."""
    if not isinstance(value, str):
        return value
    for _name, pattern in _PII_PATTERNS:
        value = pattern.sub("[REDACTED]", value)
    return value


def redact_row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: redact_pii(v) for k, v in row.items()}


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------
@dataclass
class ColumnProfile:
    name: str
    data_type: str
    is_nullable: bool
    null_pct: float | None = None   # None means could not be computed


@dataclass
class TableProfile:
    name: str
    row_count: int | None
    columns: list[ColumnProfile]
    sample_rows: list[dict[str, Any]]  # already PII-redacted
    error: str | None = None          # set if profiling partially failed


# ---------------------------------------------------------------------------
# Token helpers
# ---------------------------------------------------------------------------
def _get_sql_token() -> str:
    """Acquire an access token scoped for Azure SQL / Fabric SQL endpoint."""
    authority = f"https://login.microsoftonline.com/{TENANT_ID}"
    app = msal.ConfidentialClientApplication(
        client_id=CLIENT_ID,
        client_credential=CLIENT_SECRET,
        authority=authority,
    )
    result = app.acquire_token_for_client(
        scopes=["https://database.windows.net/.default"]
    )
    if "access_token" in result:
        return result["access_token"]
    raise RuntimeError(
        f"Failed to acquire SQL token: {result.get('error')} – "
        f"{result.get('error_description')}"
    )


def _token_to_odbc_bytes(token: str) -> bytes:
    """Pack an access token string into the binary struct expected by pyodbc."""
    encoded = token.encode("UTF-16-LE")
    return struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)


# ---------------------------------------------------------------------------
# REST API helpers
# ---------------------------------------------------------------------------
def _fabric_get(path: str, token: str) -> dict:
    url = f"{_FABRIC_API}{path}"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    resp = requests.get(url, headers=headers, timeout=30)
    resp.raise_for_status()
    return resp.json()


def get_sql_endpoint(fabric_token: str) -> str:
    """Return the SQL analytics endpoint hostname for the configured Lakehouse."""
    data = _fabric_get(
        f"/workspaces/{WORKSPACE_ID}/lakehouses/{LAKEHOUSE_ID}", fabric_token
    )
    try:
        host = data["properties"]["sqlEndpointProperties"]["connectionString"]
        return host
    except KeyError:
        raise RuntimeError(
            "Could not find sqlEndpointProperties.connectionString in Lakehouse response. "
            f"Full response: {json.dumps(data, indent=2)}"
        )


def list_tables_via_rest(fabric_token: str) -> list[dict] | None:
    """Return list of table objects from the Fabric tables REST API.

    Returns None if the API is unsupported (e.g. schema-enabled Lakehouse),
    in which case the caller should fall back to SQL-based discovery.
    """
    url = f"{_FABRIC_API}/workspaces/{WORKSPACE_ID}/lakehouses/{LAKEHOUSE_ID}/tables"
    headers = {"Authorization": f"Bearer {fabric_token}", "Content-Type": "application/json"}
    resp = requests.get(url, headers=headers, timeout=30)
    if resp.status_code == 400:
        body = resp.json()
        if body.get("errorCode") == "UnsupportedOperationForSchemasEnabledLakehouse":
            log.warning(
                "Lakehouse has schemas enabled — REST /tables API is unsupported. "
                "Falling back to INFORMATION_SCHEMA discovery via SQL endpoint."
            )
            return None
    resp.raise_for_status()
    return resp.json().get("data", [])


def list_tables_via_sql(cursor: pyodbc.Cursor) -> list[dict]:
    """Discover tables via INFORMATION_SCHEMA.TABLES on the SQL analytics endpoint.

    Returns dicts with keys ``name`` and ``schema`` consistent with the REST API shape.
    """
    cursor.execute(
        """
        SELECT TABLE_SCHEMA, TABLE_NAME
        FROM   INFORMATION_SCHEMA.TABLES
        WHERE  TABLE_TYPE = 'BASE TABLE'
        ORDER  BY TABLE_SCHEMA, TABLE_NAME
        """
    )
    return [
        {"schema": row[0], "name": row[1]}
        for row in cursor.fetchall()
    ]


# ---------------------------------------------------------------------------
# ODBC connection
# ---------------------------------------------------------------------------
_MODERN_DRIVERS = (
    "ODBC Driver 18 for SQL Server",
    "ODBC Driver 17 for SQL Server",
)

_INSTALL_INSTRUCTIONS = """
╔══════════════════════════════════════════════════════════════════════════╗
║  ACTION REQUIRED: Install ODBC Driver 17 or 18 for SQL Server           ║
╚══════════════════════════════════════════════════════════════════════════╝

Microsoft Fabric's SQL analytics endpoint requires a modern ODBC driver.
Only the legacy "SQL Server" driver was found on this machine, which does
NOT support the Entra ID authentication mode used by Fabric.

Install steps (run as Administrator):
  1. Download: https://aka.ms/downloadmsodbcsql
     (or winget install --id Microsoft.msodbcsql.18)
  2. Run the installer and accept the licence.
  3. Re-run this script.

After installation, `pyodbc.drivers()` should include
"ODBC Driver 18 for SQL Server".
""".strip()


def _best_driver() -> str:
    """Pick the most capable SQL Server ODBC driver available."""
    available = pyodbc.drivers()

    # Prefer modern drivers that support Entra ID authentication
    for preferred in _MODERN_DRIVERS:
        if preferred in available:
            return preferred

    # Legacy driver found — raise early with actionable guidance
    if "SQL Server" in available:
        raise RuntimeError(
            f"Legacy 'SQL Server' ODBC driver found but it does not support "
            f"Entra ID / access-token authentication required by Fabric.\n\n"
            f"{_INSTALL_INSTRUCTIONS}"
        )

    raise RuntimeError(
        f"No suitable SQL Server ODBC driver found. Installed: {available}\n\n"
        f"{_INSTALL_INSTRUCTIONS}"
    )


def _open_connection(server: str, database: str, sql_token: str) -> pyodbc.Connection:
    driver = _best_driver()
    log.info("Using ODBC driver: %s", driver)

    # Modern drivers support ActiveDirectoryServicePrincipal directly.
    if driver in ("ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server"):
        conn_str = (
            f"Driver={{{driver}}};"
            f"Server={server},1433;"
            f"Database={database};"
            f"UID={CLIENT_ID}@{TENANT_ID};"
            f"PWD={CLIENT_SECRET};"
            "Authentication=ActiveDirectoryServicePrincipal;"
            "Encrypt=yes;"
            "TrustServerCertificate=no;"
        )
        return pyodbc.connect(conn_str, timeout=_ODBC_TIMEOUT)

    # Fallback: token-based auth via attrs_before (works with older drivers too).
    conn_str = (
        f"Driver={{{driver}}};"
        f"Server={server},1433;"
        f"Database={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
    )
    token_bytes = _token_to_odbc_bytes(sql_token)
    # SQL_COPT_SS_ACCESS_TOKEN = 1256
    return pyodbc.connect(conn_str, attrs_before={1256: token_bytes}, timeout=_ODBC_TIMEOUT)


# ---------------------------------------------------------------------------
# Table profiling
# ---------------------------------------------------------------------------
def _safe_str(v: Any) -> Any:
    """Convert bytes/bytearray to str; leave everything else alone."""
    if isinstance(v, (bytes, bytearray)):
        try:
            return v.decode("utf-8", errors="replace")
        except Exception:
            return repr(v)
    return v


def profile_table(
    cursor: pyodbc.Cursor,
    table_name: str,
    schema_name: str = "dbo",
) -> TableProfile:
    """Profile a single table and return a TableProfile."""
    log.info("  Profiling table: %s.%s", schema_name, table_name)
    qualified = f"[{schema_name}].[{table_name}]"

    # ── Column metadata ─────────────────────────────────────────────────────
    cursor.execute(
        """
        SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE
        FROM   INFORMATION_SCHEMA.COLUMNS
        WHERE  TABLE_SCHEMA = ?
          AND  TABLE_NAME   = ?
        ORDER  BY ORDINAL_POSITION
        """,
        schema_name,
        table_name,
    )
    col_meta = cursor.fetchall()
    columns: list[ColumnProfile] = [
        ColumnProfile(
            name=row[0],
            data_type=row[1],
            is_nullable=(str(row[2]).upper() == "YES"),
        )
        for row in col_meta
    ]

    if not columns:
        return TableProfile(
            name=table_name,
            row_count=0,
            columns=[],
            sample_rows=[],
            error="No columns found in INFORMATION_SCHEMA (table may be empty or inaccessible).",
        )

    col_names = [c.name for c in columns]

    # ── Row count ───────────────────────────────────────────────────────────
    cursor.execute(f"SELECT COUNT(*) FROM {qualified}")
    row_count: int = cursor.fetchone()[0]

    # ── Sample for null % (capped at _SAMPLE_CAP) ──────────────────────────
    sample_limit = min(row_count, _SAMPLE_CAP)
    if sample_limit > 0:
        cursor.execute(f"SELECT TOP {sample_limit} * FROM {qualified}")
        sample_data = cursor.fetchall()
        null_counts = {name: 0 for name in col_names}
        for row in sample_data:
            for i, val in enumerate(row):
                if val is None:
                    null_counts[col_names[i]] += 1
        for col in columns:
            col.null_pct = round(
                (null_counts[col.name] / sample_limit) * 100, 1
            )

    # ── TOP 5 sample rows (with PII redaction) ──────────────────────────────
    cursor.execute(f"SELECT TOP {_TOP_N} * FROM {qualified}")
    raw_rows = cursor.fetchall()
    sample_rows: list[dict[str, Any]] = []
    for row in raw_rows:
        row_dict = {
            col_names[i]: redact_pii(_safe_str(v)) for i, v in enumerate(row)
        }
        sample_rows.append(row_dict)

    return TableProfile(
        name=table_name,
        row_count=row_count,
        columns=columns,
        sample_rows=sample_rows,
    )


# ---------------------------------------------------------------------------
# JSON schema builder
# ---------------------------------------------------------------------------
def profile_to_dict(tp: TableProfile) -> dict:
    return {
        "table": tp.name,
        "row_count": tp.row_count,
        "error": tp.error,
        "columns": [
            {
                "name": c.name,
                "data_type": c.data_type,
                "is_nullable": c.is_nullable,
                "null_pct": c.null_pct,
            }
            for c in tp.columns
        ],
        "sample_rows": tp.sample_rows,
    }


# ---------------------------------------------------------------------------
# Plain-English table summary (heuristic, no LLM required)
# ---------------------------------------------------------------------------
def _infer_summary(tp: TableProfile) -> str:
    """Generate a one-paragraph plain-English description of the table."""
    col_names_lower = [c.name.lower() for c in tp.columns]

    # Heuristic signals
    hints: list[str] = []

    if any(k in " ".join(col_names_lower) for k in ["customer", "user", "client", "person", "member"]):
        hints.append("appears to contain person or customer-level records")
    if any(k in " ".join(col_names_lower) for k in ["order", "invoice", "transaction", "purchase"]):
        hints.append("likely stores transactional or order data")
    if any(k in " ".join(col_names_lower) for k in ["product", "item", "sku", "catalog"]):
        hints.append("seems to describe product or catalog entities")
    if any(k in " ".join(col_names_lower) for k in ["date", "time", "timestamp", "created", "updated"]):
        hints.append("includes temporal fields suggesting event or audit tracking")
    if any(k in " ".join(col_names_lower) for k in ["amount", "price", "cost", "revenue", "total"]):
        hints.append("contains monetary or financial measures")
    if any(k in " ".join(col_names_lower) for k in ["status", "state", "flag", "type", "category"]):
        hints.append("uses categorical or status fields for classification")
    if any(k in " ".join(col_names_lower) for k in ["id", "key", "code", "ref"]):
        hints.append("has identifier or key columns suggesting it acts as a reference or dimension table")

    col_list = ", ".join(f"`{c.name}` ({c.data_type})" for c in tp.columns[:8])
    if len(tp.columns) > 8:
        col_list += f" … and {len(tp.columns) - 8} more"

    row_desc = f"{tp.row_count:,} rows" if tp.row_count is not None else "an unknown number of rows"

    base = (
        f"**{tp.name}** contains {row_desc} across {len(tp.columns)} column(s): {col_list}. "
    )
    if hints:
        base += "Based on column naming, this table " + "; it ".join(hints) + ". "
    else:
        base += "No strong domain signals were detected from column names alone. "

    # Mention high-nullability columns
    high_null = [c for c in tp.columns if c.null_pct is not None and c.null_pct > 50]
    if high_null:
        names = ", ".join(f"`{c.name}`" for c in high_null)
        base += f"Column(s) {names} have more than 50% null values and may be sparsely populated optional fields. "

    if tp.error:
        base += f"⚠️ Partial profiling error: {tp.error}"

    return base.strip()


# ---------------------------------------------------------------------------
# Markdown report generator
# ---------------------------------------------------------------------------
def build_markdown(profiles: list[TableProfile], lakehouse_name: str) -> str:
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    lines: list[str] = [
        f"# Source Profile — {lakehouse_name}",
        f"",
        f"> Generated on {now} by `schema_scanner.py`  ",
        f"> Workspace: `{WORKSPACE_ID}`  Lakehouse: `{LAKEHOUSE_ID}`",
        f"",
        f"---",
        f"",
    ]

    if not profiles:
        lines.append("_No tables were found in this Lakehouse._")
        return "\n".join(lines)

    lines.append(f"**Tables scanned:** {len(profiles)}")
    lines.append("")

    for tp in profiles:
        lines.append(f"## {tp.name}")
        lines.append("")

        if tp.error and not tp.columns:
            lines.append(f"> ⚠️ **Error profiling this table:** {tp.error}")
            lines.append("")
            continue

        # Row count
        row_str = f"{tp.row_count:,}" if tp.row_count is not None else "_unknown_"
        lines.append(f"**Row count:** {row_str}")
        lines.append("")

        # Column table
        lines.append("### Columns")
        lines.append("")
        lines.append("| Column | Type | Nullable | Null % |")
        lines.append("|--------|------|----------|--------|")
        for c in tp.columns:
            nullable = "Yes" if c.is_nullable else "No"
            null_pct = f"{c.null_pct:.1f}%" if c.null_pct is not None else "—"
            lines.append(f"| `{c.name}` | `{c.data_type}` | {nullable} | {null_pct} |")
        lines.append("")

        # Sample rows
        if tp.sample_rows:
            lines.append("### Sample Rows _(PII redacted)_")
            lines.append("")
            col_names = list(tp.sample_rows[0].keys())
            lines.append("| " + " | ".join(col_names) + " |")
            lines.append("| " + " | ".join(["---"] * len(col_names)) + " |")
            for row in tp.sample_rows:
                cells = [str(row.get(c, "")).replace("|", "\\|").replace("\n", " ") for c in col_names]
                lines.append("| " + " | ".join(cells) + " |")
            lines.append("")

        # Summary
        lines.append("### Summary")
        lines.append("")
        summary = _infer_summary(tp)
        lines.append(summary)
        lines.append("")

        if tp.error:
            lines.append(f"> ⚠️ **Partial profiling error:** {tp.error}")
            lines.append("")

        lines.append("---")
        lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------
def scan() -> None:
    """Top-level entry point: scan the Lakehouse and write source-profile.md."""
    log.info("=== Fabric Schema Scanner ===")

    # ── Auth ────────────────────────────────────────────────────────────────
    log.info("Acquiring Fabric API token …")
    fabric_token = get_fabric_token()
    log.info("Acquiring SQL analytics endpoint token …")
    sql_token = _get_sql_token()

    # ── SQL endpoint hostname ───────────────────────────────────────────────
    log.info("Fetching Lakehouse SQL analytics endpoint …")
    sql_server = get_sql_endpoint(fabric_token)
    log.info("SQL endpoint: %s", sql_server)

    # Fabric uses the Lakehouse name as the database name in the SQL endpoint.
    # We derive it from the Lakehouse metadata.
    lh_meta = _fabric_get(
        f"/workspaces/{WORKSPACE_ID}/lakehouses/{LAKEHOUSE_ID}", fabric_token
    )
    lakehouse_name: str = lh_meta.get("displayName", LAKEHOUSE_ID)
    log.info("Lakehouse name: %s", lakehouse_name)

    # ── Open ODBC connection first (needed for SQL fallback discovery) ────────
    log.info("Opening ODBC connection to %s / %s …", sql_server, lakehouse_name)
    try:
        conn = _open_connection(sql_server, lakehouse_name, sql_token)
        conn.autocommit = True
    except Exception as exc:
        log.error("Could not connect to SQL analytics endpoint: %s", exc)
        log.error(
            "Tip: Make sure ODBC Driver 17 or 18 for SQL Server is installed "
            "and that the service principal has Contributor access to the workspace."
        )
        raise

    cursor = conn.cursor()

    # ── List Delta tables ───────────────────────────────────────────────────
    log.info("Attempting to list tables via Fabric REST API …")
    raw_tables = list_tables_via_rest(fabric_token)

    if raw_tables is None:
        # Schema-enabled Lakehouse — discover tables from SQL endpoint instead
        log.info("Discovering tables via INFORMATION_SCHEMA …")
        raw_tables = list_tables_via_sql(cursor)

    if not raw_tables:
        log.warning("No tables found in Lakehouse '%s'. Exiting.", lakehouse_name)
        cursor.close()
        conn.close()
        _write_report([], lakehouse_name)
        return

    log.info("Found %d table(s): %s", len(raw_tables), [t.get("name") for t in raw_tables])

    # ── Profile each table ──────────────────────────────────────────────────
    profiles: list[TableProfile] = []
    for tbl in raw_tables:
        tbl_name: str = tbl.get("name", "")
        schema_name: str = tbl.get("schema", "dbo")
        if not tbl_name:
            continue
        try:
            tp = profile_table(cursor, tbl_name, schema_name)
            profiles.append(tp)
        except Exception as exc:
            log.error("  ✗ Failed to profile '%s': %s", tbl_name, exc)
            profiles.append(
                TableProfile(
                    name=tbl_name,
                    row_count=None,
                    columns=[],
                    sample_rows=[],
                    error=str(exc),
                )
            )

    cursor.close()
    conn.close()

    # ── Write outputs ───────────────────────────────────────────────────────
    _write_report(profiles, lakehouse_name)


def _write_report(profiles: list[TableProfile], lakehouse_name: str) -> None:
    """Write JSON schema + Markdown report to /output/."""
    output_dir = Path(__file__).parent.parent / "output"
    output_dir.mkdir(parents=True, exist_ok=True)

    # JSON
    schema_json = [profile_to_dict(p) for p in profiles]
    json_path = output_dir / "schema.json"
    json_path.write_text(json.dumps(schema_json, indent=2, default=str), encoding="utf-8")
    log.info("Wrote schema JSON → %s", json_path)

    # Markdown
    md = build_markdown(profiles, lakehouse_name)
    md_path = output_dir / "source-profile.md"
    md_path.write_text(md, encoding="utf-8")
    log.info("Wrote source profile → %s", md_path)

    print(f"\n✅ Done. Report written to: {md_path}")
    print(f"   JSON schema written to: {json_path}")
    print(f"   Tables profiled: {len(profiles)}")
    for p in profiles:
        status = "✓" if not p.error else "✗ (error)"
        row_str = f"{p.row_count:,}" if p.row_count is not None else "?"
        print(f"   {status}  {p.name}  ({row_str} rows, {len(p.columns)} cols)")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    scan()
