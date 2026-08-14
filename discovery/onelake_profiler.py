"""
onelake_profiler.py
-------------------
Scans Delta tables in OneLake, extracting schemas and data samples.
Replaces the old ODBC-based schema_scanner.py by reading Delta logs directly.

Usage:
    python discovery/onelake_profiler.py

Outputs:
    output/schema.json
    output/source-profile.md
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
from dataclasses import dataclass, asdict
from datetime import datetime
from typing import Any

import pandas as pd
from deltalake import DeltaTable
import pyarrow.dataset as ds

sys.path.insert(0, os.path.dirname(__file__))

from dotenv import load_dotenv

from onelake_reader import (
    list_schemas_and_tables,
    get_table_schema,
    get_table_preview,
    _onelake_table_path,
    _storage_options,
    WORKSPACE_ID,
    LAKEHOUSE_ID,
)
from fabric_auth import get_onelake_token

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
# PII redaction
# ---------------------------------------------------------------------------
_PII_PATTERNS: list[tuple[str, re.Pattern]] = [
    ("email",   re.compile(r"[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+", re.IGNORECASE)),
    ("phone",   re.compile(r"(\+?1[-.\s]?)?(\(?\d{3}\)?[-.\s]?)?\d{3}[-.\s]?\d{4}", re.IGNORECASE)),
    ("ssn",     re.compile(r"\b\d{3}[-\s]?\d{2}[-\s]?\d{4}\b")),
    ("creditcard", re.compile(r"\b(?:\d{4}[-\s]?){3}\d{4}\b")),
]


def redact_pii(value: Any) -> Any:
    """Replace PII patterns in string values with '[REDACTED]'."""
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
    is_nullable: bool = True
    null_pct: float | None = None


@dataclass
class TableProfile:
    name: str
    schema_name: str | None
    row_count: int | None
    columns: list[ColumnProfile]
    sample_rows: list[dict[str, Any]]
    error: str | None = None


# ---------------------------------------------------------------------------
# Profiling logic
# ---------------------------------------------------------------------------
def _get_row_count(
    workspace_id: str,
    lakehouse_id: str,
    table_name: str,
    schema_name: str | None,
    token: str
) -> int:
    """Fast row count using pyarrow dataset count_rows()."""
    path = _onelake_table_path(workspace_id, lakehouse_id, table_name, schema_name)
    dt = DeltaTable(path, storage_options=_storage_options(token))
    dataset = dt.to_pyarrow_dataset()
    return dataset.count_rows()


def profile_table(
    table_name: str,
    schema_name: str | None,
    token: str,
) -> TableProfile:
    log.info("Profiling table: %s%s", f"{schema_name}." if schema_name else "", table_name)
    
    try:
        # 1. Schema
        schema_info = get_table_schema(WORKSPACE_ID, LAKEHOUSE_ID, table_name, schema_name)
        
        # 2. Row count
        try:
            row_count = _get_row_count(WORKSPACE_ID, LAKEHOUSE_ID, table_name, schema_name, token)
        except Exception:
            row_count = None

        # 3. Preview & stats (up to 2000 rows)
        df = get_table_preview(WORKSPACE_ID, LAKEHOUSE_ID, table_name, schema_name, n=2000)
        
        if row_count is None:
            row_count = len(df)
            
        columns = []
        for col_dict in schema_info:
            c_name = col_dict["name"]
            
            null_pct = None
            if c_name in df.columns and len(df) > 0:
                null_pct = float(df[c_name].isna().mean() * 100)
                
            columns.append(ColumnProfile(
                name=c_name,
                data_type=col_dict["type"],
                is_nullable=True, # Delta doesn't easily expose strict NOT NULL constraint unless checked deeply
                null_pct=null_pct,
            ))
            
        # 4. Sample rows (up to 5) with redaction
        sample_df = df.head(5)
        # Convert datetime to string to be JSON serializable
        for col in sample_df.select_dtypes(include=['datetime64', 'datetimetz']).columns:
            sample_df[col] = sample_df[col].astype(str)
            
        raw_rows = sample_df.to_dict(orient="records")
        redacted_rows = [redact_row(r) for r in raw_rows]
        
        return TableProfile(
            name=table_name,
            schema_name=schema_name,
            row_count=row_count,
            columns=columns,
            sample_rows=redacted_rows,
        )

    except Exception as exc:
        log.error("Failed to profile %s: %s", table_name, exc)
        return TableProfile(
            name=table_name,
            schema_name=schema_name,
            row_count=None,
            columns=[],
            sample_rows=[],
            error=str(exc)
        )


# ---------------------------------------------------------------------------
# Summary / Markdown
# ---------------------------------------------------------------------------
def profile_to_dict(tp: TableProfile) -> dict:
    return {
        "name": tp.name,
        "schema_name": tp.schema_name,
        "row_count": tp.row_count,
        "error": tp.error,
        "columns": [
            {
                "name": c.name,
                "data_type": c.data_type,
                "null_pct": c.null_pct,
            }
            for c in tp.columns
        ],
        "sample_rows": tp.sample_rows,
    }


def _infer_summary(tp: TableProfile) -> str:
    """Generate a one-paragraph plain-English description of the table."""
    col_names_lower = [c.name.lower() for c in tp.columns]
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
        col_list += f" ... and {len(tp.columns) - 8} more"

    row_desc = f"{tp.row_count:,} rows" if tp.row_count is not None else "an unknown number of rows"
    full_name = f"{tp.schema_name}.{tp.name}" if tp.schema_name else tp.name
    
    base = (
        f"**{full_name}** contains {row_desc} across {len(tp.columns)} column(s): {col_list}. "
    )
    if hints:
        base += "Based on column naming, this table " + "; it ".join(hints) + ". "
    else:
        base += "No strong domain signals were detected from column names alone. "

    high_null = [c for c in tp.columns if c.null_pct is not None and c.null_pct > 50]
    if high_null:
        names = ", ".join(f"`{c.name}`" for c in high_null)
        base += f"Column(s) {names} have more than 50% null values and may be sparsely populated optional fields. "

    if tp.error:
        base += f"⚠️ Partial profiling error: {tp.error}"

    return base.strip()


def build_markdown(profiles: list[TableProfile]) -> str:
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    lines: list[str] = [
        f"# Source Profile",
        f"",
        f"> Generated on {now} by `onelake_profiler.py`  ",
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
        full_name = f"{tp.schema_name}.{tp.name}" if tp.schema_name else tp.name
        lines.append(f"## {full_name}")
        lines.append("")

        if tp.error and not tp.columns:
            lines.append(f"> ⚠️ **Error profiling this table:** {tp.error}")
            lines.append("")
            continue

        row_str = f"{tp.row_count:,}" if tp.row_count is not None else "_unknown_"
        lines.append(f"**Row count:** {row_str}")
        lines.append("")

        lines.append("### Columns")
        lines.append("")
        lines.append("| Column | Type | Null % |")
        lines.append("|--------|------|--------|")
        for c in tp.columns:
            null_pct = f"{c.null_pct:.1f}%" if c.null_pct is not None else "—"
            lines.append(f"| `{c.name}` | `{c.data_type}` | {null_pct} |")
        lines.append("")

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
def main() -> None:
    log.info("=== OneLake Profiler ===")
    
    # ── Auth ────────────────────────────────────────────────────────────────
    log.info("Acquiring OneLake token ...")
    storage_token = get_onelake_token()
    
    # ── List tables ─────────────────────────────────────────────────────────
    log.info("Listing schemas and tables ...")
    try:
        tables = list_schemas_and_tables(WORKSPACE_ID, LAKEHOUSE_ID)
    except Exception as exc:
        log.error("Failed to list tables: %s", exc)
        sys.exit(1)
        
    log.info("Found %d table(s) to profile.", len(tables))
    
    # ── Profile each ────────────────────────────────────────────────────────
    profiles: list[TableProfile] = []
    for tbl in tables:
        tp = profile_table(tbl["table_name"], tbl["schema_name"], storage_token)
        profiles.append(tp)
        
    # ── Outputs ─────────────────────────────────────────────────────────────
    out_dir = os.path.join(os.path.dirname(__file__), "..", "output")
    os.makedirs(out_dir, exist_ok=True)
    
    json_path = os.path.join(out_dir, "schema.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump([profile_to_dict(p) for p in profiles], f, indent=2)
    log.info("Wrote JSON schema to %s", json_path)
    
    md_path = os.path.join(out_dir, "source-profile.md")
    md_content = build_markdown(profiles)
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(md_content)
    log.info("Wrote Markdown profile to %s", md_path)
    
    log.info("Profiling complete!")


if __name__ == "__main__":
    main()
