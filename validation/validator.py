"""
validator.py
------------
Validates an ETL plan JSON against the source profile and a set of safety /
correctness rules.

Usage:
    python validation/validator.py \
        --plan    output/etl_plan.json \
        --profile output/sample_source_profile.md

Checks performed:
    1. Source table exists in the source profile
    2. Every transformation type is in the allowed primitives list
    3. No transformation references a column absent from the source schema
    4. No secrets / connection strings / API keys leak into the JSON
    5. Schedule is a valid cron expression or an allowed keyword
    6. Deduplicate steps flagged for human review (non-blocking)

Exit code:
    0 = all checks passed
    1 = one or more checks failed
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
ALLOWED_TRANSFORMATIONS = frozenset(
    {
        "filter",
        "select_columns",
        "rename_column",
        "cast_type",
        "trim_whitespace",
        "join",
        "aggregate",
        "deduplicate",
    }
)

ALLOWED_SCHEDULE_KEYWORDS = frozenset({"one-time", "daily", "hourly"})

# Patterns for column references inside transformation params
_COLUMN_PARAM_KEYS = frozenset(
    {
        "column",
        "columns",
        "from",
        "to",
        "on",
        "group_by",
        "order_by",
    }
)

# ---------------------------------------------------------------------------
# Secret / credential detection patterns
# ---------------------------------------------------------------------------
_SECRET_PATTERNS: list[tuple[str, re.Pattern]] = [
    ("password=",        re.compile(r"password\s*=", re.IGNORECASE)),
    ("pwd=",             re.compile(r"\bpwd\s*=", re.IGNORECASE)),
    ("key=",             re.compile(r"\b(?:api[_-]?key|secret[_-]?key|access[_-]?key)\s*=", re.IGNORECASE)),
    ("connectionstring", re.compile(r"connection\s*string", re.IGNORECASE)),
    ("Bearer token",     re.compile(r"Bearer\s+[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE)),
    ("API key pattern",  re.compile(r"(?:sk-|AQ\.|AIza)[A-Za-z0-9\-._~+/]{20,}")),
    ("client_secret",    re.compile(r"client[_-]?secret\s*=", re.IGNORECASE)),
]


# ---------------------------------------------------------------------------
# Result model
# ---------------------------------------------------------------------------
@dataclass
class Issue:
    check: str
    field: str
    reason: str
    severity: str = "FAIL"  # "FAIL" or "WARN"


@dataclass
class ReviewItem:
    """A non-blocking item that requires explicit human sign-off."""
    check: str
    field: str
    detail: str


@dataclass
class ValidationReport:
    issues: list[Issue] = field(default_factory=list)
    review_items: list[ReviewItem] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not any(i.severity == "FAIL" for i in self.issues)


# ---------------------------------------------------------------------------
# Profile parser — extract table names and column names from Markdown
# ---------------------------------------------------------------------------
_TABLE_HEADING_RE = re.compile(r"^##\s+(\S+)\s*$")
_COLUMN_ROW_RE = re.compile(r"^\|\s*`([^`]+)`\s*\|")


def parse_profile(profile_text: str) -> dict[str, list[str]]:
    """Parse a source-profile.md and return {table_name: [column_names]}.

    Looks for ``## table_name`` headings followed by column tables whose
    first cell is a backtick-quoted column name.
    """
    tables: dict[str, list[str]] = {}
    current_table: str | None = None

    for line in profile_text.splitlines():
        heading_match = _TABLE_HEADING_RE.match(line)
        if heading_match:
            current_table = heading_match.group(1)
            tables[current_table] = []
            continue

        if current_table is not None:
            col_match = _COLUMN_ROW_RE.match(line)
            if col_match:
                col_name = col_match.group(1)
                # Skip the header row "Column" label
                if col_name.lower() != "column":
                    tables[current_table].append(col_name)

    return tables


# ---------------------------------------------------------------------------
# Cron validation (lightweight, no external dependency)
# ---------------------------------------------------------------------------
def _is_valid_cron(expr: str) -> bool:
    """Basic validation that a string looks like a 5-field cron expression."""
    parts = expr.strip().split()
    if len(parts) != 5:
        return False

    ranges = [
        (0, 59),   # minute
        (0, 23),   # hour
        (1, 31),   # day of month
        (1, 12),   # month
        (0, 7),    # day of week (0 and 7 = Sunday)
    ]

    for part, (lo, hi) in zip(parts, ranges):
        if not _is_valid_cron_field(part, lo, hi):
            return False
    return True


def _is_valid_cron_field(field_str: str, lo: int, hi: int) -> bool:
    """Validate a single cron field (supports *, */n, n, n-m, n,m)."""
    if field_str == "*":
        return True

    # */n — step syntax
    if field_str.startswith("*/"):
        try:
            step = int(field_str[2:])
            return 1 <= step <= hi
        except ValueError:
            return False

    # Comma-separated list
    for segment in field_str.split(","):
        # Range: n-m
        if "-" in segment:
            parts = segment.split("-", 1)
            try:
                a, b = int(parts[0]), int(parts[1])
                if not (lo <= a <= hi and lo <= b <= hi):
                    return False
            except ValueError:
                return False
        else:
            # Plain number
            try:
                val = int(segment)
                if not (lo <= val <= hi):
                    return False
            except ValueError:
                return False

    return True


# ---------------------------------------------------------------------------
# Column extraction from transformation params
# ---------------------------------------------------------------------------
def _extract_columns_from_params(params: dict[str, Any]) -> list[str]:
    """Pull out all column name references from a transformation's params."""
    cols: list[str] = []
    for key in _COLUMN_PARAM_KEYS:
        if key not in params:
            continue
        val = params[key]
        if isinstance(val, str):
            cols.append(val)
        elif isinstance(val, list):
            cols.extend(str(v) for v in val)
    return cols


def _extract_columns_from_condition(condition: str) -> list[str]:
    """Best-effort extraction of column-like identifiers from a SQL condition.

    Looks for unquoted identifiers that are not SQL keywords.
    """
    sql_keywords = {
        "IS", "NOT", "NULL", "AND", "OR", "IN", "BETWEEN", "LIKE",
        "TRUE", "FALSE", "EXISTS", "SELECT", "FROM", "WHERE", "AS",
        "CASE", "WHEN", "THEN", "ELSE", "END", "CAST", "CONVERT",
        "ASC", "DESC", "ORDER", "BY", "GROUP", "HAVING", "DISTINCT",
        "TOP", "LIMIT", "OFFSET", "JOIN", "ON", "LEFT", "RIGHT",
        "INNER", "OUTER", "FULL", "CROSS", "UNION", "ALL", "ANY",
    }
    # Find word-like tokens that aren't numbers or SQL keywords
    tokens = re.findall(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\b", condition)
    return [t for t in tokens if t.upper() not in sql_keywords]


# ---------------------------------------------------------------------------
# Core validation checks
# ---------------------------------------------------------------------------
def validate(
    plan: dict[str, Any],
    profile_tables: dict[str, list[str]],
) -> ValidationReport:
    report = ValidationReport()

    # ── 1. Source table existence ────────────────────────────────────────
    source_table = plan.get("source", {}).get("table", "")
    source_schema = plan.get("source", {}).get("schema", "")
    
    # Try exact match first
    matched_table = source_table
    if source_table not in profile_tables:
        # Try schema.table match
        if source_schema and f"{source_schema}.{source_table}" in profile_tables:
            matched_table = f"{source_schema}.{source_table}"
        else:
            # Fallback: check if ANY table ends with .source_table
            matches = [t for t in profile_tables if t.endswith(f".{source_table}")]
            if matches:
                matched_table = matches[0]
            else:
                report.issues.append(
                    Issue(
                        check="source_table_exists",
                        field="source.table",
                        reason=f"Source table '{source_table}' not found in profile. Available tables: {list(profile_tables.keys())}"
                    )
                )

    # Determine the known columns for the source table
    source_columns = set(profile_tables.get(matched_table, []))

    # ── Sink table — informational check (new tables are valid) ─────────
    # The sink table may not exist yet (it will be created). We only warn
    # if the sink name is identical to the source and write_mode is overwrite,
    # since that could be destructive.
    sink_table = plan.get("sink", {}).get("table", "")
    sink_mode = plan.get("sink", {}).get("write_mode", "")
    if sink_table == source_table and sink_mode == "overwrite":
        report.issues.append(
            Issue(
                check="sink_overwrites_source",
                field="sink.table",
                reason=(
                    f"Sink table '{sink_table}' is the same as the source table "
                    f"and write_mode is 'overwrite'. This will destroy the source data."
                ),
                severity="WARN",
            )
        )

    # ── 2 & 3. Check transformations and column schemas ─────────────────
    transformations = plan.get("transformations", [])
    known_columns = set(source_columns)
    
    for i, tx in enumerate(transformations):
        tx_type = tx.get("type", "")
        tx_params = tx.get("params", {})
        
        # 2. Allowed transformations
        if tx_type not in ALLOWED_TRANSFORMATIONS:
            report.issues.append(
                Issue(
                    check="transformation_type_allowed",
                    field=f"transformations[{i}].type",
                    reason=(
                        f"Transformation type '{tx_type}' is not in the allowed list: "
                        f"{sorted(ALLOWED_TRANSFORMATIONS)}"
                    ),
                )
            )

        # Extract all column references
        referenced_cols = _extract_columns_from_params(tx_params)
        
        # Track new columns created by renames
        if tx_type == "rename_column" and "to" in tx_params:
            known_columns.add(tx_params["to"])
            # Remove "to" from references so we don't validate it against old schema
            if tx_params["to"] in referenced_cols:
                referenced_cols.remove(tx_params["to"])
        
        # If it's a filter, extract from condition
        if tx_type == "filter":
            cond = tx_params.get("condition", "")
            # Basic cleanup: remove string literals in single or double quotes
            cond_no_strings = re.sub(r"'[^']*'", "", cond)
            cond_no_strings = re.sub(r'"[^"]*"', "", cond_no_strings)
            cond_cols = _extract_columns_from_condition(cond_no_strings)
            referenced_cols.extend(cond_cols)

        # Check references against known schema
        for c in referenced_cols:
            if c and c not in known_columns:
                report.issues.append(
                    Issue(
                        check="column_exists_in_source",
                        field=f"transformations[{i}].params",
                        reason=f"Column '{c}' referenced in {tx_type} transformation does not exist in known schema. Known columns: {sorted(known_columns)}"
                    )
                )

    # ── 4. No secrets or credentials ────────────────────────────────────
    plan_text = json.dumps(plan)
    for pattern_name, pattern in _SECRET_PATTERNS:
        matches = pattern.findall(plan_text)
        if matches:
            report.issues.append(
                Issue(
                    check="no_secrets_in_plan",
                    field="(whole document)",
                    reason=(
                        f"Potential secret detected: pattern '{pattern_name}' "
                        f"matched {len(matches)} time(s) in the plan JSON."
                    ),
                )
            )

    # ── 5. Valid schedule ───────────────────────────────────────────────
    schedule = plan.get("schedule", "")
    if schedule:
        schedule_lower = schedule.strip().lower()
        if schedule_lower not in ALLOWED_SCHEDULE_KEYWORDS:
            if not _is_valid_cron(schedule):
                report.issues.append(
                    Issue(
                        check="valid_schedule",
                        field="schedule",
                        reason=(
                            f"Schedule '{schedule}' is neither a valid cron expression "
                            f"nor one of the allowed keywords: {sorted(ALLOWED_SCHEDULE_KEYWORDS)}"
                        ),
                    )
                )
    else:
        report.issues.append(
            Issue(
                check="valid_schedule",
                field="schedule",
                reason="Schedule field is empty or missing.",
            )
        )

    # ── 6. Deduplicate flagged for review (non-blocking) ────────────────
    for i, tx in enumerate(transformations):
        if tx.get("type") == "deduplicate":
            params = tx.get("params", {})
            dedup_cols = params.get("columns", [])
            keep = params.get("keep", "unspecified")
            order_by = params.get("order_by", "unspecified")

            cols_str = ", ".join(dedup_cols) if dedup_cols else "(all columns)"

            report.review_items.append(
                ReviewItem(
                    check="deduplicate_flagged_for_review",
                    field=f"transformations[{i}]",
                    detail=(
                        f"Deduplicate on column(s): [{cols_str}], "
                        f"keep: '{keep}', order_by: '{order_by}', "
                        f"source table: '{source_table}'. "
                        f"This silently drops rows — please confirm this is intended "
                        f"before running the pipeline."
                    ),
                )
            )

    return report


# ---------------------------------------------------------------------------
# Report printer
# ---------------------------------------------------------------------------
def print_report(report: ValidationReport) -> None:
    """Print a human-readable validation report with three sections."""
    fails = sum(1 for i in report.issues if i.severity == "FAIL")
    warns = sum(1 for i in report.issues if i.severity == "WARN")
    reviews = len(report.review_items)

    # ── Section 1: PASS / FAIL issues ───────────────────────────────────
    print()
    print("=" * 70)

    if report.passed:
        print("  VALIDATION RESULT: PASS")
    else:
        print("  VALIDATION RESULT: FAIL")

    print("=" * 70)

    if not report.issues:
        print("  All checks passed. No issues found.")
    else:
        print(f"  Issues: {len(report.issues)} total ({fails} FAIL, {warns} WARN)")
        print("-" * 70)
        for idx, issue in enumerate(report.issues, 1):
            marker = "FAIL" if issue.severity == "FAIL" else "WARN"
            print(f"  [{marker}] #{idx}  Check: {issue.check}")
            print(f"           Field: {issue.field}")
            print(f"           Reason: {issue.reason}")
            print()

    # ── Section 2: REVIEW REQUIRED (non-blocking) ───────────────────────
    if report.review_items:
        print("=" * 70)
        print("  !! REVIEW REQUIRED")
        print("  The following items need explicit human sign-off before")
        print("  running this pipeline. They do NOT affect PASS/FAIL status.")
        print("=" * 70)
        for idx, item in enumerate(report.review_items, 1):
            print(f"  [REVIEW] #{idx}  Check: {item.check}")
            print(f"              Field: {item.field}")
            print(f"              Detail: {item.detail}")
            print()

    # ── Section 3: Summary ──────────────────────────────────────────────
    print("=" * 70)
    status = "PASS" if report.passed else "FAIL"
    parts = [f"Result: {status}"]
    if fails:
        parts.append(f"{fails} failure(s)")
    if warns:
        parts.append(f"{warns} warning(s)")
    if reviews:
        parts.append(f"{reviews} review item(s)")
    if not fails and not warns and not reviews:
        parts.append("all clear")
    print(f"  SUMMARY: {', '.join(parts)}")
    print("=" * 70)
    print()


def format_report(report: ValidationReport) -> str:
    """Return the same text print_report() would emit, as a string."""
    lines: list[str] = []
    w = lines.append
    fails = sum(1 for i in report.issues if i.severity == "FAIL")
    warns = sum(1 for i in report.issues if i.severity == "WARN")
    reviews = len(report.review_items)

    w("")
    w("=" * 70)
    w("  VALIDATION RESULT: " + ("PASS" if report.passed else "FAIL"))
    w("=" * 70)
    if not report.issues:
        w("  All checks passed. No issues found.")
    else:
        w(f"  Issues: {len(report.issues)} total ({fails} FAIL, {warns} WARN)")
        w("-" * 70)
        for idx, issue in enumerate(report.issues, 1):
            marker = "FAIL" if issue.severity == "FAIL" else "WARN"
            w(f"  [{marker}] #{idx}  Check: {issue.check}")
            w(f"           Field: {issue.field}")
            w(f"           Reason: {issue.reason}")
            w("")
    if report.review_items:
        w("=" * 70)
        w("  !! REVIEW REQUIRED")
        w("  The following items need explicit human sign-off before")
        w("  running this pipeline. They do NOT affect PASS/FAIL status.")
        w("=" * 70)
        for idx, item in enumerate(report.review_items, 1):
            w(f"  [REVIEW] #{idx}  Check: {item.check}")
            w(f"              Field: {item.field}")
            w(f"              Detail: {item.detail}")
            w("")
    w("=" * 70)
    status = "PASS" if report.passed else "FAIL"
    parts = [f"Result: {status}"]
    if fails:
        parts.append(f"{fails} failure(s)")
    if warns:
        parts.append(f"{warns} warning(s)")
    if reviews:
        parts.append(f"{reviews} review item(s)")
    if not fails and not warns and not reviews:
        parts.append("all clear")
    w(f"  SUMMARY: {', '.join(parts)}")
    w("=" * 70)
    w("")
    return "\n".join(lines)


def validate_pipeline_plan(plan: dict) -> ValidationReport:
    """Validate a pipeline_plan.json produced by transform_planner (new format)."""
    report = ValidationReport()

    for field_name in ("workspace_id", "sink_lakehouse_id"):
        if not plan.get(field_name):
            report.issues.append(Issue(
                check="required_field", field=field_name,
                reason=f"'{field_name}' is missing or empty.",
            ))

    tables = plan.get("tables", [])
    if not tables:
        report.issues.append(Issue(
            check="tables_not_empty", field="tables",
            reason="Plan has no tables.",
        ))
        return report

    plan_text = json.dumps(plan)

    for i, t in enumerate(tables):
        label = f"tables[{i}] ({t.get('source_table', '?')})"

        for f in ("source_table", "sink_table", "activity_type"):
            if not t.get(f):
                report.issues.append(Issue(
                    check="required_table_field", field=f"{label}.{f}",
                    reason=f"'{f}' is missing — run the planning step first.",
                ))

        activity = t.get("activity_type", "")
        if activity not in ("COPY_DATA", "NOTEBOOK", "NEEDS_REVIEW", ""):
            report.issues.append(Issue(
                check="activity_type_valid", field=f"{label}.activity_type",
                reason=f"Unknown activity_type '{activity}'.",
            ))

        # LLM was down during planning (not a schema error — flag as WARN, not FAIL)
        if t.get("needs_review") and t.get("needs_review_reason") == "llm_api_unavailable":
            report.review_items.append(ReviewItem(
                check="llm_api_unavailable", field=label,
                detail=(
                    "LLM was unavailable during planning. Table fell back to COPY_DATA "
                    "without model input. Verify intent is correct before proceeding."
                ),
            ))

        # Column-mismatch or parse failure from planning
        if activity == "NEEDS_REVIEW" and t.get("review_note"):
            report.review_items.append(ReviewItem(
                check="needs_review", field=label, detail=t["review_note"],
            ))

        # Sink == source + overwrite is destructive
        if (t.get("source_table") == t.get("sink_table")
                and t.get("source_schema") == t.get("sink_schema")
                and t.get("write_mode", "overwrite") == "overwrite"):
            report.issues.append(Issue(
                check="sink_overwrites_source", field=f"{label}.sink_table",
                reason=(
                    f"Sink table equals source ('{t.get('sink_table')}') with "
                    "overwrite mode — this will destroy source data."
                ),
                severity="WARN",
            ))

    # Secret scan across the whole document
    for pattern_name, pattern in _SECRET_PATTERNS:
        if pattern.search(plan_text):
            matches = pattern.findall(plan_text)
            report.issues.append(Issue(
                check="no_secrets_in_plan", field="(whole document)",
                reason=(
                    f"Potential secret detected: pattern '{pattern_name}' "
                    f"matched {len(matches)} time(s)."
                ),
            ))

    return report


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate an ETL plan JSON against the source profile."
    )
    parser.add_argument(
        "--plan",
        required=True,
        help="Path to the ETL plan JSON file (e.g. output/etl_plan.json)",
    )
    parser.add_argument(
        "--profile",
        required=True,
        help="Path to the source profile Markdown (e.g. output/sample_source_profile.md)",
    )
    args = parser.parse_args()

    # ── Load inputs ─────────────────────────────────────────────────────
    plan_path = Path(args.plan)
    profile_path = Path(args.profile)

    if not plan_path.is_file():
        print(f"Error: Plan file not found: {plan_path}")
        sys.exit(1)
    if not profile_path.is_file():
        print(f"Error: Profile file not found: {profile_path}")
        sys.exit(1)

    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    profile_text = profile_path.read_text(encoding="utf-8")

    # ── Parse profile ───────────────────────────────────────────────────
    profile_tables = parse_profile(profile_text)
    if not profile_tables:
        print("Warning: No tables found in the source profile. Column checks will be skipped.")

    print(f"Plan:    {plan_path}")
    print(f"Profile: {profile_path}")
    print(f"Profile tables: {sorted(profile_tables.keys())}")
    for tbl, cols in profile_tables.items():
        print(f"  {tbl}: {cols}")

    # ── Validate ────────────────────────────────────────────────────────
    report = validate(plan, profile_tables)

    # ── Print report ────────────────────────────────────────────────────
    print_report(report)

    sys.exit(0 if report.passed else 1)


if __name__ == "__main__":
    main()
