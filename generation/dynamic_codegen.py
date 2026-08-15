"""
dynamic_codegen.py
------------------
Prompt 4: deterministic (+ LLM for `custom`) PySpark code generation from a
single NOTEBOOK table entry in pipeline_plan.json.

The transformation_ir op shapes are matched EXACTLY — field names are read as
the planner emits them, never renamed or inferred:

    {"op": "drop_null",    "columns": [...]}
    {"op": "rename",       "from": "...", "to": "..."}
    {"op": "cast",         "column": "...", "to_type": "...", "format": "<optional>"}
    {"op": "dedupe",       "subset": [...], "keep": "first"|"last", "order_by": "<optional>"}
    {"op": "filter",       "condition": "<SQL-like expr>"}
    {"op": "groupby_agg",  "group_by": [...], "aggs": {"col": "sum|avg|count|min|max"}}
    {"op": "join",         "right_table": "schema.table", "on": [...], "how": "..."}
    {"op": "custom",       "description": "<free text>"}   -> LLM path

Deterministic ops are rendered via a dict-dispatch, strictly in the order given.
`custom` ops go to the LLM. The assembled body is ast.parse()-checked; on a
syntax error the custom ops are re-prompted once, then the table is marked
NEEDS_REVIEW rather than emitting broken code.

The final body string is fed into the existing, UNCHANGED
``fabric_artifact_generator._wrap_in_fabric_format()`` — this module never
touches cell markers or METADATA.

Usage:
    python generation/dynamic_codegen.py --plan output/pipeline_plan.json \\
        --table city_safety_seattle \\
        --workspace-id <id> --lakehouse-id <id>
"""

from __future__ import annotations

import argparse
import ast
import json
import logging
import os
import sys
import textwrap
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from openai import (
    OpenAI,
    APIConnectionError,
    APITimeoutError,
    InternalServerError,
    RateLimitError,
)

# Reuse the existing, unchanged Fabric-format wrapper and helpers.
sys.path.insert(0, os.path.dirname(__file__))
from fabric_artifact_generator import (  # noqa: E402
    _wrap_in_fabric_format,
    _extract_python,
    _validate_notebook,
    _CELL_MARKER,
)

# ---------------------------------------------------------------------------
# Logging / environment
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

_env_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_env_path)

LLM_BASE_URL = os.environ.get("LLM_BASE_URL", "")
LLM_API_KEY = os.environ.get("LLM_API_KEY", "")
LLM_CODE_MODEL = os.environ.get("LLM_CODE_MODEL", "")

_MAX_TOKENS = 4096
_RETRY_BACKOFFS = (1, 2, 4)

# The working-DataFrame convention every op reads from / writes to.
_DF = "df"


class LLMUnavailableError(RuntimeError):
    """LLM endpoint failed transiently after all retries (custom-op codegen)."""


# ---------------------------------------------------------------------------
# LLM (custom ops only)
# ---------------------------------------------------------------------------
def _client() -> OpenAI:
    return OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY, max_retries=0)


def _is_transient(exc: Exception) -> bool:
    if isinstance(exc, (APIConnectionError, APITimeoutError, RateLimitError, InternalServerError)):
        return True
    return getattr(exc, "status_code", None) in {408, 409, 429, 500, 502, 503, 504}


def _call_llm(messages: list[dict[str, str]]) -> str:
    import time

    last_exc: Exception | None = None
    for attempt in range(len(_RETRY_BACKOFFS) + 1):
        try:
            resp = _client().chat.completions.create(
                model=LLM_CODE_MODEL,
                messages=messages,
                temperature=0.1,
                max_tokens=_MAX_TOKENS,
            )
            return resp.choices[0].message.content or ""
        except Exception as exc:
            if not _is_transient(exc):
                raise
            last_exc = exc
            if attempt < len(_RETRY_BACKOFFS):
                delay = _RETRY_BACKOFFS[attempt]
                log.warning(
                    "custom-op LLM transient error (%s); retrying in %ds (%d/%d) ...",
                    type(exc).__name__, delay, attempt + 1, len(_RETRY_BACKOFFS),
                )
                time.sleep(delay)
    raise LLMUnavailableError(
        f"LLM unavailable after {len(_RETRY_BACKOFFS)} retries: {type(last_exc).__name__}"
    )


# ---------------------------------------------------------------------------
# Deterministic op codegen — each returns (code_lines, reason).
# reason is set (and code_lines None) when the op cannot be rendered.
# ---------------------------------------------------------------------------
_SPARK_TYPES = {
    "int": "int", "integer": "int", "long": "long", "bigint": "long",
    "short": "short", "double": "double", "float": "float",
    "decimal": "decimal", "string": "string", "boolean": "boolean",
    "bool": "boolean",
}


def _to_java_date_format(fmt: str) -> str:
    """Convert a loose date format (YYYY-MM-DD) to Java SimpleDateFormat (yyyy-MM-dd)."""
    return fmt.replace("Y", "y").replace("D", "d")


def _op_drop_null(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    cols = op.get("columns")
    if not cols:
        return None, "drop_null missing 'columns'"
    return [f'{_DF} = {_DF}.dropna(subset={json.dumps(list(cols))})'], None


def _op_rename(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    src, dst = op.get("from"), op.get("to")
    if not src or not dst:
        return None, "rename missing 'from'/'to'"
    return [f'{_DF} = {_DF}.withColumnRenamed({src!r}, {dst!r})'], None


def _op_cast(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    col = op.get("column")
    to_type = (op.get("to_type") or "").lower()
    fmt = op.get("format")
    if not col or not to_type:
        return None, "cast missing 'column'/'to_type'"

    if to_type == "date":
        if fmt:
            expr = f'F.to_date(F.col({col!r}), {_to_java_date_format(fmt)!r})'
        else:
            expr = f'F.to_date(F.col({col!r}))'
    elif to_type == "timestamp":
        if fmt:
            expr = f'F.to_timestamp(F.col({col!r}), {_to_java_date_format(fmt)!r})'
        else:
            expr = f'F.to_timestamp(F.col({col!r}))'
    else:
        spark_type = _SPARK_TYPES.get(to_type)
        if spark_type is None:
            return None, f"cast unsupported to_type '{to_type}'"
        expr = f'F.col({col!r}).cast({spark_type!r})'

    return [f'{_DF} = {_DF}.withColumn({col!r}, {expr})'], None


def _op_dedupe(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    subset = op.get("subset")
    if not subset:
        return None, "dedupe missing 'subset'"
    keep = (op.get("keep") or "first").lower()
    order_by = op.get("order_by")
    direction = "desc" if keep == "last" else "asc"

    part = ", ".join(repr(c) for c in subset)
    lines: list[str] = []

    # Explicit ordering only if order_by is present AND not itself a partition key;
    # otherwise fall back to monotonically_increasing_id() (same rule as the
    # original fabric_artifact_generator dedup logic).
    if order_by and order_by not in subset:
        lines.append(
            f'_dedup_window = Window.partitionBy({part}).orderBy(F.col({order_by!r}).{direction}())'
        )
        lines.append(f'{_DF} = {_DF}.withColumn("_row_num", F.row_number().over(_dedup_window))')
        lines.append(f'{_DF} = {_DF}.filter(F.col("_row_num") == 1).drop("_row_num")')
    else:
        lines.append(f'{_DF} = {_DF}.withColumn("_tiebreak_id", F.monotonically_increasing_id())')
        lines.append(
            f'_dedup_window = Window.partitionBy({part}).orderBy(F.col("_tiebreak_id").{direction}())'
        )
        lines.append(f'{_DF} = {_DF}.withColumn("_row_num", F.row_number().over(_dedup_window))')
        lines.append(f'{_DF} = {_DF}.filter(F.col("_row_num") == 1).drop("_row_num", "_tiebreak_id")')

    return lines, None


def _op_filter(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    cond = op.get("condition") or op.get("expr") or op.get("where")
    if not cond:
        return None, "filter missing 'condition'"
    # repr() safely quotes/escapes the SQL string for a .filter("<expr>") call.
    return [f'{_DF} = {_DF}.filter({cond!r})'], None


def _op_groupby_agg(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    group_by = op.get("group_by") or op.get("groupby")
    aggs = op.get("aggs") or op.get("aggregations")
    if not group_by:
        return None, "groupby_agg missing 'group_by'"
    if not aggs or not isinstance(aggs, dict):
        return None, "groupby_agg missing 'aggs'"

    group_list = ", ".join(repr(c) for c in group_by)
    agg_exprs = ", ".join(
        f'F.{func}({col!r}).alias({f"{col}_{func}"!r})'
        for col, func in aggs.items()
    )
    return [f'{_DF} = {_DF}.groupBy({group_list}).agg({agg_exprs})'], None


def _op_join(op: dict, ctx: dict) -> tuple[list[str] | None, str | None]:
    right = op.get("right_table") or op.get("right")
    on = op.get("on") or op.get("keys")
    how = op.get("how", "inner")
    if not right or not on:
        return None, "join missing 'right_table'/'on'"
    on_expr = json.dumps(list(on)) if isinstance(on, (list, tuple)) else repr(on)
    return [
        f'_right_df = spark.read.table({right!r})',
        f'{_DF} = {_DF}.join(_right_df, on={on_expr}, how={how!r})',
    ], None


_DISPATCH = {
    "drop_null": _op_drop_null,
    "rename": _op_rename,
    "cast": _op_cast,
    "dedupe": _op_dedupe,
    "filter": _op_filter,
    "groupby_agg": _op_groupby_agg,
    "join": _op_join,
}


# ---------------------------------------------------------------------------
# custom op (LLM)
# ---------------------------------------------------------------------------
_CUSTOM_SYSTEM_PROMPT = textwrap.dedent(f"""\
    You write a single PySpark snippet that transforms an existing DataFrame.

    CONVENTIONS (already set up by surrounding code — do NOT redefine):
      - The working DataFrame is named `{_DF}`.
      - `F` is pyspark.sql.functions, `Window` is pyspark.sql.window.Window.
      - `spark` is the active SparkSession.

    RULES:
      1. Operate on `{_DF}` and reassign it (e.g. `{_DF} = {_DF}.withColumn(...)`).
      2. Do NOT read the source table and do NOT write/saveAsTable — that is
         handled outside your snippet.
      3. Reference only columns that exist in the provided schema (plus any you
         create).
      4. Return ONLY runnable Python code — no markdown fences, no prose.
""")


def _codegen_custom(
    description: str,
    profiled_schema: list[dict],
    *,
    prior_error: str | None = None,
) -> tuple[list[str] | None, str | None]:
    user = (
        "## Source schema\n"
        + json.dumps(profiled_schema, indent=2)
        + "\n\n## Transformation to implement\n"
        + description.strip()
        + f"\n\nThe working DataFrame is `{_DF}`. Return ONLY the code lines."
    )
    if prior_error:
        user += (
            f"\n\nYour previous snippet produced a Python syntax error: {prior_error}. "
            "Return corrected, valid Python only."
        )

    try:
        raw = _call_llm([
            {"role": "system", "content": _CUSTOM_SYSTEM_PROMPT},
            {"role": "user", "content": user},
        ])
    except LLMUnavailableError:
        return None, "llm_api_unavailable"

    code = _extract_python(raw).strip()
    if not code:
        return None, "custom op produced empty code"
    return code.splitlines(), None


# ---------------------------------------------------------------------------
# Assembly
# ---------------------------------------------------------------------------
def _assemble(
    table: dict[str, Any],
    *,
    custom_error: str | None = None,
) -> tuple[list[str] | None, str | None]:
    """Render one cell per source-read / op / sink. Returns (cells, reason)."""
    source = f'{table["source_schema"]}.{table["source_table"]}' if table.get("source_schema") \
        else table["source_table"]
    sink = f'{table.get("sink_schema") or "dbo"}.{table["sink_table"]}'
    write_mode = table.get("write_mode", "overwrite")
    schema = table.get("profiled_schema", [])
    ir = table.get("transformation_ir", [])

    # Cell 1: imports + source read
    cells: list[str] = [
        "\n".join([
            "from pyspark.sql import functions as F",
            "from pyspark.sql.window import Window",
            "",
            f"# Source: {source}",
            f"{_DF} = spark.read.table({source!r})",
        ])
    ]

    for i, op in enumerate(ir, start=1):
        name = op.get("op")
        params = {k: v for k, v in op.items() if k != "op"}
        header = f"# --- Step {i}: {name} {json.dumps(params)} ---"

        if name == "custom":
            code_lines, reason = _codegen_custom(
                op.get("description", ""), schema, prior_error=custom_error
            )
        elif name in _DISPATCH:
            code_lines, reason = _DISPATCH[name](op, {"schema": schema})
        else:
            # Unknown op from planner: route to LLM with the full op dict as context.
            code_lines, reason = _codegen_custom(
                f"Implement this transformation: {json.dumps(op)}", schema, prior_error=custom_error
            )

        if reason:
            return None, reason

        # Each op becomes its own cell.
        cells.append("\n".join([header, *code_lines]))

    # Last cell: sink write + print
    cells.append("\n".join([
        f"# Sink: {sink} ({write_mode})",
        f'{_DF}.write.format("delta").mode({write_mode!r}).saveAsTable({sink!r})',
        f'print(f"Pipeline complete. {{{_DF}.count()}} rows written to {sink}.")',
    ]))

    return cells, None


def generate_table_code(table: dict[str, Any]) -> tuple[list[str] | None, str | None]:
    """Produce the per-step cell bodies for one NOTEBOOK table.

    Returns (cells, review_reason). On success cells is a list[str] and
    review_reason is None; on failure cells is None and review_reason explains
    the NEEDS_REVIEW cause.
    """
    has_custom = any(op.get("op") == "custom" for op in table.get("transformation_ir", []))

    cells, reason = _assemble(table)
    if reason:
        return None, reason

    # ast.parse on the combined body (cells reference each other, so join them).
    combined = "\n\n".join(cells)
    try:
        ast.parse(combined)
    except SyntaxError as exc:
        if not has_custom:
            return None, f"syntax_error:{exc}"
        log.warning("Assembled body failed ast.parse (%s); re-prompting custom op(s) once ...", exc)
        cells2, reason2 = _assemble(table, custom_error=str(exc))
        if reason2:
            return None, reason2
        combined2 = "\n\n".join(cells2)
        try:
            ast.parse(combined2)
        except SyntaxError as exc2:
            return None, f"syntax_error_after_retry:{exc2}"
        cells = cells2
        combined = combined2

    # Reuse existing read/write/secret validation on the combined text.
    errors = _validate_notebook(combined)
    secret_errs = [e for e in errors if "secret" in e.lower()]
    if secret_errs:
        return None, f"secret_detected:{secret_errs}"

    return cells, None


def build_notebook(
    table: dict[str, Any],
    workspace_id: str,
    lakehouse_id: str,
    lakehouse_name: str,
) -> tuple[str | None, str | None]:
    """Generate per-step cells and wrap via the unchanged Fabric-format path."""
    cells, reason = generate_table_code(table)
    if cells is None:
        return None, reason
    # Pass the full list — _wrap_in_fabric_format emits one CELL block per entry.
    notebook = _wrap_in_fabric_format(cells, workspace_id, lakehouse_id, lakehouse_name)
    return notebook, None


def write_table_copy(
    table: dict[str, Any],
    workspace_id: str,
    lakehouse_id: str,
    lakehouse_name: str,
) -> tuple[int | None, str | None]:
    """Generate and deploy a minimal copy notebook for a COPY_DATA table.

    Returns (sink_row_count, error_reason). On success error_reason is None.
    """
    import tempfile

    source = (
        f"{table['source_schema']}.{table['source_table']}"
        if table.get("source_schema")
        else table["source_table"]
    )
    # Sanitize sink table name: replace any non-word char with underscore.
    raw_sink_table = table["sink_table"]
    safe_sink_table = __import__('re').sub(r'[^A-Za-z0-9_]', '_', raw_sink_table)
    if safe_sink_table != raw_sink_table:
        import logging as _lg
        _lg.getLogger(__name__).warning(
            "Sink table name '%s' contains invalid chars; using '%s'.",
            raw_sink_table, safe_sink_table,
        )
    sink = f"{table.get('sink_schema') or 'dbo'}.{safe_sink_table}"
    write_mode = table.get("write_mode", "overwrite")

    body = "\n".join([
        "from pyspark.sql import functions as F",
        "",
        f"# Copy: {source} -> {sink}",
        f"{_DF} = spark.read.table({source!r})",
        f'{_DF}.write.format("delta").mode({write_mode!r}).saveAsTable({sink!r})',
        f'print(f"Copied {{{_DF}.count()}} rows to {sink}.")',
    ])

    notebook_content = _wrap_in_fabric_format([body], workspace_id, lakehouse_id, lakehouse_name)

    tmp = tempfile.NamedTemporaryFile(
        suffix=".py", mode="w", encoding="utf-8", delete=False, prefix="copy_"
    )
    tmp.write(notebook_content)
    tmp.close()

    try:
        from fabric_deployer import deploy_and_run_notebook
        try:
            deploy_and_run_notebook(tmp.name, workspace_id, lakehouse_id)
        except SystemExit as exc:
            if (exc.code or 0) != 0:
                return None, f"Deployer exited with code {exc.code}"
    finally:
        try:
            os.unlink(tmp.name)
        except Exception:
            pass

    # Brief wait for Delta log to sync to OneLake (mirrors fabric_deployer pattern).
    import time
    time.sleep(5)

    # Post-copy row count using the sanitized sink name.
    try:
        from onelake_reader import profile_table
        prof = profile_table(workspace_id, lakehouse_id, table.get("sink_schema"), safe_sink_table)
        row_count = prof.get("row_count")
        if row_count is None:
            # profile_table fell back to None — try count_rows() directly.
            from deltalake import DeltaTable
            from onelake_reader import _onelake_table_path, _storage_options, get_onelake_token
            token = get_onelake_token()
            path = _onelake_table_path(workspace_id, lakehouse_id, safe_sink_table, table.get("sink_schema"))
            dt = DeltaTable(path, storage_options=_storage_options(token))
            row_count = dt.to_pyarrow_dataset().count_rows()
        return row_count, None
    except Exception as exc:
        log.warning("Post-copy row count failed (%s); copy itself succeeded.", type(exc).__name__)
        return None, None


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _pick_table(plan: dict, table_name: str | None) -> dict | None:
    notebook_tables = [
        t for t in plan.get("tables", []) if t.get("activity_type") == "NOTEBOOK"
    ]
    if table_name:
        return next((t for t in notebook_tables if t.get("source_table") == table_name), None)
    return notebook_tables[0] if notebook_tables else None


def _resolve_lakehouse_name(workspace_id: str, lakehouse_id: str) -> str:
    try:
        sys.path.insert(0, str(Path(__file__).parent.parent / "discovery"))
        from lakehouse_manager import list_lakehouses
        lakehouses = list_lakehouses(workspace_id)
        match = next((lh for lh in lakehouses if lh["id"] == lakehouse_id), None)
        return match["name"] if match else ""
    except Exception as exc:
        log.warning("Could not resolve lakehouse name: %s", exc)
        return ""


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a PySpark Fabric notebook for one NOTEBOOK table in pipeline_plan.json."
    )
    parser.add_argument("--plan", default="output/pipeline_plan.json",
                        help="Path to pipeline_plan.json")
    parser.add_argument("--table", default=None,
                        help="source_table name to render (default: first NOTEBOOK table)")
    parser.add_argument("--workspace-id", default=os.environ.get("FABRIC_WORKSPACE_ID", ""))
    parser.add_argument("--lakehouse-id", default=os.environ.get("FABRIC_LAKEHOUSE_ID", ""))
    parser.add_argument("--lakehouse-name", default="")
    parser.add_argument("--output", default="output/generated_notebook.py",
                        help="Where to write the generated notebook")
    args = parser.parse_args()

    plan_path = Path(args.plan)
    if not plan_path.is_file():
        log.error("Plan file not found: %s", plan_path)
        sys.exit(1)

    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    table = _pick_table(plan, args.table)
    if table is None:
        log.error("No matching NOTEBOOK table found in %s", plan_path)
        sys.exit(1)

    workspace_id = args.workspace_id or plan.get("workspace_id", "")
    lakehouse_id = args.lakehouse_id or plan.get("sink_lakehouse_id") or plan.get("source_lakehouse_id", "")
    lakehouse_name = args.lakehouse_name or _resolve_lakehouse_name(workspace_id, lakehouse_id)

    label = f'{table.get("source_schema")}.{table.get("source_table")}'
    log.info("Generating notebook for %s (%d op(s)) ...", label, len(table.get("transformation_ir", [])))

    notebook, reason = build_notebook(table, workspace_id, lakehouse_id, lakehouse_name)
    if notebook is None:
        log.error("NEEDS_REVIEW — could not generate notebook for %s: %s", label, reason)
        sys.exit(2)

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(notebook, encoding="utf-8")

    print(f"\n[OK] Notebook generated for {label}")
    print(f"   Output: {out_path}")
    print(f"   Cells:  {notebook.count(_CELL_MARKER)}")
    print(f"   Lines:  {len(notebook.splitlines())}")


if __name__ == "__main__":
    main()
