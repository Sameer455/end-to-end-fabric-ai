"""
fabric_artifact_generator.py
----------------------------
Reads a validated ETL plan (JSON) and calls the LLM to generate a PySpark
notebook (.py) in the native Microsoft Fabric notebook source format.

Usage:
    python generation/fabric_artifact_generator.py \\
        --plan output/etl_plan.json \\
        --workspace-id <workspace-id> \\
        --lakehouse-id <lakehouse-id>

Environment variables (loaded from .env via python-dotenv):
    LLM_BASE_URL   - OpenAI-compatible API base URL
    LLM_API_KEY    - API key for the LLM service
    LLM_CODE_MODEL - Model name to use for code generation

Outputs:
    output/generated_notebook.py         - PySpark notebook (on success)
    output/failed_notebook_raw.txt       - raw LLM output   (on repeated failure)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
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
# Environment
# ---------------------------------------------------------------------------
_env_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_env_path)

_REQUIRED_ENV = (
    "LLM_PRIMARY_BASE_URL", "LLM_PRIMARY_API_KEY", "LLM_PRIMARY_MODEL",
    "LLM_FALLBACK_BASE_URL", "LLM_FALLBACK_API_KEY", "LLM_FALLBACK_MODEL",
)
_missing = [v for v in _REQUIRED_ENV if not os.getenv(v)]
if _missing:
    raise EnvironmentError(
        f"Missing required environment variable(s): {', '.join(_missing)}. "
        "Add them to your .env file."
    )

LLM_PRIMARY_BASE_URL: str = os.environ["LLM_PRIMARY_BASE_URL"]
LLM_PRIMARY_API_KEY: str = os.environ["LLM_PRIMARY_API_KEY"]
LLM_PRIMARY_MODEL: str = os.environ["LLM_PRIMARY_MODEL"]
LLM_FALLBACK_BASE_URL: str = os.environ["LLM_FALLBACK_BASE_URL"]
LLM_FALLBACK_API_KEY: str = os.environ["LLM_FALLBACK_API_KEY"]
LLM_FALLBACK_MODEL: str = os.environ["LLM_FALLBACK_MODEL"]

LLM_CODE_MODEL: str = LLM_PRIMARY_MODEL
MAX_RETRIES = 3
_RETRY_BACKOFFS = (1, 2, 4)
_OUTPUT_DIR = Path(__file__).parent.parent / "output"

# ---------------------------------------------------------------------------
# LLM helpers
# ---------------------------------------------------------------------------
def _client(base_url: str, api_key: str) -> OpenAI:
    return OpenAI(base_url=base_url, api_key=api_key, max_retries=0)


def _is_transient(exc: Exception) -> bool:
    """True for retryable API failures (503/429/5xx, timeouts, dropped conns)."""
    if isinstance(exc, (APIConnectionError, APITimeoutError, RateLimitError, InternalServerError)):
        return True
    status = getattr(exc, "status_code", None)
    return status in {408, 409, 429, 500, 502, 503, 504}


def _call_llm_with_fallback(
    messages: list[dict[str, str]],
    *,
    temperature: float = 0.1,
    max_tokens: int = 8192,
) -> tuple[str, str]:
    """Call LLM with primary/fallback pattern.
    
    Returns:
        tuple[str, str]: (response_content, provider_used)
    """
    import time
    
    last_exc: Exception | None = None
    for attempt in range(len(_RETRY_BACKOFFS) + 1):
        try:
            client = _client(LLM_PRIMARY_BASE_URL, LLM_PRIMARY_API_KEY)
            response = client.chat.completions.create(
                model=LLM_PRIMARY_MODEL,
                messages=messages,
                temperature=temperature,
                max_tokens=max_tokens,
            )
            return response.choices[0].message.content or "", "primary"
        except Exception as exc:
            if not _is_transient(exc):
                raise
            last_exc = exc
            if attempt < len(_RETRY_BACKOFFS):
                delay = _RETRY_BACKOFFS[attempt]
                log.warning(
                    "Primary LLM transient error (%s); retrying in %ds (retry %d/%d) ...",
                    type(exc).__name__, delay, attempt + 1, len(_RETRY_BACKOFFS),
                )
                time.sleep(delay)
    
    log.warning(
        "Primary LLM exhausted all retries (%s). Attempting fallback provider...",
        type(last_exc).__name__,
    )
    
    try:
        client = _client(LLM_FALLBACK_BASE_URL, LLM_FALLBACK_API_KEY)
        response = client.chat.completions.create(
            model=LLM_FALLBACK_MODEL,
            messages=messages,
            temperature=temperature,
            max_tokens=max_tokens,
        )
        log.info("Fallback LLM succeeded.")
        return response.choices[0].message.content or "", "fallback"
    except Exception as fallback_exc:
        log.error(
            "Fallback LLM also failed (%s). Both providers unavailable.",
            type(fallback_exc).__name__,
        )
        raise RuntimeError(
            f"Both LLM providers failed. Primary: {type(last_exc).__name__}, "
            f"Fallback: {type(fallback_exc).__name__}"
        ) from fallback_exc

# Native Fabric cell/metadata markers
_CELL_MARKER = "# CELL ********************"
_META_MARKER = "# METADATA ********************"

# ---------------------------------------------------------------------------
# System prompt
# ---------------------------------------------------------------------------
# NOTE: The LLM is asked to return ONLY the cell body code blocks separated
# by a simple "# ---CELL BREAK---" sentinel. All Fabric-specific wrappers
# (the file header METADATA block and per-cell CELL/METADATA wrappers) are
# injected by _wrap_in_fabric_format() below, so the LLM never has to format
# them correctly — it just writes PySpark code.
SYSTEM_PROMPT = textwrap.dedent("""\
    You are an expert PySpark / Microsoft Fabric notebook developer.

    You will receive an ETL execution plan as JSON. Your job is to produce
    ONLY the PySpark code bodies for each notebook cell.

    SEPARATOR RULES:
    - Separate each logical cell with exactly this line (nothing else on it):
        # ---CELL BREAK---
    - Do NOT emit any other cell markers, Fabric headers, METADATA blocks,
      or COMMAND markers — those are added by the build tool automatically.
    - The first cell must contain only the import statements and any setup.
    - Each subsequent cell performs one logical ETL step.
    - Above every transformation cell, add a comment:
        # --- Plan step N: <type>  <params_json> ---
      so a human reviewer can trace each code block back to the JSON plan.

    CODE RULES:
    1. Read the source table with (use the schema_name from plan.source):
       df = spark.read.table("<source_schema>.<source_table>")

    2. Translate each transformation using EXACTLY these PySpark patterns:

       filter:
           df = df.filter("<condition>")

       select_columns:
           df = df.select(*columns_list)

       rename_column:
           df = df.withColumnRenamed("<from>", "<to>")

       cast_type:
           - If the params include a "format" string and to_type is "date":
               df = df.withColumn("<col>", F.to_date(F.col("<col>"), "<java_date_format>"))
             Convert the format from the plan (e.g. "YYYY-MM-DD") to Java
             SimpleDateFormat (e.g. "yyyy-MM-dd").
           - For all other casts:
               df = df.withColumn("<col>", F.col("<col>").cast("<spark_type>"))

       trim_whitespace:
           df = df.withColumn("<col>", F.trim(F.col("<col>")))

       join:
           right_df = spark.read.table("<right_schema>.<right_table>")
           df = df.join(right_df, on="<key>", how="<join_type>")

       aggregate:
           df = df.groupBy(*group_cols).agg(...)

       deduplicate:
           IMPORTANT - do NOT use dropDuplicates(). Implement with Window
           functions so the ordering is explicit and visible:

           # If order_by is missing/unspecified, or references a column already
           # in partition columns (no-op tiebreaker), use monotonically_increasing_id():
           df = df.withColumn("_tiebreak_id", F.monotonically_increasing_id())
           window_spec = Window.partitionBy(*dedup_columns).orderBy(
               F.col("_tiebreak_id").desc()  # if keep == "last"
               # or .asc()                   # if keep == "first"
           )
           df = df.withColumn("_row_num", F.row_number().over(window_spec))
           df = df.filter(F.col("_row_num") == 1).drop("_row_num", "_tiebreak_id")

           # If a valid order_by IS specified that is NOT in partition columns,
           # order by it directly (no _tiebreak_id needed).

    3. Write the final DataFrame to the sink table (use schema_name from plan.sink):
       df.write.format("delta").mode("<write_mode>").saveAsTable("<sink_schema>.<sink_table>")

    4. Add a final cell that prints a success message with the row count:
       print(f"Pipeline complete. {df.count()} rows written to <sink_schema>.<sink_table>.")

    OUTPUT:
    - Return ONLY the Python cell bodies separated by # ---CELL BREAK---
    - No markdown fences, no explanation text, no METADATA/CELL wrappers.
    - The code must be immediately runnable in a Fabric Spark notebook.
    - Do not include any credentials, secrets, or connection strings.
""")

_CELL_BREAK = "# ---CELL BREAK---"


# ---------------------------------------------------------------------------
# Post-processing: wrap LLM output in native Fabric format
# ---------------------------------------------------------------------------
def _meta_block(data: dict) -> list[str]:
    """
    Serialise *data* in the real Fabric notebook META format:

        # META {
        # META   "key": "value",
        # META   ...
        # META }

    Every line of the pretty-printed JSON gets a "# META " prefix so that
    the opening "{" and closing "}" are each on their own paired lines.
    """
    raw_json = json.dumps(data, indent=2)
    return [f"# META {line}" for line in raw_json.splitlines()]


def _wrap_in_fabric_format(
    cell_bodies: list[str],
    workspace_id: str,
    lakehouse_id: str,
    lakehouse_name: str,
) -> str:
    """
    Wraps raw cell body strings in the native Microsoft Fabric notebook .py
    format as exported from the Fabric UI / Git integration:

        # Fabric notebook source

        # METADATA ********************
        # META {
        # META   "kernel_info": { "name": "synapse_pyspark" },
        # META   "dependencies": { "lakehouse": { ... } }
        # META }

        # CELL ********************

        <cell code>

        # METADATA ********************
        # META {
        # META   "language": "python",
        # META   "language_group": "synapse_pyspark"
        # META }

        (repeated for every cell)
    """
    lines: list[str] = []

    # ── File header ──────────────────────────────────────────────────────────
    lines.append("# Fabric notebook source")
    lines.append("")
    lines.append(_META_MARKER)

    notebook_meta = {
        "kernel_info": {
            "name": "synapse_pyspark"
        },
        "dependencies": {
            "lakehouse": {
                "default_lakehouse": lakehouse_id,
                "default_lakehouse_name": lakehouse_name,
                "default_lakehouse_workspace_id": workspace_id,
            }
        }
    }
    lines.extend(_meta_block(notebook_meta))
    lines.append("")

    # ── Code cells ───────────────────────────────────────────────────────────
    cell_meta = {
        "language": "python",
        "language_group": "synapse_pyspark",
    }
    cell_meta_lines = _meta_block(cell_meta)

    for body in cell_bodies:
        body = body.strip()
        if not body:
            continue

        lines.append(_CELL_MARKER)
        lines.append("")
        lines.append(body)
        lines.append("")
        lines.append(_META_MARKER)
        lines.extend(cell_meta_lines)
        lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Code extraction / splitting
# ---------------------------------------------------------------------------
def _extract_python(raw: str) -> str:
    """Strip markdown fences if the LLM wrapped the code in them."""
    match = re.search(r"```(?:python)?\s*\n(.*?)\n\s*```", raw, re.DOTALL)
    if match:
        return match.group(1).strip()
    return raw.strip()


def _split_cells(code: str) -> list[str]:
    """Split LLM output on # ---CELL BREAK--- into individual cell bodies."""
    cells = re.split(r"\n?#\s*---CELL BREAK---\n?", code)
    return [c.strip() for c in cells if c.strip()]


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------
def _validate_notebook(code: str) -> list[str]:
    """Basic sanity checks on the generated notebook code.

    Returns a list of error messages (empty = valid).
    """
    errors: list[str] = []

    if "spark.read" not in code:
        errors.append("Missing spark.read — no source table read found.")

    if ".write" not in code and "saveAsTable" not in code:
        errors.append("Missing .write or saveAsTable — no sink write found.")

    # Check that it compiles as valid Python
    try:
        compile(code, "<generated_notebook>", "exec")
    except SyntaxError as exc:
        errors.append(f"Python syntax error: {exc}")

    # Scan for leaked secrets
    secret_patterns = [
        re.compile(r"password\s*=", re.IGNORECASE),
        re.compile(r"(?:sk-|AQ\.|AIza)[A-Za-z0-9\-._~+/]{20,}"),
        re.compile(r"client[_-]?secret\s*=", re.IGNORECASE),
    ]
    for pattern in secret_patterns:
        if pattern.search(code):
            errors.append(f"Potential secret detected in generated code: {pattern.pattern}")

    return errors


# ---------------------------------------------------------------------------
# LLM interaction
# ---------------------------------------------------------------------------
def generate_notebook(
    plan: dict[str, Any],
    workspace_id: str,
    lakehouse_id: str,
    lakehouse_name: str,
) -> str | None:
    """Call the LLM to generate a PySpark notebook from the ETL plan.

    Returns the full Fabric-formatted .py string on success, None on failure.
    """
    # ── Ensure source schema is set ──────────────────────────────────────────
    source = plan.get("source", {})
    if "schema" not in source and "schema_name" not in source:
        log.warning("Source schema not specified in plan. Defaulting to 'dbo'.")
        source["schema_name"] = "dbo"
        plan["source"] = source
    elif "schema" in source and "schema_name" not in source:
        source["schema_name"] = source["schema"]
        plan["source"] = source

    # ── Ensure sink schema is set ────────────────────────────────────────────
    sink = plan.get("sink", {})
    if "schema" not in sink and "schema_name" not in sink:
        log.warning("Sink schema not specified in plan. Defaulting to 'dbo'.")
        sink["schema_name"] = "dbo"
        plan["sink"] = sink
    elif "schema" in sink and "schema_name" not in sink:
        sink["schema_name"] = sink["schema"]
        plan["sink"] = sink

    plan_json = json.dumps(plan, indent=2)
    user_prompt = textwrap.dedent(f"""\
        Generate PySpark cell bodies for this ETL execution plan.
        Separate cells with exactly one line containing: # ---CELL BREAK---

        ```json
        {plan_json}
        ```

        Follow the system instructions exactly. Return ONLY Python code with cell breaks.
    """)

    messages: list[dict[str, str]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]

    last_raw_output = ""
    llm_provider_used = ""

    for attempt in range(1, MAX_RETRIES + 1):
        log.info("Attempt %d/%d - calling LLM ...", attempt, MAX_RETRIES)

        try:
            raw, llm_provider_used = _call_llm_with_fallback(
                messages,
                temperature=0.1,
                max_tokens=8192,
            )
            log.info("  Received %d chars from LLM (provider: %s).", len(raw), llm_provider_used)
        except Exception as exc:
            log.error("  LLM API call failed: %s", exc)
            if attempt == MAX_RETRIES:
                return None
            continue

        last_raw_output = raw

        # ── Extract raw code (strip markdown fences if present) ──────────────
        raw_code = _extract_python(raw)

        # ── Validate the raw code before wrapping ────────────────────────────
        errors = _validate_notebook(raw_code)
        if errors:
            error_msg = "\n".join(f"  - {e}" for e in errors)
            log.warning("  Validation issues:\n%s", error_msg)
            messages.append({"role": "assistant", "content": raw})
            messages.append(
                {
                    "role": "user",
                    "content": (
                        f"The generated code has issues:\n{error_msg}\n\n"
                        "Fix these and return ONLY the corrected Python code "
                        "with # ---CELL BREAK--- separators. "
                        "No markdown fences, no explanation."
                    ),
                }
            )
            continue

        log.info("  Notebook validated successfully.")

        # ── Split into cells and wrap in Fabric format ───────────────────────
        cells = _split_cells(raw_code)
        if not cells:
            log.warning("  No cells found after splitting on # ---CELL BREAK---")
            if attempt == MAX_RETRIES:
                return None
            continue

        log.info("  Split into %d cell(s).", len(cells))
        notebook_content = _wrap_in_fabric_format(
            cells, workspace_id, lakehouse_id, lakehouse_name
        )
        return notebook_content

    # All retries exhausted
    _write_failure(last_raw_output)
    return None


# ---------------------------------------------------------------------------
# File output
# ---------------------------------------------------------------------------
def _write_success(code: str) -> Path:
    _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = _OUTPUT_DIR / "generated_notebook.py"
    out_path.write_text(code, encoding="utf-8")
    return out_path


def _write_failure(raw: str) -> Path:
    _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = _OUTPUT_DIR / "failed_notebook_raw.txt"
    out_path.write_text(raw, encoding="utf-8")
    log.error("Wrote raw LLM output to %s for debugging.", out_path)
    return out_path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _print_import_instructions(plan: dict[str, Any]) -> None:
    """Print step-by-step manual import instructions for Fabric."""
    source = plan.get("source", {})
    sink = plan.get("sink", {})

    print(textwrap.dedent(f"""\

    ======================================================================
      MANUAL IMPORT INSTRUCTIONS
    ======================================================================

      1. Go to https://app.fabric.microsoft.com
         Open workspace: {source.get("workspace", "<your workspace>")}

      2. Click  + New item  >  Notebook

      3. In the notebook editor:
         - Click the "Edit" toggle to switch to code view
         - Select all default content and delete it
         - Paste the entire contents of:
           output/generated_notebook.py

         NOTE: The Lakehouse binding is embedded in the notebook's own
         METADATA header — you do NOT need to manually attach a Lakehouse.

      4. Review the code cell-by-cell:
         - Each cell has a comment tracing back to the ETL plan step
         - Pay special attention to any deduplicate steps (they drop rows)

      5. Click "Run all" to execute the pipeline

      Source table: {source.get("schema_name", "dbo")}.{source.get("table", "?")}
      Sink table:   {sink.get("schema_name", "dbo")}.{sink.get("table", "?")} ({sink.get("write_mode", "?")})

    ======================================================================
    """))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a PySpark Fabric notebook from a validated ETL plan."
    )
    parser.add_argument(
        "--plan",
        required=True,
        help="Path to the validated ETL plan JSON (e.g. output/etl_plan.json)",
    )
    parser.add_argument(
        "--workspace-id",
        default=os.environ.get("FABRIC_WORKSPACE_ID", ""),
        help="Fabric workspace ID (used for Lakehouse binding in the notebook header)",
    )
    parser.add_argument(
        "--lakehouse-id",
        default=os.environ.get("FABRIC_LAKEHOUSE_ID", ""),
        help="Fabric lakehouse ID (used for Lakehouse binding in the notebook header)",
    )
    parser.add_argument(
        "--lakehouse-name",
        default="",
        help="Fabric lakehouse display name (optional; looked up if not provided)",
    )
    args = parser.parse_args()

    plan_path = Path(args.plan)
    if not plan_path.is_file():
        log.error("Plan file not found: %s", plan_path)
        sys.exit(1)

    plan = json.loads(plan_path.read_text(encoding="utf-8"))

    workspace_id = args.workspace_id
    lakehouse_id = args.lakehouse_id
    lakehouse_name = args.lakehouse_name

    # Try to resolve the lakehouse name if not given
    if lakehouse_id and not lakehouse_name:
        try:
            sys.path.insert(0, str(Path(__file__).parent.parent / "discovery"))
            from lakehouse_manager import list_lakehouses
            lakehouses = list_lakehouses(workspace_id)
            match = next((lh for lh in lakehouses if lh["id"] == lakehouse_id), None)
            lakehouse_name = match["name"] if match else plan.get("source", {}).get("lakehouse", "")
        except Exception as e:
            log.warning("Could not look up lakehouse name: %s. Using plan source name.", e)
            lakehouse_name = plan.get("source", {}).get("lakehouse", "")

    log.info("=== Fabric Artifact Generator ===")
    log.info("Plan:         %s", plan_path)
    log.info("Model:        %s @ %s", LLM_CODE_MODEL, LLM_BASE_URL)
    log.info("Workspace ID: %s", workspace_id or "(not set)")
    log.info("Lakehouse ID: %s", lakehouse_id or "(not set)")
    log.info("Lakehouse:    %s", lakehouse_name or "(not set)")

    code = generate_notebook(plan, workspace_id, lakehouse_id, lakehouse_name)

    if code is None:
        log.error(
            "Failed to generate a valid notebook after %d attempts. "
            "Check output/failed_notebook_raw.txt.",
            MAX_RETRIES,
        )
        sys.exit(1)

    out_path = _write_success(code)

    cell_count = code.count(_CELL_MARKER)
    line_count = len(code.splitlines())

    print(f"\n[OK] Notebook generated successfully!")
    print(f"   Output: {out_path}")
    print(f"   Cells:  {cell_count}")
    print(f"   Lines:  {line_count}")

    _print_import_instructions(plan)


if __name__ == "__main__":
    main()
