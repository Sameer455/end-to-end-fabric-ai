"""
fabric_artifact_generator.py
----------------------------
Reads a validated ETL plan (JSON) and calls the LLM to generate a PySpark
notebook (.py) with Fabric/Databricks-style cell markers.

Usage:
    python generation/fabric_artifact_generator.py --plan output/etl_plan.json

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
from openai import OpenAI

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

_REQUIRED_ENV = ("LLM_BASE_URL", "LLM_API_KEY", "LLM_CODE_MODEL")
_missing = [v for v in _REQUIRED_ENV if not os.getenv(v)]
if _missing:
    raise EnvironmentError(
        f"Missing required environment variable(s): {', '.join(_missing)}. "
        "Add them to your .env file."
    )

LLM_BASE_URL: str = os.environ["LLM_BASE_URL"]
LLM_API_KEY: str = os.environ["LLM_API_KEY"]
LLM_CODE_MODEL: str = os.environ["LLM_CODE_MODEL"]

MAX_RETRIES = 3
_OUTPUT_DIR = Path(__file__).parent.parent / "output"

# ---------------------------------------------------------------------------
# System prompt
# ---------------------------------------------------------------------------
SYSTEM_PROMPT = textwrap.dedent("""\
    You are an expert PySpark / Microsoft Fabric notebook developer.

    You will receive an ETL execution plan as JSON. Your job is to produce a
    complete, runnable PySpark Python file using Fabric / Databricks notebook
    conventions.

    FORMAT RULES:
    1. Use  # COMMAND ----------  as cell separators (Fabric notebook format).
    2. The first cell must contain only imports and setup comments.
    3. Each subsequent cell performs one logical step.
    4. Above every transformation cell, add a comment like:
       # --- Plan step 1: filter  {"condition": "customer_id IS NOT NULL"} ---
       so a human reviewer can trace each code block back to the JSON plan.

    CODE RULES:
    1. Read the source table with:
       df = spark.read.table("<source_table>")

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
           right_df = spark.read.table("<right_table>")
           df = df.join(right_df, on="<key>", how="<join_type>")

       aggregate:
           df = df.groupBy(*group_cols).agg(...)

       deduplicate:
           IMPORTANT - do NOT use dropDuplicates(). Instead, implement with
           Window functions so the ordering is explicit and visible:

           from pyspark.sql.window import Window

           # If order_by is missing/unspecified, or if it references a column
           # that is already in the partition columns (making it a no-op tiebreaker),
           # you MUST use F.monotonically_increasing_id() to ensure deterministic ordering:
           
           df = df.withColumn("_tiebreak_id", F.monotonically_increasing_id())
           window_spec = Window.partitionBy(*dedup_columns).orderBy(
               F.col("_tiebreak_id").desc()  # if keep == "last"
               # or .asc()                   # if keep == "first"
           )
           df = df.withColumn("_row_num", F.row_number().over(window_spec))
           df = df.filter(F.col("_row_num") == 1).drop("_row_num", "_tiebreak_id")
           
           # If a valid order_by is specified that is NOT in the partition columns,
           # order by that column directly as usual (and no need for _tiebreak_id).

    3. Write the final DataFrame to the sink table.
       You must prefix the table with the schema name provided in the plan (e.g. dbo).
       df.write.format("delta").mode("<write_mode>").saveAsTable("<sink_schema>.<sink_table>")

    4. Add a final cell that prints a success message with the row count:
       print(f"Pipeline complete. {df.count()} rows written to <sink_schema>.<sink_table>.")

    OUTPUT:
    - Return ONLY the Python code. No markdown fences, no explanation text.
    - The code must be immediately runnable in a Fabric Spark notebook.
    - Do not include any credentials, secrets, or connection strings.
""")


# ---------------------------------------------------------------------------
# Code extraction
# ---------------------------------------------------------------------------
def _extract_python(raw: str) -> str:
    """Strip markdown fences if the LLM wrapped the code in them."""
    # ```python ... ``` or ``` ... ```
    match = re.search(r"```(?:python)?\s*\n(.*?)\n\s*```", raw, re.DOTALL)
    if match:
        return match.group(1).strip()
    return raw.strip()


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
def generate_notebook(plan: dict[str, Any]) -> str | None:
    """Call the LLM to generate a PySpark notebook from the ETL plan.

    Returns the code string on success, None on failure after MAX_RETRIES.
    """
    client = OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY)
    
    # Ensure sink schema is provided in the plan; default to "dbo" and warn if missing
    sink = plan.get("sink", {})
    if "schema" not in sink and "schema_name" not in sink:
        log.warning("Sink schema not specified in plan. Defaulting to 'dbo'.")
        sink["schema_name"] = "dbo"
        plan["sink"] = sink
    elif "schema" in sink and "schema_name" not in sink:
        # Normalize to schema_name for the LLM prompt consistency
        sink["schema_name"] = sink["schema"]
        plan["sink"] = sink

    plan_json = json.dumps(plan, indent=2)
    user_prompt = textwrap.dedent(f"""\
        Generate a PySpark Fabric notebook (.py) for this ETL execution plan:

        ```json
        {plan_json}
        ```

        Follow the system instructions exactly. Return ONLY Python code.
    """)

    messages: list[dict[str, str]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]

    last_raw_output = ""

    for attempt in range(1, MAX_RETRIES + 1):
        log.info("Attempt %d/%d - calling %s ...", attempt, MAX_RETRIES, LLM_CODE_MODEL)

        try:
            response = client.chat.completions.create(
                model=LLM_CODE_MODEL,
                messages=messages,
                temperature=0.1,
                max_tokens=8192,
            )
        except Exception as exc:
            log.error("  LLM API call failed: %s", exc)
            if attempt == MAX_RETRIES:
                return None
            continue

        raw = response.choices[0].message.content or ""
        last_raw_output = raw
        log.info("  Received %d chars from LLM.", len(raw))

        # -- Extract code ------------------------------------------------
        code = _extract_python(raw)

        # -- Validate ----------------------------------------------------
        errors = _validate_notebook(code)
        if not errors:
            log.info("  Notebook validated successfully.")
            return code

        error_msg = "\n".join(f"  - {e}" for e in errors)
        log.warning("  Validation issues:\n%s", error_msg)

        messages.append({"role": "assistant", "content": raw})
        messages.append(
            {
                "role": "user",
                "content": (
                    f"The generated code has issues:\n{error_msg}\n\n"
                    "Fix these and return ONLY the corrected Python code. "
                    "No markdown fences, no explanation."
                ),
            }
        )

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

      4. Attach the notebook to the correct Lakehouse:
         - In the left sidebar, click "Add Lakehouse"
         - Select "{source.get("lakehouse", "<your lakehouse>")}"
         - This makes spark.read.table() resolve to the right tables

      5. Review the code cell-by-cell:
         - Each cell has a comment tracing back to the ETL plan step
         - Pay special attention to any deduplicate steps (they drop rows)

      6. Click "Run all" to execute the pipeline

      Source table: {source.get("table", "?")}
      Sink table:   {sink.get("table", "?")} ({sink.get("write_mode", "?")})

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
    args = parser.parse_args()

    plan_path = Path(args.plan)
    if not plan_path.is_file():
        log.error("Plan file not found: %s", plan_path)
        sys.exit(1)

    plan = json.loads(plan_path.read_text(encoding="utf-8"))

    log.info("=== Fabric Artifact Generator ===")
    log.info("Plan:  %s", plan_path)
    log.info("Model: %s @ %s", LLM_CODE_MODEL, LLM_BASE_URL)

    code = generate_notebook(plan)

    if code is None:
        log.error(
            "Failed to generate a valid notebook after %d attempts. "
            "Check output/failed_notebook_raw.txt.",
            MAX_RETRIES,
        )
        sys.exit(1)

    out_path = _write_success(code)

    # Count cells
    cell_count = code.count("# COMMAND ----------") + 1
    line_count = len(code.splitlines())

    print(f"\n[OK] Notebook generated successfully!")
    print(f"   Output: {out_path}")
    print(f"   Cells:  {cell_count}")
    print(f"   Lines:  {line_count}")

    _print_import_instructions(plan)


if __name__ == "__main__":
    main()
