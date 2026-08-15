"""
plan_generator.py
-----------------
Reads a pipeline spec (.md) and a source profile (.md), sends both to an LLM
(via the OpenAI-compatible API — Gemini, OpenAI, Ollama, etc.), and produces
a validated ETL plan as JSON.

Usage:
    python generation/plan_generator.py \
        --spec  specs/example_customers_pipeline.md \
        --profile output/sample_source_profile.md

Environment variables (loaded from .env via python-dotenv):
    LLM_BASE_URL   – OpenAI-compatible API base URL
    LLM_API_KEY    – API key for the LLM service
    LLM_PLAN_MODEL – Model name to use for plan generation

Outputs:
    output/etl_plan.json        – validated ETL plan (on success)
    output/failed_plan_raw.txt  – raw LLM output   (on repeated failure)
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
from typing import Any, Literal

from dotenv import load_dotenv
from openai import (
    OpenAI,
    APIConnectionError,
    APITimeoutError,
    InternalServerError,
    RateLimitError,
)
from pydantic import BaseModel, Field, field_validator, model_validator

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

LLM_PLAN_MODEL: str = LLM_PRIMARY_MODEL
MAX_RETRIES = 3
_RETRY_BACKOFFS = (1, 2, 4)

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
    temperature: float = 0.2,
    max_tokens: int = 4096,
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

# ---------------------------------------------------------------------------
# Allowed transformation primitives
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

# ---------------------------------------------------------------------------
# Pydantic models — strict schema the LLM must conform to
# ---------------------------------------------------------------------------


class SourceModel(BaseModel):
    workspace: str = Field(..., description="Fabric workspace name")
    lakehouse: str = Field(..., description="Lakehouse name")
    schema_name: str = Field(default="dbo", alias="schema", description="Source schema name, defaults to 'dbo'")
    table: str = Field(..., description="Source table name")


class SinkModel(BaseModel):
    schema_name: str = Field(default="dbo", alias="schema", description="Target schema name, defaults to 'dbo'")
    table: str = Field(..., description="Destination table name")
    write_mode: Literal["overwrite", "append"] = Field(
        ..., description="Write mode: overwrite or append"
    )


class TransformationModel(BaseModel):
    type: str = Field(..., description="Transformation primitive name")
    params: dict[str, Any] = Field(
        default_factory=dict,
        description="Parameters for this transformation",
    )

    @field_validator("type")
    @classmethod
    def validate_type(cls, v: str) -> str:
        if v not in ALLOWED_TRANSFORMATIONS:
            raise ValueError(
                f"Unknown transformation type '{v}'. "
                f"Allowed: {sorted(ALLOWED_TRANSFORMATIONS)}"
            )
        return v


class QualityCheckModel(BaseModel):
    rule: str = Field(..., description="Quality rule name (e.g. not_null, unique, row_count)")
    column: str | None = Field(None, description="Target column, if applicable")
    params: dict[str, Any] = Field(
        default_factory=dict,
        description="Rule parameters (min, max, values, etc.)",
    )
    severity: Literal["error", "warn"] = Field(
        "error", description="error = abort, warn = log only"
    )


class ETLPlan(BaseModel):
    source: SourceModel
    sink: SinkModel
    transformations: list[TransformationModel] = Field(
        ..., min_length=1, description="Ordered list of transformation steps"
    )
    schedule: str = Field(
        ..., description="Cron expression or keyword (daily, hourly, one-time)"
    )
    quality_checks: list[QualityCheckModel] = Field(
        default_factory=list,
        description="Post-load data quality validations",
    )

    @model_validator(mode="after")
    def check_transformations_not_empty(self) -> "ETLPlan":
        unsupported = [
            t.type for t in self.transformations if t.type not in ALLOWED_TRANSFORMATIONS
        ]
        if unsupported:
            raise ValueError(
                f"Unsupported transformation(s): {unsupported}. "
                f"Only these primitives are allowed: {sorted(ALLOWED_TRANSFORMATIONS)}"
            )
        return self


# ---------------------------------------------------------------------------
# System prompt
# ---------------------------------------------------------------------------
SYSTEM_PROMPT = textwrap.dedent("""\
    You are an expert Microsoft Fabric pipeline architect. Your job is to
    convert a human-written ETL pipeline specification into a precise,
    machine-readable JSON execution plan.

    CONSTRAINTS — you MUST follow these strictly:

    1. You may ONLY use these transformation primitives:
       filter, select_columns, rename_column, cast_type, trim_whitespace,
       join, aggregate, deduplicate

       If the spec describes a transformation that does not map to one of
       these, you must REJECT it by omitting it and adding a note in the
       "quality_checks" section with rule="unsupported_transform_warning"
       explaining what was skipped and why.

    2. Your entire response must be a single valid JSON object — no markdown
       fences, no commentary, no text before or after the JSON.

    3. The JSON must match this exact schema:
       {
         "source": {
           "workspace": "<string>",
           "lakehouse": "<string>",
           "table": "<string>"
         },
         "sink": {
           "table": "<string>",
           "write_mode": "overwrite" | "append"
         },
         "transformations": [
           {
             "type": "<one of the 8 allowed primitives>",
             "params": { ... }
           }
         ],
         "schedule": "<cron expression or keyword>",
         "quality_checks": [
           {
             "rule": "<string>",
             "column": "<string or null>",
             "params": { ... },
             "severity": "error" | "warn"
           }
         ]
       }

    4. For each transformation, populate "params" with relevant details:
       - filter:          {"condition": "<SQL-like boolean expression>"}
       - select_columns:  {"columns": ["col1", "col2"]}
       - rename_column:   {"from": "old_name", "to": "new_name"}
       - cast_type:       {"column": "col", "to_type": "date|int|float|string|boolean", "format": "optional"}
       - trim_whitespace: {"column": "col"}
       - join:            {"right_table": "tbl", "on": "key", "how": "inner|left|right|full"}
       - aggregate:       {"group_by": ["col"], "aggs": {"col": "sum|count|avg|min|max"}}
       - deduplicate:     {"columns": ["col"], "keep": "first|last", "order_by": "col"}

    5. Use the source profile data to validate that column names referenced in
       transformations actually exist in the source table.

    Respond with ONLY the JSON object. Nothing else.
""")


# ---------------------------------------------------------------------------
# LLM interaction
# ---------------------------------------------------------------------------
def _build_user_prompt(spec_text: str, profile_text: str) -> str:
    return textwrap.dedent(f"""\
        ## Pipeline Specification

        {spec_text}

        ---

        ## Source Profile (schema & sample data)

        {profile_text}

        ---

        Now produce the JSON execution plan following the schema and constraints
        described in your system instructions. Respond with ONLY valid JSON.
    """)


def _extract_json(raw: str) -> str:
    """Strip markdown code fences or leading/trailing text around a JSON blob."""
    # Try to find ```json ... ``` blocks first
    match = re.search(r"```(?:json)?\s*\n?(.*?)\n?\s*```", raw, re.DOTALL)
    if match:
        return match.group(1).strip()

    # Try to find the outermost { ... }
    first_brace = raw.find("{")
    last_brace = raw.rfind("}")
    if first_brace != -1 and last_brace != -1 and last_brace > first_brace:
        return raw[first_brace : last_brace + 1]

    return raw.strip()


def generate_plan(
    spec_path: str,
    profile_path: str,
) -> ETLPlan | None:
    """Call the LLM up to MAX_RETRIES times and return a validated ETLPlan."""

    spec_text = Path(spec_path).read_text(encoding="utf-8")
    profile_text = Path(profile_path).read_text(encoding="utf-8")

    user_prompt = _build_user_prompt(spec_text, profile_text)
    messages: list[dict[str, str]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]

    last_raw_output = ""
    llm_provider_used = ""

    for attempt in range(1, MAX_RETRIES + 1):
        log.info("Attempt %d/%d — calling LLM …", attempt, MAX_RETRIES)

        try:
            raw, llm_provider_used = _call_llm_with_fallback(
                messages,
                temperature=0.2,
                max_tokens=4096,
            )
            log.info("  Received %d chars from LLM (provider: %s).", len(raw), llm_provider_used)
        except Exception as exc:
            log.error("  LLM API call failed: %s", exc)
            if attempt == MAX_RETRIES:
                return None
            continue

        last_raw_output = raw

        # ── Extract and parse JSON ──────────────────────────────────────
        json_str = _extract_json(raw)
        try:
            data = json.loads(json_str)
        except json.JSONDecodeError as exc:
            error_msg = f"JSON parse error: {exc}"
            log.warning("  %s", error_msg)
            messages.append({"role": "assistant", "content": raw})
            messages.append(
                {
                    "role": "user",
                    "content": (
                        f"Your response was not valid JSON. Error: {error_msg}\n\n"
                        "Please respond with ONLY a valid JSON object matching the "
                        "schema — no markdown fences, no commentary."
                    ),
                }
            )
            continue

        # ── Validate with Pydantic ──────────────────────────────────────
        try:
            plan = ETLPlan.model_validate(data)
            log.info("  ✓ Plan validated successfully.")
            return plan
        except Exception as exc:
            error_msg = str(exc)
            log.warning("  Pydantic validation failed:\n    %s", error_msg[:500])
            messages.append({"role": "assistant", "content": raw})
            messages.append(
                {
                    "role": "user",
                    "content": (
                        f"Your JSON was parseable but failed schema validation:\n"
                        f"{error_msg}\n\n"
                        "Fix the issues and respond with ONLY the corrected JSON object. "
                        "Remember: transformation types must be one of: "
                        f"{sorted(ALLOWED_TRANSFORMATIONS)}"
                    ),
                }
            )
            continue

    # All retries exhausted — write raw output for debugging
    _write_failure(last_raw_output)
    return None


# ---------------------------------------------------------------------------
# File output
# ---------------------------------------------------------------------------
_OUTPUT_DIR = Path(__file__).parent.parent / "output"


def _write_success(plan: ETLPlan) -> Path:
    _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = _OUTPUT_DIR / "etl_plan.json"
    out_path.write_text(
        plan.model_dump_json(indent=2),
        encoding="utf-8",
    )
    return out_path


def _write_failure(raw: str) -> Path:
    _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = _OUTPUT_DIR / "failed_plan_raw.txt"
    out_path.write_text(raw, encoding="utf-8")
    log.error("Wrote raw LLM output to %s for debugging.", out_path)
    return out_path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a validated ETL execution plan from a pipeline spec."
    )
    parser.add_argument(
        "--spec",
        required=True,
        help="Path to the pipeline spec Markdown file (e.g. specs/example_customers_pipeline.md)",
    )
    parser.add_argument(
        "--profile",
        required=True,
        help="Path to the source profile Markdown file (e.g. output/sample_source_profile.md)",
    )
    args = parser.parse_args()

    # Validate inputs exist
    for label, path in [("Spec", args.spec), ("Profile", args.profile)]:
        if not Path(path).is_file():
            log.error("%s file not found: %s", label, path)
            sys.exit(1)

    log.info("=== ETL Plan Generator ===")
    log.info("Spec:    %s", args.spec)
    log.info("Profile: %s", args.profile)
    log.info("Model:   %s @ %s", LLM_PLAN_MODEL, LLM_BASE_URL)

    plan = generate_plan(args.spec, args.profile)

    if plan is None:
        log.error(
            "Failed to generate a valid plan after %d attempts. "
            "Check output/failed_plan_raw.txt for the raw LLM response.",
            MAX_RETRIES,
        )
        sys.exit(1)

    out_path = _write_success(plan)

    print(f"\n[OK] ETL plan generated successfully!")
    print(f"   Output: {out_path}")
    print(f"   Source: {plan.source.lakehouse}.{plan.source.table}")
    print(f"   Sink:   {plan.sink.table} ({plan.sink.write_mode})")
    print(f"   Transformations: {len(plan.transformations)}")
    for i, t in enumerate(plan.transformations, 1):
        print(f"     {i}. {t.type}: {t.params}")
    print(f"   Quality checks: {len(plan.quality_checks)}")
    print(f"   Schedule: {plan.schedule}")


if __name__ == "__main__":
    main()
