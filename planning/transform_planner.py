"""
transform_planner.py
---------------------
Prompt 3 of the AI Fabric pipeline.

For every table in output/pipeline_plan.json that carries a non-blank
``user_intent``, this module:

    1. Asks the LLM to draft a transformation IR — a JSON array of
       ``{"op": ..., ...params}`` steps using an OPEN-ENDED op vocabulary
       (no fixed enum). Any step expressible as a PySpark DataFrame
       transformation is valid; ``custom`` carries a plain-English
       description for Prompt 4 to expand.

    2. Grounds the IR: every column referenced by the IR is diffed against
       the table's ``profiled_schema``. On a mismatch the LLM is re-called
       ONCE with the offending columns and the real column list. If it still
       references unknown columns the table is marked ``NEEDS_REVIEW`` rather
       than guessing.

    3. Routes each table to a Fabric activity_type:
           blank / whitespace intent      -> COPY_DATA
           IR resolves to zero ops        -> COPY_DATA
           IR has >= 1 op                 -> NOTEBOOK
           grounding fails after retry    -> NEEDS_REVIEW

    4. Scans the global ``pipeline_level_intent`` for incremental / watermark
       language and, if found, drafts LOOKUP + SET_VARIABLE entries in
       ``pipeline_level_steps`` against a real control table.

The completed plan (with ``activity_type`` and ``transformation_ir`` on every
table) is written back to output/pipeline_plan.json.

Usage:
    python planning/transform_planner.py
    python planning/transform_planner.py --plan output/pipeline_plan.json
    python planning/transform_planner.py --non-interactive   # never prompt for a control table

Environment variables (loaded from .env via python-dotenv):
    LLM_BASE_URL   - OpenAI-compatible API base URL
    LLM_API_KEY    - API key for the LLM service
    LLM_PLAN_MODEL - Model name to use for planning
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import textwrap
import time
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

LLM_PLAN_MODEL: str = LLM_PRIMARY_MODEL

# Reasoning-capable Gemini models spend part of the token budget "thinking",
# so keep this generous or content comes back empty.
_MAX_TOKENS = 8192

_DEFAULT_PLAN_PATH = Path(__file__).parent.parent / "output" / "pipeline_plan.json"


# ---------------------------------------------------------------------------
# LLM client
# ---------------------------------------------------------------------------
class LLMUnavailableError(RuntimeError):
    """Raised when the LLM endpoint keeps failing transiently after all retries.

    Distinct from a column-mismatch NEEDS_REVIEW: this means the model never
    successfully ran, so any fallback is an API-outage default, not a decision.
    """


# Backoff schedule for transient failures: retry 3 times waiting 1s, 2s, 4s.
_RETRY_BACKOFFS = (1, 2, 4)


def _client(base_url: str, api_key: str) -> OpenAI:
    # max_retries=0 so our own backoff loop is the single source of retries.
    return OpenAI(base_url=base_url, api_key=api_key, max_retries=0)


def _is_transient(exc: Exception) -> bool:
    """True for retryable API failures (503/429/5xx, timeouts, dropped conns)."""
    if isinstance(exc, (APIConnectionError, APITimeoutError, RateLimitError, InternalServerError)):
        return True
    status = getattr(exc, "status_code", None)
    return status in {408, 409, 429, 500, 502, 503, 504}


def _call_llm(messages: list[dict[str, str]], *, temperature: float = 0.2) -> tuple[str, str]:
    """Call the LLM with primary/fallback pattern, retrying transient errors.

    Retries PRIMARY up to len(_RETRY_BACKOFFS) times (1s, 2s, 4s) on transient
    HTTP errors. If all primary retries fail, tries FALLBACK once. Non-transient
    errors propagate immediately. If both providers fail, raises
    LLMUnavailableError.

    Returns:
        tuple[str, str]: (response_content, provider_used)
            where provider_used is "primary" or "fallback"
    """
    # Try primary provider with retries
    last_exc: Exception | None = None
    for attempt in range(len(_RETRY_BACKOFFS) + 1):
        try:
            client = _client(LLM_PRIMARY_BASE_URL, LLM_PRIMARY_API_KEY)
            resp = client.chat.completions.create(
                model=LLM_PRIMARY_MODEL,
                messages=messages,
                temperature=temperature,
                max_tokens=_MAX_TOKENS,
            )
            return resp.choices[0].message.content or "", "primary"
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

    # Try fallback provider once
    try:
        client = _client(LLM_FALLBACK_BASE_URL, LLM_FALLBACK_API_KEY)
        resp = client.chat.completions.create(
            model=LLM_FALLBACK_MODEL,
            messages=messages,
            temperature=temperature,
            max_tokens=_MAX_TOKENS,
        )
        log.info("Fallback LLM succeeded.")
        return resp.choices[0].message.content or "", "fallback"
    except Exception as fallback_exc:
        log.error(
            "Fallback LLM also failed (%s). Both providers unavailable.",
            type(fallback_exc).__name__,
        )
        raise LLMUnavailableError(
            f"Both LLM providers failed. Primary: {type(last_exc).__name__}, "
            f"Fallback: {type(fallback_exc).__name__}"
        ) from fallback_exc


# ---------------------------------------------------------------------------
# JSON extraction
# ---------------------------------------------------------------------------
def _extract_json_array(raw: str) -> str:
    """Strip markdown fences / prose and return the outermost JSON array text."""
    fenced = re.search(r"```(?:json)?\s*\n?(.*?)\n?\s*```", raw, re.DOTALL)
    if fenced:
        raw = fenced.group(1).strip()
    first = raw.find("[")
    last = raw.rfind("]")
    if first != -1 and last != -1 and last > first:
        return raw[first : last + 1]
    return raw.strip()


def _parse_ir(raw: str) -> list[dict[str, Any]] | None:
    """Parse the LLM output into a list of op dicts, or None if unparseable."""
    try:
        data = json.loads(_extract_json_array(raw))
    except json.JSONDecodeError:
        return None
    if not isinstance(data, list):
        return None
    # Keep only well-formed op dicts.
    ir: list[dict[str, Any]] = []
    for item in data:
        if isinstance(item, dict) and "op" in item:
            ir.append(item)
    return ir


# ---------------------------------------------------------------------------
# Prompt construction
# ---------------------------------------------------------------------------
_SYSTEM_PROMPT = textwrap.dedent("""\
    You are a data-transformation planner for Microsoft Fabric / PySpark.

    You receive one source table's schema and a plain-English instruction
    describing what should happen to that table. Produce a transformation IR:
    a JSON array of ordered step objects. Each object MUST have an "op" key
    plus whatever parameter keys that op needs.

    The op vocabulary is OPEN-ENDED. Use whatever verb best expresses the step
    as a PySpark DataFrame transformation. Common ops (not an exhaustive list):

      {"op": "filter", "condition": "<SQL-like boolean expr>"}
      {"op": "drop_null", "columns": ["col", ...]}
      {"op": "rename", "from": "old", "to": "new"}
      {"op": "cast", "column": "col", "to_type": "date|int|double|string|boolean", "format": "<optional>"}
      {"op": "dedupe", "subset": ["col", ...], "keep": "first|last", "order_by": "col"}
      {"op": "groupby_agg", "group_by": ["col"], "aggs": {"col": "sum|avg|count|min|max"}}
      {"op": "join", "right_table": "schema.table", "on": ["key"], "how": "inner|left|right|full"}
      {"op": "custom", "description": "<plain English for a later code-gen step>", "columns": ["col", ...]}

    HARD RULES:
    1. Reference ONLY column names that appear in the provided schema. Never
       invent columns. Columns you CREATE (e.g. the "to" side of a rename, or
       a new column in a custom op) may be new.
    2. If the instruction implies nothing to change, return an empty array [].
    3. For "custom", put the human description in "description" and list any
       existing columns it touches under "columns" so they can be validated.
    4. Respond with ONLY the JSON array. No markdown fences, no commentary.
""")


def _schema_block(profiled_schema: list[dict[str, Any]]) -> str:
    """Render the profiled schema verbatim for the prompt."""
    return json.dumps(profiled_schema, indent=2)


def _build_ir_messages(
    profiled_schema: list[dict[str, Any]],
    user_intent: str,
    *,
    parse_error: bool = False,
    mismatch: tuple[list[str], list[str]] | None = None,
) -> list[dict[str, str]]:
    user_parts = [
        "## Source table schema (verbatim)\n",
        _schema_block(profiled_schema),
        "\n\n## Instruction\n",
        user_intent.strip(),
        "\n\nProduce the transformation IR now. Respond with ONLY the JSON array.",
    ]

    if parse_error:
        user_parts.append(
            "\n\nYour previous response was not valid JSON. Respond with ONLY a "
            "valid JSON array of op objects — no markdown fences, no prose."
        )

    if mismatch is not None:
        missing, actual = mismatch
        user_parts.append(
            "\n\nGROUNDING ERROR — your previous IR referenced columns that do "
            f"not exist: {missing}. The ONLY columns available in this table are: "
            f"{actual}. Rewrite the IR using only these columns (columns you "
            "newly create via rename/custom are allowed). Respond with ONLY the "
            "corrected JSON array."
        )

    return [
        {"role": "system", "content": _SYSTEM_PROMPT},
        {"role": "user", "content": "".join(user_parts)},
    ]


# ---------------------------------------------------------------------------
# Column grounding
# ---------------------------------------------------------------------------
# Structured param keys whose values are EXISTING column references.
_COLUMN_KEYS = frozenset({
    "column", "col", "columns", "cols", "on", "keys", "key", "subset",
    "group_by", "groupby", "by", "partition_by", "order_by", "sort_by",
    "left_on", "right_on", "using",
})

# Param keys whose values are NEWLY created column names (not validated).
_PRODUCED_KEYS = frozenset({
    "to", "new_name", "new_column", "newcolumn", "alias", "as", "output",
    "target", "new",
})

# Free-text expression keys — tokenize identifiers out of them.
_EXPR_KEYS = frozenset({
    "condition", "where", "expr", "expression", "filter", "predicate", "sql",
})

# Keys that never carry column names (types, funcs, modes, free text, etc.).
_SKIP_KEYS = frozenset({
    "op", "description", "desc", "text", "note", "how", "join_type", "method",
    "type", "keep", "mode", "format", "to_type", "dtype", "datatype",
    "right_table", "table", "schema",
})

# Dict-valued keys that map OLD column -> NEW column.
_RENAME_MAP_KEYS = frozenset({"mapping", "renames", "rename_map"})
# Dict-valued keys that map EXISTING column -> aggregation function.
_AGG_MAP_KEYS = frozenset({"aggs", "aggregations", "agg_map", "agg"})

# Identifiers that appear in expressions but are not columns.
_EXPR_STOPWORDS = frozenset({
    "and", "or", "not", "null", "is", "in", "like", "between", "true", "false",
    "case", "when", "then", "else", "end", "cast", "as", "distinct",
    # common Spark SQL functions
    "to_date", "to_timestamp", "date", "year", "month", "day", "trim", "lower",
    "upper", "substr", "substring", "coalesce", "concat", "length", "abs",
    "round", "floor", "ceil", "current_date", "current_timestamp",
})


def _collect_strings(value: Any, out: set[str]) -> None:
    if isinstance(value, str):
        if value.strip():
            out.add(value.strip())
    elif isinstance(value, (list, tuple)):
        for v in value:
            _collect_strings(v, out)


def _identifiers_from_expr(text: Any) -> set[str]:
    if not isinstance(text, str):
        return set()
    # Drop quoted string literals so their contents aren't read as columns.
    stripped = re.sub(r"'[^']*'", " ", text)
    stripped = re.sub(r'"[^"]*"', " ", stripped)
    tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", stripped)
    return {
        t for t in tokens
        if t.lower() not in _EXPR_STOPWORDS and not t.isdigit()
    }


def _op_columns(op: dict[str, Any]) -> tuple[set[str], set[str]]:
    """Return (referenced_existing_columns, produced_new_columns) for one op."""
    referenced: set[str] = set()
    produced: set[str] = set()

    for key, val in op.items():
        kl = key.lower()

        if kl in _RENAME_MAP_KEYS and isinstance(val, dict):
            referenced.update(str(k).strip() for k in val.keys())
            produced.update(str(v).strip() for v in val.values())
            continue
        if kl in _AGG_MAP_KEYS and isinstance(val, dict):
            referenced.update(str(k).strip() for k in val.keys())
            continue
        # rename via {"columns": {"old": "new"}}
        if kl in ("columns", "cols") and isinstance(val, dict):
            referenced.update(str(k).strip() for k in val.keys())
            produced.update(str(v).strip() for v in val.values())
            continue

        if kl in _SKIP_KEYS:
            continue
        if kl in _PRODUCED_KEYS:
            _collect_strings(val, produced)
            continue
        if kl in _COLUMN_KEYS:
            _collect_strings(val, referenced)
            continue
        if kl in _EXPR_KEYS:
            referenced |= _identifiers_from_expr(val)
            continue
        # Unknown key: ignore. Being conservative avoids false NEEDS_REVIEW.

    return referenced, produced


def ground_ir(
    ir: list[dict[str, Any]],
    profiled_schema: list[dict[str, Any]],
) -> list[str]:
    """Return the ordered list of referenced columns that are not in the schema.

    Columns produced by an earlier op (renames, custom outputs) become valid
    for later ops. Matching is case-insensitive.
    """
    known_lower = {str(c["name"]).lower() for c in profiled_schema}
    missing: list[str] = []

    for op in ir:
        referenced, produced = _op_columns(op)
        for col in referenced:
            if col.lower() not in known_lower and col not in missing:
                missing.append(col)
        known_lower |= {p.lower() for p in produced}

    return missing


# ---------------------------------------------------------------------------
# Per-table planning
# ---------------------------------------------------------------------------
def route_activity(user_intent: str, ir: list[dict[str, Any]]) -> str:
    if not user_intent.strip():
        return "COPY_DATA"
    if len(ir) == 0:
        return "COPY_DATA"
    return "NOTEBOOK"


def plan_table_ir(
    table: dict[str, Any],
) -> tuple[list[dict[str, Any]], str, str | None, str | None]:
    """Plan one table.

    Returns (transformation_ir, activity_type, review_note, api_failure_reason):
        review_note        set when the LLM RAN and flagged a real problem
                           (unparseable output or column mismatch) -> activity
                           NEEDS_REVIEW.
        api_failure_reason set when the LLM never ran (endpoint down after
                           retries) -> a deterministic COPY_DATA default plus a
                           distinct needs_review flag on the table.
    """
    schema = table.get("profiled_schema", [])
    intent = (table.get("user_intent") or "").strip()
    label = f"{table.get('source_schema')}.{table.get('source_table')}"

    if not intent:
        log.info("  %s: blank intent -> COPY_DATA", label)
        return [], "COPY_DATA", None, None

    try:
        # ── Attempt 1 ────────────────────────────────────────────────────
        log.info("  %s: requesting IR from LLM ...", label)
        raw, provider = _call_llm(_build_ir_messages(schema, intent))
        log.info("  %s: received IR from %s provider", label, provider)
        ir = _parse_ir(raw)

        if ir is None:
            log.warning("  %s: IR not parseable, retrying once ...", label)
            raw, provider = _call_llm(_build_ir_messages(schema, intent, parse_error=True))
            log.info("  %s: retry received from %s provider", label, provider)
            ir = _parse_ir(raw)
            if ir is None:
                return [], "NEEDS_REVIEW", "LLM did not return parseable IR JSON.", None

        # ── Grounding check + one retry ──────────────────────────────────
        missing = ground_ir(ir, schema)
        if missing:
            actual = [str(c["name"]) for c in schema]
            log.warning("  %s: unknown columns %s, re-grounding ...", label, missing)
            raw, provider = _call_llm(
                _build_ir_messages(schema, intent, mismatch=(missing, actual))
            )
            log.info("  %s: grounding retry received from %s provider", label, provider)
            ir2 = _parse_ir(raw)
            if ir2 is None:
                return ir, "NEEDS_REVIEW", (
                    f"Grounding retry returned unparseable JSON; unknown columns: {missing}"
                ), None
            missing2 = ground_ir(ir2, schema)
            if missing2:
                return ir2, "NEEDS_REVIEW", (
                    f"Columns not found in schema after retry: {missing2}"
                ), None
            ir = ir2

        activity = route_activity(intent, ir)
        log.info("  %s: %d op(s) -> %s", label, len(ir), activity)
        return ir, activity, None, None

    except LLMUnavailableError as exc:
        log.warning(
            "  %s: LLM UNAVAILABLE after retries (both providers failed: %s) — "
            "this table was NOT planned by the model. Falling back to COPY_DATA "
            "(copy as-is) and flagging needs_review "
            "(reason: llm_api_unavailable_both_providers_failed).",
            label, exc,
        )
        return [], "COPY_DATA", None, "llm_api_unavailable_both_providers_failed"


# ---------------------------------------------------------------------------
# Pipeline-level incremental detection
# ---------------------------------------------------------------------------
_INCREMENTAL_KEYWORDS = (
    "incremental", "watermark", "only new", "new rows", "only load rows newer",
    "newer than", "since last", "last run", "delta load", "changed since",
    "cdc", "conditional",
)

# Table-name hints that suggest a control / watermark table.
_CONTROL_NAME_HINTS = ("control", "watermark", "highwater", "high_water",
                       "meta", "audit", "state", "checkpoint", "load_log")

# Column-name hints that suggest a watermark column.
_WATERMARK_COL_HINTS = ("watermark", "last_load", "last_run", "loaded_at",
                        "updated_at", "modified", "load_date", "run_date")


def _guess_control_table(tables: list[dict[str, Any]]) -> str | None:
    """Best-effort: find a plausible control/watermark table among the plan tables."""
    # 1. Table name looks like a control table.
    for t in tables:
        name = str(t.get("source_table", "")).lower()
        if any(h in name for h in _CONTROL_NAME_HINTS):
            return _qualified(t)
    # 2. Table has a watermark-ish column.
    for t in tables:
        for c in t.get("profiled_schema", []):
            if any(h in str(c["name"]).lower() for h in _WATERMARK_COL_HINTS):
                return _qualified(t)
    return None


def _qualified(table: dict[str, Any]) -> str:
    schema = table.get("source_schema")
    name = table.get("source_table")
    return f"{schema}.{name}" if schema else str(name)


_INCREMENTAL_SYSTEM_PROMPT = textwrap.dedent("""\
    You design Microsoft Fabric Data Pipeline control flow for incremental loads.

    Given a control/watermark table and the user's pipeline-level instruction,
    produce TWO activities as a JSON array, in order:

      1. {"activity_type": "LOOKUP", "name": "<PascalCase>",
          "source_table": "<schema.table>",
          "query": "<a single SELECT that reads the current watermark value>"}

      2. {"activity_type": "SET_VARIABLE", "name": "<PascalCase>",
          "variable": "<variable_name>",
          "value": "<a Fabric pipeline expression referencing the Lookup output,
                     e.g. @activity('<LookupName>').output.firstRow.<column>>"}

    RULES:
    - The Lookup query MUST read from the given control table.
    - The Set Variable value MUST reference the Lookup activity by the exact
      name you gave it.
    - Respond with ONLY the JSON array. No prose, no markdown fences.
""")


def _draft_incremental_steps(
    global_intent: str,
    control_table: str,
) -> list[dict[str, Any]]:
    user = (
        f"## Control table\n{control_table}\n\n"
        f"## Pipeline-level instruction\n{global_intent.strip()}\n\n"
        "Produce the LOOKUP + SET_VARIABLE JSON array now."
    )
    api_failed = False
    data = None
    provider_used = ""
    try:
        raw, provider_used = _call_llm([
            {"role": "system", "content": _INCREMENTAL_SYSTEM_PROMPT},
            {"role": "user", "content": user},
        ])
        log.info("Incremental draft received from %s provider", provider_used)
        data = json.loads(_extract_json_array(raw))
    except LLMUnavailableError as exc:
        api_failed = True
        log.warning(
            "Incremental draft: LLM UNAVAILABLE after retries (both providers failed: %s). "
            "Using deterministic template and flagging needs_review "
            "(reason: llm_api_unavailable_both_providers_failed).",
            exc,
        )
    except Exception as exc:
        log.warning(
            "Incremental draft: LLM returned unusable output (%s); using template.",
            type(exc).__name__,
        )
    if isinstance(data, list) and data:
        return [d for d in data if isinstance(d, dict)]

    # Fallback: deterministic template so we never emit a broken/empty step set.
    steps = [
        {
            "activity_type": "LOOKUP",
            "name": "GetWatermark",
            "source_table": control_table,
            "query": f"SELECT MAX(watermark) AS watermark FROM {control_table}",
        },
        {
            "activity_type": "SET_VARIABLE",
            "name": "SetWatermark",
            "variable": "watermark",
            "value": "@activity('GetWatermark').output.firstRow.watermark",
        },
    ]
    # Distinct flag: template used because the API was down, not a model decision.
    if api_failed:
        for step in steps:
            step["needs_review"] = True
            step["needs_review_reason"] = "llm_api_unavailable"
    return steps


def detect_pipeline_level_steps(
    global_intent: str,
    tables: list[dict[str, Any]],
    *,
    interactive: bool = True,
) -> list[dict[str, Any]]:
    text = (global_intent or "").lower()
    if not any(k in text for k in _INCREMENTAL_KEYWORDS):
        return []

    log.info("Incremental/watermark language detected in pipeline-level intent.")
    control = _guess_control_table(tables)

    if control is None and interactive:
        print(
            "\nIncremental load requested, but no obvious control/watermark table "
            "was found in the selected tables."
        )
        ans = input(
            "Which table holds the watermark? (schema.table, blank to skip): "
        ).strip()
        control = ans or None

    if not control:
        log.warning(
            "No control table available — skipping incremental pipeline steps. "
            "Add a control table and re-run to enable them."
        )
        return []

    log.info("Drafting LOOKUP + SET_VARIABLE against control table '%s'.", control)
    return _draft_incremental_steps(global_intent, control)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def run(plan_path: Path, *, interactive: bool = True) -> dict[str, Any]:
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    tables = plan.get("tables", [])

    log.info("Planning %d table(s) ...", len(tables))
    for table in tables:
        ir, activity, note, api_failure = plan_table_ir(table)
        table["transformation_ir"] = ir
        table["activity_type"] = activity

        # review_note: LLM ran and flagged a real problem (column mismatch etc.)
        if note:
            table["review_note"] = note
        elif "review_note" in table:
            del table["review_note"]

        # needs_review flag: distinct API-outage case — the LLM never ran.
        if api_failure:
            table["needs_review"] = True
            table["needs_review_reason"] = api_failure
        else:
            table.pop("needs_review", None)
            table.pop("needs_review_reason", None)

    plan["pipeline_level_steps"] = detect_pipeline_level_steps(
        plan.get("pipeline_level_intent", ""),
        tables,
        interactive=interactive,
    )

    plan_path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
    log.info("Wrote updated plan -> %s", plan_path)
    return plan


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fill activity_type and transformation_ir in pipeline_plan.json."
    )
    parser.add_argument(
        "--plan",
        default=str(_DEFAULT_PLAN_PATH),
        help="Path to pipeline_plan.json (default: output/pipeline_plan.json)",
    )
    parser.add_argument(
        "--non-interactive",
        action="store_true",
        help="Never prompt for a control table; skip incremental steps if none found.",
    )
    args = parser.parse_args()

    plan_path = Path(args.plan)
    if not plan_path.is_file():
        log.error("Plan file not found: %s", plan_path)
        sys.exit(1)

    plan = run(plan_path, interactive=not args.non_interactive)
    print(json.dumps(plan, indent=2))


if __name__ == "__main__":
    main()
