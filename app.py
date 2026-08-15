import json
import os
import sys
from pathlib import Path

import streamlit as st
from dotenv import load_dotenv

# Ensure all project subdirs are on sys.path (discovery already first for lakehouse_manager).
_BASE_DIR = Path(__file__).parent
for _sub in ("discovery", "generation", "planning", "validation"):
    _p = str(_BASE_DIR / _sub)
    if _p not in sys.path:
        sys.path.insert(0, _p)

load_dotenv()
WORKSPACE_ID = os.environ.get("FABRIC_WORKSPACE_ID")

from lakehouse_manager import list_lakehouses, create_lakehouse
from onelake_reader import list_all_tables_with_preview

st.set_page_config(layout="wide", page_title="AI Pipeline Builder — Fabric")
st.title("AI Pipeline Builder — Fabric")

if not WORKSPACE_ID:
    st.error("FABRIC_WORKSPACE_ID not set in environment.")
    st.stop()

_OUTPUT_DIR = Path(__file__).parent / "output"


def _display_name(p: dict) -> str:
    return f"{p['schema_name']}.{p['table_name']}" if p["schema_name"] else p["table_name"]


@st.cache_data(ttl=60)
def cached_list_lakehouses():
    return list_lakehouses(WORKSPACE_ID)


@st.cache_data(ttl=120)
def cached_profile_all(lakehouse_id: str):
    return list_all_tables_with_preview(WORKSPACE_ID, lakehouse_id)


lakehouses = []
try:
    lakehouses = cached_list_lakehouses()
except Exception as e:
    st.error(f"Failed to load lakehouses: {e}")

lh_names = [lh["name"] for lh in lakehouses]
lh_by_name = {lh["name"]: lh["id"] for lh in lakehouses}

# ── Lakehouse selectors ────────────────────────────────────────────────────
col1, col2 = st.columns(2)

with col1:
    st.header("Source")
    selected_source_lh_name = st.selectbox(
        "Source Lakehouse", options=lh_names, index=None, key="src_lh"
    )

with col2:
    st.header("Sink")
    sink_options = ["+ Create New Lakehouse"] + lh_names
    selected_sink_lh_name = st.selectbox(
        "Sink Lakehouse", options=sink_options, index=None, key="snk_lh"
    )

    if selected_sink_lh_name == "+ Create New Lakehouse":
        new_lh_name = st.text_input("New Lakehouse Name")
        if st.button("Create"):
            with st.spinner("Creating Lakehouse..."):
                try:
                    create_lakehouse(WORKSPACE_ID, new_lh_name)
                    st.success(f"Lakehouse '{new_lh_name}' created!")
                    cached_list_lakehouses.clear()
                    st.session_state["snk_lh"] = new_lh_name
                    st.rerun()
                except Exception as e:
                    st.error(f"Failed to create lakehouse: {e}")

st.divider()

# Resolve IDs — used in both the table-selection block and the Build Plan handler
src_lh_id = lh_by_name.get(selected_source_lh_name) if selected_source_lh_name else None
sink_lh_id = (
    lh_by_name.get(selected_sink_lh_name)
    if selected_sink_lh_name and selected_sink_lh_name != "+ Create New Lakehouse"
    else None
)

# ── Source table selection and per-table intent ───────────────────────────────────
# Populated by the block below; must be in outer scope for the Build Plan handler.
selected_tables_data: list[dict] = []
per_table_intent: dict[str, str] = {}
per_table_sink_table: dict[str, str] = {}
per_table_sink_schema: dict[str, str] = {}

if src_lh_id:
    all_profiles: list[dict] = []
    with st.spinner("Loading table profiles..."):
        try:
            all_profiles = cached_profile_all(src_lh_id)
        except Exception as e:
            st.error(f"Failed to profile tables: {e}")

    if all_profiles:
        profile_by_display = {_display_name(p): p for p in all_profiles}
        display_names = list(profile_by_display.keys())

        selected_display_names: list[str] = st.multiselect(
            "Select source tables",
            options=display_names,
            key="selected_tables",
        )

        for dn in selected_display_names:
            p = profile_by_display[dn]
            selected_tables_data.append(p)

            with st.expander(f"📋 {dn}", expanded=True):
                if p.get("error"):
                    st.warning(f"Profiling error: {p['error']}")
                else:
                    col_rows = [
                        {
                            "Column": c["name"],
                            "Type": c["type"],
                            "Nullable": c["nullable"],
                            "Null %": f"{c['null_pct']:.1f}%" if c["null_pct"] is not None else "—",
                        }
                        for c in p["columns"]
                    ]
                    st.dataframe(col_rows, use_container_width=True, hide_index=True)
                    row_info = f"{p['row_count']:,}" if p["row_count"] is not None else "unknown"
                    st.caption(f"{row_info} rows · {p['column_count']} columns")

                per_table_intent[dn] = st.text_area(
                    "What should happen to this table? (leave blank to copy as-is)",
                    key=f"intent_{dn}",
                    height=80,
                )
                sink_col1, sink_col2 = st.columns(2)
                with sink_col1:
                    per_table_sink_table[dn] = st.text_input(
                        "Sink table name",
                        value=p["table_name"],
                        key=f"sink_tbl_{dn}",
                    )
                    _stn = per_table_sink_table[dn]
                    if _stn and not __import__('re').match(r'^[A-Za-z_][A-Za-z0-9_]*$', _stn):
                        st.warning(
                            f"\u26a0\ufe0f `{_stn}` is not a valid Spark table name. "
                            "Use only letters, digits, and underscores (no hyphens or spaces)."
                        )
                with sink_col2:
                    per_table_sink_schema[dn] = st.text_input(
                        "Sink schema",
                        value="dbo",
                        key=f"sink_schema_{dn}",
                    )
    else:
        st.info("No tables found in this Lakehouse.")

st.divider()

# ── Global pipeline-level intent ──────────────────────────────────────────────────
pipeline_level_intent = st.text_area(
    "Anything pipeline-level? (e.g. only load rows newer than the last run, using a control table)",
    key="pipeline_level_intent",
    height=100,
)

# ── Build Plan ──────────────────────────────────────────────────────────────


def _build_raw_plan() -> dict:
    """Assemble a raw plan from the current Streamlit UI state."""
    return {
        "workspace_id": WORKSPACE_ID,
        "source_lakehouse_id": src_lh_id,
        "sink_lakehouse_id": sink_lh_id,
        "pipeline_level_intent": pipeline_level_intent.strip(),
        "tables": [
            {
                "source_table": p["table_name"],
                "source_schema": p["schema_name"],
                "sink_table": per_table_sink_table.get(_display_name(p), p["table_name"]),
                "sink_schema": per_table_sink_schema.get(_display_name(p), "dbo"),
                "user_intent": per_table_intent.get(_display_name(p), "").strip(),
                "profiled_schema": [
                    {
                        "name": c["name"],
                        "type": c["type"],
                        "nullable": c["nullable"],
                        "null_pct": c["null_pct"],
                    }
                    for c in p["columns"]
                ],
            }
            for p in selected_tables_data
        ],
    }


if st.button("Build Plan", disabled=not (src_lh_id and sink_lh_id and selected_tables_data)):
    plan = _build_raw_plan()
    _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    plan_path = _OUTPUT_DIR / "pipeline_plan.json"
    plan_path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
    st.success(f"Saved → {plan_path}")
    with st.expander("pipeline_plan.json"):
        st.json(plan)
# ── Retry Planning (shown only when LLM was unavailable during last run) ──────────────────────
_PLAN_PATH = _OUTPUT_DIR / "pipeline_plan.json"
_llm_unavailable_tables: list[dict] = []
if _PLAN_PATH.exists():
    try:
        _saved_plan = json.loads(_PLAN_PATH.read_text(encoding="utf-8"))
        _llm_unavailable_tables = [
            t for t in _saved_plan.get("tables", [])
            if t.get("needs_review_reason") == "llm_api_unavailable"
        ]
    except Exception:
        pass

if _llm_unavailable_tables:
    _unavail_names = ", ".join(
        f"`{t.get('source_schema')}.{t['source_table']}`" for t in _llm_unavailable_tables
    )
    st.warning(
        f"\u26a0\ufe0f {len(_llm_unavailable_tables)} table(s) were not planned "
        f"(LLM was unavailable): {_unavail_names}. Retry when the API is back up."
    )
    if st.button("\U0001f504 Retry Planning for Unavailable Tables"):
        with st.status("Retrying planning for flagged tables...", expanded=True) as _rs:
            try:
                from transform_planner import plan_table_ir as _plan_table_ir  # noqa: PLC0415
                _retry_plan = json.loads(_PLAN_PATH.read_text(encoding="utf-8"))
                _retried, _still_unavail = 0, 0
                for _t in _retry_plan["tables"]:
                    if _t.get("needs_review_reason") != "llm_api_unavailable":
                        continue
                    _lbl = f"{_t.get('source_schema')}.{_t['source_table']}"
                    st.write(f"Planning {_lbl}...")
                    _ir, _act, _note, _api_fail = _plan_table_ir(_t)
                    _t["transformation_ir"] = _ir
                    _t["activity_type"] = _act
                    if _note:
                        _t["review_note"] = _note
                    else:
                        _t.pop("review_note", None)
                    if _api_fail:
                        _t["needs_review"] = True
                        _t["needs_review_reason"] = _api_fail
                        _still_unavail += 1
                        st.write(f"  \u26a0\ufe0f Still unavailable: {_lbl}")
                    else:
                        _t.pop("needs_review", None)
                        _t.pop("needs_review_reason", None)
                        _retried += 1
                        st.write(f"  \u2705 Planned: {_lbl} \u2192 {_act}")
                _PLAN_PATH.write_text(json.dumps(_retry_plan, indent=2), encoding="utf-8")
                if _still_unavail:
                    _rs.update(
                        label=f"\u26a0\ufe0f Retry partial: {_retried} succeeded, {_still_unavail} still unavailable",
                        state="error",
                    )
                else:
                    _rs.update(
                        label=f"\u2705 Retry complete: {_retried} table(s) planned",
                        state="complete",
                    )
                    st.rerun()
            except Exception as _re:
                _rs.update(label="\u274c Retry failed", state="error")
                st.error(str(_re))# ── Run Pipeline ────────────────────────────────────────────────────────────
st.divider()

# Gate on live UI state — no stale file dependency.
_pipeline_runnable = bool(src_lh_id and sink_lh_id and selected_tables_data)

if st.button(
    "\U0001f680 Run Pipeline",
    disabled=not _pipeline_runnable,
    help="Select source, sink, and at least one table first" if not _pipeline_runnable else "Plan from current UI state, validate, generate, and deploy",
):
    _summary: list[dict] = []

    # ── Stage 1: PLAN ────────────────────────────────────────────────────
    with st.status("\U0001f4cb Stage 1: Planning transforms...", expanded=True) as _s1:
        try:
            from transform_planner import run as _planner_run  # noqa: PLC0415
            # Always rebuild from live UI state — never trust a stale pipeline_plan.json.
            _raw_plan = _build_raw_plan()
            st.write(f"Assembling plan from UI state ({len(_raw_plan['tables'])} table(s))...")
            _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
            _PLAN_PATH.write_text(json.dumps(_raw_plan, indent=2), encoding="utf-8")
            st.write("Running transform planner...")
            _plan = _planner_run(_PLAN_PATH, interactive=False)
            n_tables = len(_plan.get("tables", []))
            st.write(f"Done — {n_tables} table(s) planned.")
            _s1.update(label=f"\u2705 Stage 1: Planning complete ({n_tables} tables)", state="complete")
        except Exception as _exc:
            _s1.update(label="\u274c Stage 1: Planning failed", state="error")
            st.error(str(_exc))
            st.stop()

    # ── Stage 2: VALIDATE ─────────────────────────────────────────────────
    with st.status("\U0001f50d Stage 2: Validating plan...", expanded=True) as _s2:
        try:
            from validator import validate_pipeline_plan, format_report  # noqa: PLC0415
            _report = validate_pipeline_plan(_plan)
            st.code(format_report(_report), language=None)
            if not _report.passed:
                _s2.update(label="\u274c Stage 2: Validation FAILED — pipeline stopped", state="error")
                st.error("Fix the issues above, then re-run.")
                st.stop()
            _s2.update(label="\u2705 Stage 2: Validation PASS", state="complete")
        except Exception as _exc:
            _s2.update(label="\u274c Stage 2: Validation error", state="error")
            st.error(str(_exc))
            st.stop()

    # ── Stages 3+4: GENERATE + DEPLOY ────────────────────────────────────
    with st.status("\u2699\ufe0f Stages 3+4: Generating and deploying...", expanded=True) as _s34:
        _ws = _plan.get("workspace_id", "")
        _sink_lh_id = _plan.get("sink_lakehouse_id", "")

        _sink_lh_name = ""
        try:
            _sink_lh_name = next(
                (lh["name"] for lh in list_lakehouses(_ws) if lh["id"] == _sink_lh_id), ""
            )
        except Exception:
            pass

        for _t in _plan.get("tables", []):
            _src = f"{_t.get('source_schema')}.{_t['source_table']}"
            _snk = f"{_t.get('sink_schema')}.{_t['sink_table']}"
            _act = _t.get("activity_type", "UNKNOWN")

            if _act == "NEEDS_REVIEW":
                st.write(f"\u23ed\ufe0f **{_src}** — skipped (needs manual review)")
                if _t.get("review_note"):
                    st.caption(f"Reason: {_t['review_note']}")
                _summary.append({"Table": _src, "Activity": _act,
                                  "Status": "\u23ed\ufe0f Skipped", "Sink rows": None})
                continue

            st.write(f"\u23f3 **{_src}** \u2192 `{_snk}` [{_act}]")
            try:
                if _act == "COPY_DATA":
                    from dynamic_codegen import write_table_copy  # noqa: PLC0415
                    _rc, _cerr = write_table_copy(_t, _ws, _sink_lh_id, _sink_lh_name)
                    if _cerr:
                        raise RuntimeError(_cerr)
                    st.write(f"  \u2705 Copied — {_rc if _rc is not None else '?'} rows")
                    _summary.append({"Table": _src, "Activity": _act,
                                     "Status": "\u2705 Success", "Sink rows": _rc})

                elif _act == "NOTEBOOK":
                    from dynamic_codegen import build_notebook as _build_nb  # noqa: PLC0415
                    _nb, _nb_reason = _build_nb(_t, _ws, _sink_lh_id, _sink_lh_name)
                    if _nb is None:
                        raise RuntimeError(f"Codegen failed: {_nb_reason}")

                    _nb_path = _OUTPUT_DIR / f"{_t['sink_table']}.py"
                    _nb_path.write_text(_nb, encoding="utf-8")
                    st.write(f"  \U0001f4c4 Notebook: {_nb_path.name}")

                    from fabric_deployer import deploy_and_run_notebook as _deploy  # noqa: PLC0415
                    try:
                        _deploy(str(_nb_path), _ws, _sink_lh_id)
                    except SystemExit as _se:
                        if (_se.code or 0) != 0:
                            raise RuntimeError(f"Deployer exited with code {_se.code}")

                    from onelake_reader import profile_table as _pt  # noqa: PLC0415
                    _rc = _pt(_ws, _sink_lh_id, _t.get("sink_schema"), _t["sink_table"]).get("row_count")
                    st.write(f"  \u2705 Deployed — {_rc if _rc is not None else '?'} rows in sink")
                    _summary.append({"Table": _src, "Activity": _act,
                                     "Status": "\u2705 Success", "Sink rows": _rc})

                else:
                    raise RuntimeError(f"Unknown activity_type '{_act}'")

            except Exception as _te:
                _emsg = str(_te)[:200]
                st.write(f"  \u274c Error: {_emsg}")
                _summary.append({"Table": _src, "Activity": _act,
                                  "Status": "\u274c Failed", "Sink rows": None})

        _s34.update(label="\u2705 Stages 3+4: Complete", state="complete")

    # ── Stage 5: SUMMARY ─────────────────────────────────────────────────
    st.subheader("\U0001f3c1 Pipeline Summary")
    if _summary:
        import pandas as _pd  # noqa: PLC0415
        _df_sum = _pd.DataFrame(_summary)

        def _color_status(val: str) -> str:
            if str(val).startswith("\u2705"):
                return "background-color:#d4edda;color:#155724"
            if str(val).startswith("\u274c"):
                return "background-color:#f8d7da;color:#721c24"
            if str(val).startswith("\u23ed"):
                return "background-color:#fff3cd;color:#856404"
            return ""

        st.dataframe(
            _df_sum.style.map(_color_status, subset=["Status"]),
            use_container_width=True,
            hide_index=True,
        )