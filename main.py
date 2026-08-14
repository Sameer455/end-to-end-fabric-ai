"""
main.py
-------
End-to-end ETL pipeline orchestrator for the AI Fabric Pipeline project.

Chains the following steps:
    Step 3: schema_scanner     - Profile source Lakehouse tables
    Step 5: plan_generator     - Generate ETL plan via LLM
    Step 6: validator          - Validate the generated plan
    Step 7: artifact_generator - Generate PySpark notebook via LLM

Usage:
    # Full pipeline (requires ODBC Driver 18 for schema scan):
    python main.py --spec specs/example_customers_pipeline.md

    # Demo mode — skip schema scan, use pre-built sample profile:
    python main.py --spec specs/example_customers_pipeline.md --use-sample

    # Dry run — stop after validation, don't generate notebook:
    python main.py --spec specs/example_customers_pipeline.md --use-sample --dry-run
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths (relative to project root)
# ---------------------------------------------------------------------------
_PROJECT_ROOT = Path(__file__).parent

_SCHEMA_SCANNER = "discovery/onelake_profiler.py"
_PLAN_GENERATOR = "generation/plan_generator.py"
_VALIDATOR = "validation/validator.py"
_ARTIFACT_GEN = "generation/fabric_artifact_generator.py"
_FABRIC_DEPLOYER = "generation/fabric_deployer.py"

_PROFILE_LIVE = "output/source-profile.md"
_PROFILE_SAMPLE = "output/sample_source_profile.md"
_ETL_PLAN = "output/etl_plan.json"
_NOTEBOOK = "output/generated_notebook.py"

# Python executable — use 'py' on Windows (launcher), fallback to sys.executable
_PY = "py" if sys.platform == "win32" else sys.executable


# ---------------------------------------------------------------------------
# Step runner
# ---------------------------------------------------------------------------
def _banner(step_num: int, title: str, description: str) -> None:
    """Print a prominent stage banner."""
    print()
    print("=" * 70)
    print(f"  STEP {step_num}: {title}")
    print(f"  {description}")
    print("=" * 70)
    print()


def _run_step(
    step_num: int,
    title: str,
    description: str,
    cmd: list[str],
    *,
    allow_fail: bool = False,
) -> bool:
    """Run a pipeline step as a subprocess.

    Returns True on success, False on failure.
    If allow_fail is False (default), exits the process on failure.
    """
    _banner(step_num, title, description)
    print(f"  > {' '.join(cmd)}")
    print()

    start = time.time()
    result = subprocess.run(cmd, cwd=str(_PROJECT_ROOT))
    elapsed = time.time() - start

    if result.returncode == 0:
        print(f"\n  [DONE] Step {step_num} completed in {elapsed:.1f}s")
        return True
    else:
        print(f"\n  [FAIL] Step {step_num} failed (exit code {result.returncode}) after {elapsed:.1f}s")
        if not allow_fail:
            print(f"\n  Pipeline aborted at Step {step_num}.")
            sys.exit(1)
        return False


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------
def run_pipeline(
    spec_path: str,
    *,
    use_sample: bool = False,
) -> None:
    """Execute the full ETL pipeline."""
    print()
    print("#" * 70)
    print("#")
    print("#   AI FABRIC PIPELINE — End-to-End Orchestrator")
    print("#")
    print(f"#   Spec:       {spec_path}")
    print(f"#   Sample:     {'yes (skipping schema scan)' if use_sample else 'no (live scan)'}")
    print("#")
    print("#" * 70)

    # Determine which profile to use
    if use_sample:
        profile_path = _PROFILE_SAMPLE
    else:
        profile_path = _PROFILE_LIVE

    # ── Step 3: Schema Scanner ──────────────────────────────────────────
    if use_sample:
        _banner(3, "SCHEMA SCANNER", "SKIPPED — using sample profile instead")
        print(f"  Profile: {profile_path}")
        if not (_PROJECT_ROOT / profile_path).is_file():
            print(f"\n  [FAIL] Sample profile not found: {profile_path}")
            sys.exit(1)
        print(f"\n  [DONE] Step 3 skipped (--use-sample)")
    else:
        _run_step(
            3,
            "SCHEMA SCANNER",
            "Profiling source Lakehouse tables via Fabric REST API + SQL endpoint",
            [_PY, _SCHEMA_SCANNER],
        )
        if not (_PROJECT_ROOT / profile_path).is_file():
            print(f"\n  [FAIL] Schema scanner did not produce: {profile_path}")
            sys.exit(1)

    # ── Step 5: Plan Generator ──────────────────────────────────────────
    _run_step(
        5,
        "PLAN GENERATOR",
        "Calling LLM to generate a validated ETL execution plan",
        [_PY, _PLAN_GENERATOR, "--spec", spec_path, "--profile", profile_path],
    )
    if not (_PROJECT_ROOT / _ETL_PLAN).is_file():
        print(f"\n  [FAIL] Plan generator did not produce: {_ETL_PLAN}")
        sys.exit(1)

    # ── Step 6: Validator ───────────────────────────────────────────────
    passed = _run_step(
        6,
        "VALIDATOR",
        "Checking plan against source profile, allowed transforms, secrets, schedule",
        [_PY, _VALIDATOR, "--plan", _ETL_PLAN, "--profile", profile_path],
        allow_fail=True,  # we handle exit code ourselves
    )
    if not passed:
        print("\n  Pipeline stopped — validation failed.")
        print("  Fix the issues above, then re-run.")
        sys.exit(1)

    # ── Step 7: Fabric Artifact Generator ─────────────────────────────────────
    import os
    import json
    from dotenv import load_dotenv
    load_dotenv(_PROJECT_ROOT / ".env")
    workspace_id = os.environ.get("FABRIC_WORKSPACE_ID", "")
    lakehouse_id = os.environ.get("FABRIC_LAKEHOUSE_ID", "")

    gen_cmd = [_PY, _ARTIFACT_GEN, "--plan", _ETL_PLAN]
    if workspace_id:
        gen_cmd += ["--workspace-id", workspace_id]
    if lakehouse_id:
        gen_cmd += ["--lakehouse-id", lakehouse_id]

    _run_step(
        7,
        "FABRIC ARTIFACT GENERATOR",
        "Calling LLM to generate a PySpark Fabric notebook from the plan",
        gen_cmd,
    )
    if not (_PROJECT_ROOT / _NOTEBOOK).is_file():
        print(f"\n  [FAIL] Artifact generator did not produce: {_NOTEBOOK}")
        sys.exit(1)

    # ── Step 8: Fabric Deployer ───────────────────────────────────────────────
    if not workspace_id or not lakehouse_id:
        print("\n  [WARN] FABRIC_WORKSPACE_ID or FABRIC_LAKEHOUSE_ID not set. Skipping Step 8 (Deployment).")
    else:
        _run_step(
            8,
            "FABRIC DEPLOYER",
            "Deploying the generated notebook to the Fabric workspace and triggering execution",
            [_PY, _FABRIC_DEPLOYER, "--notebook", _NOTEBOOK, "--workspace-id", workspace_id, "--lakehouse-id", lakehouse_id],
        )

    # ── Final summary ─────────────────────────────────────────────────────────
    print()
    print("#" * 70)
    print("#")
    print("#   PIPELINE COMPLETE - SUCCESS")
    print("#")
    print(f"#   Spec:      {spec_path}")
    print(f"#   Profile:   {profile_path}")
    print(f"#   Plan:      {_ETL_PLAN}")
    print(f"#   Notebook:  {_NOTEBOOK}")
    
    # Try to fetch row count for final summary
    try:
        if workspace_id and lakehouse_id:
            with open(_ETL_PLAN, "r") as f:
                plan_json = json.load(f)
            sink_schema = plan_json.get("sink", {}).get("schema", "dbo")
            sink_table = plan_json.get("sink", {}).get("table")
            
            if sink_table:
                sys.path.insert(0, str(_PROJECT_ROOT / "discovery"))
                from onelake_reader import get_table_preview
                # Fetch a tiny preview just to check it works
                preview = get_table_preview(workspace_id, lakehouse_id, sink_table, sink_schema, n=1)
                
                # Fetch total row count properly if possible (or just note success)
                # using deltalake directly since we know the path
                from onelake_reader import _onelake_table_path, _storage_options
                from fabric_auth import get_onelake_token
                from deltalake import DeltaTable
                path = _onelake_table_path(workspace_id, lakehouse_id, sink_table, sink_schema)
                token = get_onelake_token()
                dt = DeltaTable(path, storage_options=_storage_options(token))
                row_count = dt.to_pyarrow_dataset().count_rows()
                print(f"#   Sink Rows: {row_count} rows in {sink_schema}.{sink_table}")
    except Exception as e:
        print(f"#   Sink Rows: [Could not verify row count: {e}]")

    print("#")
    print("#" * 70)
    print()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        description="End-to-end ETL pipeline: scan -> plan -> validate -> generate",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py --spec specs/example_customers_pipeline.md --use-sample --dry-run
  python main.py --spec specs/example_customers_pipeline.md --use-sample
  python main.py --spec specs/example_customers_pipeline.md
        """,
    )
    parser.add_argument(
        "--spec",
        required=True,
        help="Path to the pipeline spec Markdown file",
    )
    parser.add_argument(
        "--use-sample",
        action="store_true",
        help="Skip schema scanner, use output/sample_source_profile.md instead",
    )
    args = parser.parse_args()

    if not Path(args.spec).is_file():
        print(f"Error: Spec file not found: {args.spec}")
        sys.exit(1)

    run_pipeline(
        args.spec,
        use_sample=args.use_sample,
    )


if __name__ == "__main__":
    main()
