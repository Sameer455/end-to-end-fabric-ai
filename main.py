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

_SCHEMA_SCANNER = "discovery/schema_scanner.py"
_PLAN_GENERATOR = "generation/plan_generator.py"
_VALIDATOR = "validation/validator.py"
_ARTIFACT_GEN = "generation/fabric_artifact_generator.py"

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
    dry_run: bool = False,
) -> None:
    """Execute the full ETL pipeline."""
    print()
    print("#" * 70)
    print("#")
    print("#   AI FABRIC PIPELINE — End-to-End Orchestrator")
    print("#")
    print(f"#   Spec:       {spec_path}")
    print(f"#   Sample:     {'yes (skipping schema scan)' if use_sample else 'no (live scan)'}")
    print(f"#   Dry run:    {'yes (stop after validation)' if dry_run else 'no (full pipeline)'}")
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

    # ── Dry run stop ────────────────────────────────────────────────────
    if dry_run:
        print()
        print("=" * 70)
        print("  DRY RUN COMPLETE")
        print("  Validation passed. Stopping before artifact generation.")
        print(f"  Plan is ready at: {_ETL_PLAN}")
        print("  Remove --dry-run to generate the PySpark notebook.")
        print("=" * 70)
        print()
        return

    # ── Step 7: Fabric Artifact Generator ───────────────────────────────
    _run_step(
        7,
        "FABRIC ARTIFACT GENERATOR",
        "Calling LLM to generate a PySpark Fabric notebook from the plan",
        [_PY, _ARTIFACT_GEN, "--plan", _ETL_PLAN],
    )
    if not (_PROJECT_ROOT / _NOTEBOOK).is_file():
        print(f"\n  [FAIL] Artifact generator did not produce: {_NOTEBOOK}")
        sys.exit(1)

    # ── Final summary ──────────────────────────────────────────────────
    print()
    print("#" * 70)
    print("#")
    print("#   PIPELINE COMPLETE")
    print("#")
    print(f"#   Spec:      {spec_path}")
    print(f"#   Profile:   {profile_path}")
    print(f"#   Plan:      {_ETL_PLAN}")
    print(f"#   Notebook:  {_NOTEBOOK}")
    print("#")
    print("#   Next: Open the notebook in Fabric and run it manually.")
    print("#         See the import instructions printed above.")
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
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Stop after validation — do not generate the PySpark notebook",
    )
    args = parser.parse_args()

    if not Path(args.spec).is_file():
        print(f"Error: Spec file not found: {args.spec}")
        sys.exit(1)

    run_pipeline(
        args.spec,
        use_sample=args.use_sample,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
