"""
pipeline_generator.py
---------------------
Reads a validated pipeline plan (JSON) and generates a Fabric Data Pipeline
definition (pipeline-content.json) using the EXACT schema confirmed from a
real exported pipeline.

Usage:
    python generation/pipeline_generator.py \\
        --plan output/pipeline_plan.json

Outputs:
    output/pipeline_definition.json - Fabric Data Pipeline definition

The generated pipeline uses the exact JSON structure exported from a real
Fabric pipeline (Pipeline_1) to ensure byte-for-byte compatibility.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

# Add parent dir to path so we can import from discovery/
sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent.parent / "discovery"))
from discovery.lakehouse_manager import list_lakehouses

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

_OUTPUT_DIR = Path(__file__).parent.parent / "output"


# ---------------------------------------------------------------------------
# Lakehouse name lookup
# ---------------------------------------------------------------------------
def get_lakehouse_name(workspace_id: str, lakehouse_id: str) -> str:
    """Fetch lakehouse display name by ID."""
    lakehouses = list_lakehouses(workspace_id)
    for lh in lakehouses:
        if lh["id"] == lakehouse_id:
            return lh["name"]
    raise ValueError(f"Lakehouse {lakehouse_id} not found in workspace {workspace_id}")


# ---------------------------------------------------------------------------
# Activity generators (using EXACT schema from exported pipeline)
# ---------------------------------------------------------------------------
def create_copy_activity(
    name: str,
    workspace_id: str,
    source_lakehouse_id: str,
    source_lakehouse_name: str,
    source_schema: str,
    source_table: str,
    sink_lakehouse_id: str,
    sink_lakehouse_name: str,
    sink_schema: str,
    sink_table: str,
) -> dict[str, Any]:
    """
    Generate a Copy activity using the EXACT structure from the exported
    Pipeline_1 pipeline-content.json, with tableActionOption: "Overwrite"
    to match this project's convention.
    """
    return {
        "name": name,
        "type": "Copy",
        "dependsOn": [],
        "policy": {
            "timeout": "0.12:00:00",
            "retry": 0,
            "retryIntervalInSeconds": 30,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {
            "source": {
                "type": "LakehouseTableSource",
                "datasetSettings": {
                    "annotations": [],
                    "linkedService": {
                        "name": source_lakehouse_name,
                        "properties": {
                            "annotations": [],
                            "type": "Lakehouse",
                            "typeProperties": {
                                "workspaceId": workspace_id,
                                "artifactId": source_lakehouse_id,
                                "rootFolder": "Tables",
                            },
                        },
                    },
                    "type": "LakehouseTable",
                    "schema": [],
                    "typeProperties": {
                        "schema": source_schema,
                        "table": source_table,
                    },
                },
            },
            "sink": {
                "type": "LakehouseTableSink",
                "tableActionOption": "Overwrite",
                "partitionOption": "None",
                "applyVOrder": False,
                "enableTimestampNtz": False,
                "datasetSettings": {
                    "annotations": [],
                    "linkedService": {
                        "name": sink_lakehouse_name,
                        "properties": {
                            "annotations": [],
                            "type": "Lakehouse",
                            "typeProperties": {
                                "workspaceId": workspace_id,
                                "artifactId": sink_lakehouse_id,
                                "rootFolder": "Tables",
                            },
                        },
                    },
                    "type": "LakehouseTable",
                    "schema": [],
                    "typeProperties": {
                        "table": sink_table,
                    },
                },
            },
            "enableStaging": False,
            "translator": {
                "type": "TabularTranslator",
                "typeConversion": True,
                "typeConversionSettings": {
                    "allowDataTruncation": True,
                    "treatBooleanAsNumber": False,
                },
            },
        },
    }


def create_notebook_activity(
    name: str,
    sink_table: str,
    depends_on: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Generate a Notebook activity with a placeholder for the notebook item ID.
    
    NOTE: "TridentNotebook" type string is NOT YET CONFIRMED against a real
    exported pipeline. This uses the expected ADF/Fabric convention but MUST
    be verified by manually adding a Notebook activity to a test pipeline and
    re-exporting via getDefinition before trusting this in production.
    """
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": depends_on,
        "policy": {
            "timeout": "0.12:00:00",
            "retry": 0,
            "retryIntervalInSeconds": 30,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {
            "notebookId": f"{{{{NOTEBOOK_ITEM_ID:{sink_table}}}}}",
            "workspaceId": "{{WORKSPACE_ID}}",
        },
    }


def create_lookup_activity(
    name: str,
    source_table: str,
    query: str,
    depends_on: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Generate a Lookup activity.
    
    TODO: This activity type and schema are NOT YET CONFIRMED against a real
    exported Fabric pipeline. This uses best-effort ADF-standard shapes but
    MUST be verified by manually adding a Lookup activity to a test pipeline
    and re-exporting via getDefinition before trusting this in production.
    """
    return {
        "name": name,
        "type": "Lookup",
        "dependsOn": depends_on,
        "policy": {
            "timeout": "0.12:00:00",
            "retry": 0,
            "retryIntervalInSeconds": 30,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {
            "source": {
                "type": "LakehouseTableSource",
                "sqlReaderQuery": query,
            },
            "firstRowOnly": True,
        },
    }


def create_set_variable_activity(
    name: str,
    variable_name: str,
    value: str,
    depends_on: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Generate a SetVariable activity.
    
    TODO: This activity type and schema are NOT YET CONFIRMED against a real
    exported Fabric pipeline. This uses best-effort ADF-standard shapes but
    MUST be verified by manually adding a SetVariable activity to a test
    pipeline and re-exporting via getDefinition before trusting this in
    production.
    """
    return {
        "name": name,
        "type": "SetVariable",
        "dependsOn": depends_on,
        "policy": {
            "timeout": "0.12:00:00",
            "retry": 0,
            "retryIntervalInSeconds": 30,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {
            "variableName": variable_name,
            "value": value,
        },
    }


# ---------------------------------------------------------------------------
# Pipeline generation
# ---------------------------------------------------------------------------
def generate_pipeline(plan_path: str) -> dict[str, Any]:
    """Generate a Fabric Data Pipeline definition from a pipeline plan."""
    plan = json.loads(Path(plan_path).read_text(encoding="utf-8"))

    workspace_id = plan["workspace_id"]
    source_lakehouse_id = plan["source_lakehouse_id"]
    sink_lakehouse_id = plan["sink_lakehouse_id"]

    # Fetch lakehouse names
    log.info("Fetching lakehouse names...")
    source_lakehouse_name = get_lakehouse_name(workspace_id, source_lakehouse_id)
    sink_lakehouse_name = get_lakehouse_name(workspace_id, sink_lakehouse_id)
    log.info("  Source lakehouse: %s (%s)", source_lakehouse_name, source_lakehouse_id)
    log.info("  Sink lakehouse: %s (%s)", sink_lakehouse_name, sink_lakehouse_id)

    activities: list[dict[str, Any]] = []
    activity_counts = {"Copy": 0, "TridentNotebook": 0, "Lookup": 0, "SetVariable": 0}

    # Pipeline-level steps (LOOKUP/SET_VARIABLE)
    for i, step in enumerate(plan.get("pipeline_level_steps", [])):
        activity_type = step.get("activity_type")
        if activity_type == "LOOKUP":
            depends_on = []
            if i > 0:
                depends_on = [
                    {
                        "activity": activities[-1]["name"],
                        "dependencyConditions": ["Succeeded"],
                    }
                ]
            activity = create_lookup_activity(
                name=step.get("name", f"Lookup{i + 1}"),
                source_table=step.get("source_table", ""),
                query=step.get("query", ""),
                depends_on=depends_on,
            )
            activities.append(activity)
            activity_counts["Lookup"] += 1
        elif activity_type == "SET_VARIABLE":
            depends_on = []
            if i > 0:
                depends_on = [
                    {
                        "activity": activities[-1]["name"],
                        "dependencyConditions": ["Succeeded"],
                    }
                ]
            activity = create_set_variable_activity(
                name=step.get("name", f"SetVariable{i + 1}"),
                variable_name=step.get("variable_name", ""),
                value=step.get("value", ""),
                depends_on=depends_on,
            )
            activities.append(activity)
            activity_counts["SetVariable"] += 1

    # Table activities
    for table in plan["tables"]:
        activity_type = table["activity_type"]
        source_table = table["source_table"]
        source_schema = table.get("source_schema", "dbo")
        sink_table = table["sink_table"]
        sink_schema = table.get("sink_schema", "dbo")

        if activity_type == "COPY_DATA":
            activity_name = f"Copy_{sink_table}"
            depends_on = []
            if activities:
                depends_on = [
                    {
                        "activity": activities[-1]["name"],
                        "dependencyConditions": ["Succeeded"],
                    }
                ]
            activity = create_copy_activity(
                name=activity_name,
                workspace_id=workspace_id,
                source_lakehouse_id=source_lakehouse_id,
                source_lakehouse_name=source_lakehouse_name,
                source_schema=source_schema,
                source_table=source_table,
                sink_lakehouse_id=sink_lakehouse_id,
                sink_lakehouse_name=sink_lakehouse_name,
                sink_schema=sink_schema,
                sink_table=sink_table,
            )
            activities.append(activity)
            activity_counts["Copy"] += 1

        elif activity_type == "NOTEBOOK":
            activity_name = f"Notebook_{sink_table}"
            depends_on = []
            if activities:
                depends_on = [
                    {
                        "activity": activities[-1]["name"],
                        "dependencyConditions": ["Succeeded"],
                    }
                ]
            activity = create_notebook_activity(
                name=activity_name,
                sink_table=sink_table,
                depends_on=depends_on,
            )
            activities.append(activity)
            activity_counts["TridentNotebook"] += 1

    # Wrap in the exact pipeline-content.json envelope
    pipeline_def = {"properties": {"activities": activities}}

    log.info("Generated pipeline with %d activities:", len(activities))
    for act_type, count in activity_counts.items():
        if count > 0:
            log.info("  %s: %d", act_type, count)

    return pipeline_def


# ---------------------------------------------------------------------------
# File output
# ---------------------------------------------------------------------------
def write_pipeline(pipeline_def: dict[str, Any]) -> Path:
    _OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    out_path = _OUTPUT_DIR / "pipeline_definition.json"
    out_path.write_text(
        json.dumps(pipeline_def, indent=2),
        encoding="utf-8",
    )
    return out_path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate a Fabric Data Pipeline definition from a pipeline plan."
    )
    parser.add_argument(
        "--plan",
        default="output/pipeline_plan.json",
        help="Path to the pipeline plan JSON (default: output/pipeline_plan.json)",
    )
    args = parser.parse_args()

    if not Path(args.plan).is_file():
        log.error("Plan file not found: %s", args.plan)
        sys.exit(1)

    log.info("Generating pipeline from: %s", args.plan)
    pipeline_def = generate_pipeline(args.plan)

    out_path = write_pipeline(pipeline_def)
    log.info("✓ Pipeline definition written to: %s", out_path)

    # Print the full generated JSON for inspection
    print("\n" + "=" * 80)
    print("Generated pipeline_definition.json:")
    print("=" * 80)
    print(json.dumps(pipeline_def, indent=2))


if __name__ == "__main__":
    main()
