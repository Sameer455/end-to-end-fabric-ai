"""
list_lakehouses.py
------------------
Lists all Lakehouse items inside a Microsoft Fabric workspace.

Usage:
    python discovery/list_lakehouses.py

Environment variables required (loaded from .env via python-dotenv):
    FABRIC_TENANT_ID        – Azure AD tenant ID
    FABRIC_CLIENT_ID        – Service principal (app) client ID
    FABRIC_CLIENT_SECRET    – Service principal client secret
    FABRIC_WORKSPACE_ID     – Target Fabric workspace ID

What it does:
    1. Acquires a fresh OAuth2 token via fabric_auth.get_fabric_token().
    2. Calls GET /v1/workspaces/{workspace_id}/items?type=Lakehouse.
    3. On HTTP 200 – prints each Lakehouse's displayName and id in a table.
    4. If the workspace contains no Lakehouses, prints a helpful message.
    5. On any other status – prints the full response body for debugging.
"""

import os
import sys

# Allow running directly as `python discovery/list_lakehouses.py` from the
# project root without installing the package.
sys.path.insert(0, os.path.dirname(__file__))

import requests
from dotenv import load_dotenv

from fabric_auth import get_fabric_token

# Load .env from the project root (one level up from this file).
_env_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_env_path)

_FABRIC_API_BASE = "https://api.fabric.microsoft.com/v1"


def list_lakehouses() -> None:
    """Acquire a token and list all Lakehouses in the configured workspace."""

    # ── Resolve workspace ID ────────────────────────────────────────────────
    workspace_id = os.getenv("FABRIC_WORKSPACE_ID")
    if not workspace_id:
        raise EnvironmentError(
            "Missing required environment variable: FABRIC_WORKSPACE_ID. "
            "Add it to your .env file or shell environment."
        )

    url = f"{_FABRIC_API_BASE}/workspaces/{workspace_id}/items?type=Lakehouse"

    # ── Acquire token ───────────────────────────────────────────────────────
    print("Acquiring Fabric token …")
    token = get_fabric_token()
    print("Token acquired successfully.\n")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    # ── Call the API ────────────────────────────────────────────────────────
    print(f"GET {url}")
    response = requests.get(url, headers=headers, timeout=30)
    print(f"HTTP status: {response.status_code}\n")

    if response.status_code != 200:
        print("Request did not return 200. Full response body:")
        print(response.text)
        return

    # ── Parse and display results ───────────────────────────────────────────
    data = response.json()
    lakehouses = data.get("value", [])

    if not lakehouses:
        print("No Lakehouses found in this workspace.")
        print()
        print("  ➜  To create one, go to app.fabric.microsoft.com,")
        print("     open your workspace, click '+ New item',")
        print("     and select 'Lakehouse'.")
        return

    # Print a clean table
    col_name_width = max(len(lh.get("displayName", "")) for lh in lakehouses)
    col_name_width = max(col_name_width, len("Display Name"))

    header = f"{'Display Name':<{col_name_width}}  ID"
    separator = "-" * (col_name_width + 2 + 36)  # 36 chars for a UUID

    print(f"Found {len(lakehouses)} Lakehouse(s) in workspace '{workspace_id}':\n")
    print(header)
    print(separator)

    for lh in lakehouses:
        display_name = lh.get("displayName", "<no name>")
        lh_id = lh.get("id", "<no id>")
        print(f"{display_name:<{col_name_width}}  {lh_id}")

    print()


if __name__ == "__main__":
    list_lakehouses()
