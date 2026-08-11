"""
test_connection.py
------------------
Smoke-tests the Fabric service principal credentials and basic API connectivity.

Usage:
    python discovery/test_connection.py

What it does:
    1. Acquires a fresh OAuth2 token via fabric_auth.get_fabric_token().
    2. Calls GET https://api.fabric.microsoft.com/v1/workspaces with the
       token as a Bearer credential.
    3. Prints the HTTP status code.
    4. On HTTP 200 – prints each workspace's displayName and id.
    5. On any other status – prints the full response body so the underlying
       API error is clearly visible.
"""

import sys
import os

# Allow running directly as  `python discovery/test_connection.py`  from the
# project root without installing the package.
sys.path.insert(0, os.path.dirname(__file__))

import requests

from fabric_auth import get_fabric_token

_WORKSPACES_URL = "https://api.fabric.microsoft.com/v1/workspaces"


def test_connection() -> None:
    """Acquire a token and list all accessible Fabric workspaces."""
    print("Acquiring Fabric token …")
    token = get_fabric_token()
    print("Token acquired successfully.\n")

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    print(f"GET {_WORKSPACES_URL}")
    response = requests.get(_WORKSPACES_URL, headers=headers, timeout=30)

    print(f"HTTP status: {response.status_code}\n")

    if response.status_code == 200:
        data = response.json()
        workspaces = data.get("value", [])
        if not workspaces:
            print("No workspaces returned (empty list).")
        else:
            print(f"{'Display Name':<50}  ID")
            print("-" * 86)
            for ws in workspaces:
                display_name = ws.get("displayName", "<no name>")
                ws_id = ws.get("id", "<no id>")
                print(f"{display_name:<50}  {ws_id}")
    else:
        print("Request did not return 200. Full response body:")
        print(response.text)


if __name__ == "__main__":
    test_connection()
