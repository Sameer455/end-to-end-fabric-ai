import argparse
import os
import re
import sys
import time
import requests

from fabric_auth import get_fabric_token

def validate_lakehouse_name(name: str):
    """
    Validates a Lakehouse name according to Fabric rules:
    - Alphanumeric + underscores only
    - No leading digit
    """
    if not name:
        raise ValueError("Lakehouse name cannot be empty.")
    
    if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", name):
        raise ValueError(
            f"Invalid lakehouse name '{name}'. Names must contain only "
            "alphanumeric characters and underscores, and cannot start with a digit."
        )

def list_lakehouses(workspace_id: str) -> list[dict[str, str]]:
    """Lists all Lakehouses in the specified workspace."""
    token = get_fabric_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items?type=Lakehouse"
    resp = requests.get(url, headers=headers)
    
    if resp.status_code != 200:
        print(f"Failed to list lakehouses. Status: {resp.status_code}")
        print(resp.text)
        resp.raise_for_status()
        
    items = resp.json().get("value", [])
    return [{"name": item.get("displayName"), "id": item.get("id")} for item in items]

def create_lakehouse(workspace_id: str, name: str) -> str:
    """Creates a new Lakehouse and returns its ID."""
    validate_lakehouse_name(name)
    
    token = get_fabric_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/lakehouses"
    body = {"displayName": name}
    
    print(f"Creating Lakehouse '{name}' in workspace {workspace_id} ...")
    resp = requests.post(url, headers=headers, json=body)
    
    if resp.status_code not in (200, 201, 202):
        print(f"Failed to create lakehouse. Status: {resp.status_code}")
        print(resp.text)
        resp.raise_for_status()
        
    if resp.status_code == 202:
        operation_url = resp.headers.get("Location") or resp.headers.get("Operation-Location")
        if not operation_url:
            raise RuntimeError("Received 202 Accepted but missing Location header for polling.")
            
        print("Waiting for creation to complete...")
        while True:
            op_resp = requests.get(operation_url, headers=headers)
            op_resp.raise_for_status()
            op_data = op_resp.json()
            
            status = op_data.get("status", "").lower()
            if status in ("succeeded", "completed"):
                # Usually created items are available after completion
                break
            elif status == "failed":
                raise RuntimeError(f"Lakehouse creation failed: {op_data.get('error')}")
                
            time.sleep(2)
            
        # Get ID by listing lakehouses
        lakehouses = list_lakehouses(workspace_id)
        for lh in lakehouses:
            if lh["name"] == name:
                print(f"Lakehouse created! ID: {lh['id']}")
                return lh["id"]
        raise RuntimeError("Creation succeeded but Lakehouse not found in listing.")
    else:
        # 201 Created or 200 OK
        data = resp.json()
        new_id = data.get("id")
        print(f"Lakehouse created! ID: {new_id}")
        return new_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Manage Fabric Lakehouses")
    parser.add_argument("--create", type=str, help="Name of the lakehouse to create")
    parser.add_argument("--list", action="store_true", help="List lakehouses in the workspace")
    args = parser.parse_args()
    
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
    workspace_id = os.environ.get("FABRIC_WORKSPACE_ID")
    
    if not workspace_id:
        print("FABRIC_WORKSPACE_ID not set in environment.")
        sys.exit(1)
        
    if args.create:
        create_lakehouse(workspace_id, args.create)
    elif args.list:
        lhs = list_lakehouses(workspace_id)
        print("\nLakehouses:")
        for lh in lhs:
            print(f"  - {lh['name']} ({lh['id']})")
    else:
        parser.print_help()
