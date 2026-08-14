import argparse
import base64
import json
import os
import sys
import time
import requests

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "discovery")))
from fabric_auth import get_fabric_token

def deploy_and_run_notebook(notebook_path: str, workspace_id: str, lakehouse_id: str):
    """Deploys a local python script as a Fabric Notebook and executes it."""
    print(f"Deploying notebook from {notebook_path} to workspace {workspace_id} (Lakehouse: {lakehouse_id})")
    
    # Read the notebook content
    # Read the notebook content
    with open(notebook_path, "r", encoding="utf-8") as f:
        content = f.read()

    if notebook_path.endswith(".py"):
        # Fabric requires a specific prologue for .py files
        import uuid
        trace_id = str(uuid.uuid4())
        prologue = f"# Fabric notebook source\r\n traceId: {trace_id}\r\n"
        if not content.startswith("# Fabric notebook source"):
            content = prologue + content
            
        content_to_upload = content
        target_path = "notebook-content.py"
    else:
        content_to_upload = content
        target_path = "notebook-content.ipynb"

    # Base64 encode the content
    payload_b64 = base64.b64encode(content_to_upload.encode("utf-8")).decode("utf-8")
    
    token = get_fabric_token()
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    # 1. Create the notebook item
    base_name = os.path.splitext(os.path.basename(notebook_path))[0]
    # Ensure name meets basic restrictions (often alphanumeric/underscores)
    base_name = "".join(c if c.isalnum() else "_" for c in base_name).strip("_")
    notebook_name = f"{base_name}_{int(time.time())}"
    
    # Create .platform metadata part to bind the Lakehouse
    platform_json = {
        "metadata": {
            "type": "Notebook",
            "displayName": notebook_name,
            "defaultLakehouse": lakehouse_id
        }
    }
    platform_b64 = base64.b64encode(json.dumps(platform_json).encode("utf-8")).decode("utf-8")
    
    create_url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items"
    create_body = {
        "displayName": notebook_name,
        "type": "Notebook",
        "definition": {
            "parts": [
                {
                    "path": target_path,
                    "payload": payload_b64,
                    "payloadType": "InlineBase64"
                },
                {
                    "path": ".platform",
                    "payload": platform_b64,
                    "payloadType": "InlineBase64"
                }
            ]
        }
    }
    
    print("Creating notebook item...")
    resp = requests.post(create_url, headers=headers, json=create_body)
    if resp.status_code not in (200, 201, 202):
        print(f"Failed to create notebook. Status: {resp.status_code}")
        print(resp.text)
        sys.exit(1)
        
    # Fabric APIs for item creation sometimes return 202 and need polling, 
    # or return 201 Created with the object. We'll handle both.
    if resp.status_code == 202:
        # We need to poll for creation
        operation_url = resp.headers.get("Location") or resp.headers.get("Operation-Location")
        if not operation_url:
            print("Received 202 Accepted but no Location header.")
            sys.exit(1)
            
        print("Waiting for notebook creation to complete...")
        notebook_id = None
        while True:
            op_resp = requests.get(operation_url, headers=headers)
            op_resp.raise_for_status()
            op_data = op_resp.json()
            status = op_data.get("status", "").lower()
            if status in ("succeeded", "completed"):
                # Usually the created item ID is in the resource location or payload
                # Easiest is to query items by name
                break
            elif status == "failed":
                print(f"Notebook creation failed: {op_data.get('error')}")
                sys.exit(1)
            time.sleep(2)
            
        # Get the ID by listing items
        items_url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items?type=Notebook"
        items_resp = requests.get(items_url, headers=headers)
        items_resp.raise_for_status()
        for item in items_resp.json().get("value", []):
            if item.get("displayName") == notebook_name:
                notebook_id = item.get("id")
                break
    else:
        notebook_id = resp.json().get("id")

    if not notebook_id:
        print("Failed to determine new notebook ID.")
        sys.exit(1)
        
    print(f"Notebook created successfully! ID: {notebook_id}")
    
    # Find the lakehouse name
    try:
        from lakehouse_manager import list_lakehouses
        lakehouses = list_lakehouses(workspace_id)
        lakehouse_name = next(lh["name"] for lh in lakehouses if lh["id"] == lakehouse_id)
    except Exception as e:
        print(f"Warning: Could not fetch lakehouse name for {lakehouse_id}. Defaulting to 'default_lh'. Error: {e}")
        lakehouse_name = "default_lh"

    # 2. Trigger execution
    print(f"Triggering execution with Lakehouse: {lakehouse_name} ({lakehouse_id})...")
    run_url = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items/{notebook_id}/jobs/instances?jobType=RunNotebook"
    run_payload = {
        "executionData": {
            "parameters": {},
            "configuration": {
                "defaultLakehouse": {
                    "id": lakehouse_id,
                    "name": lakehouse_name,
                    "workspaceId": workspace_id
                }
            }
        }
    }
    run_resp = requests.post(run_url, headers=headers, json=run_payload)
    if run_resp.status_code not in (200, 201, 202):
        print(f"Failed to trigger notebook run. Status: {run_resp.status_code}")
        print(run_resp.text)
        sys.exit(1)
        
    # Usually a 202 Accepted with a Location header for the job instance
    # The job ID might be in the headers or response body
    job_location = run_resp.headers.get("Location")
    if not job_location:
        # Some APIs return the job instance directly
        job_instance_id = run_resp.json().get("id")
        if not job_instance_id:
            print("Could not find job instance location/id in the response.")
            print(run_resp.text)
            sys.exit(1)
        job_location = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items/{notebook_id}/jobs/instances/{job_instance_id}"
        
    # 3. Poll for completion
    print(f"Polling job status at {job_location} ...")
    while True:
        job_resp = requests.get(job_location, headers=headers)
        if job_resp.status_code != 200:
            print(f"Failed to fetch job status. Status: {job_resp.status_code}")
            print(job_resp.text)
            sys.exit(1)
            
        job_data = job_resp.json()
        status = job_data.get("status", "Unknown")
        print(f"  Status: {status}")
        
        if status in ("Completed", "Succeeded"):
            print("Job completed successfully!")
            
            # --- Fallback verification: Check if sink table was actually created ---
            print("Verifying sink table output...")
            import re
            sink_match = re.search(r'saveAsTable\("([^"]+)"\)', content)
            if not sink_match:
                print("Job completed, but could not detect saveAsTable in notebook to verify sink.")
                break
                
            sink_table = sink_match.group(1)
            if "." in sink_table:
                sink_schema, sink_table_name = sink_table.split(".", 1)
            else:
                print(f"Warning: No schema detected in saveAsTable for '{sink_table}'. Defaulting to 'dbo'.")
                sink_schema, sink_table_name = "dbo", sink_table
                
            # Wait a few seconds for Delta logs to sync to OneLake
            time.sleep(5)
            
            try:
                # Import here to avoid circular dependency or path issues if not needed
                from onelake_reader import get_table_preview
                preview = get_table_preview(workspace_id, lakehouse_id, sink_table_name, sink_schema, n=1)
                if not preview.empty:
                    print(f"Verified! Sink table '{sink_table}' was created successfully and contains data.")
                    break
                else:
                    print(f"Job reported 'Completed' but sink table '{sink_table}' is empty!")
                    sys.exit(1)
            except Exception as e:
                print(f"Job reported 'Completed' but verifying sink table '{sink_table}' failed: {e}")
                print("Treating as FAILURE due to missing output.")
                sys.exit(1)
                
        elif status in ("Failed", "Cancelled"):
            print(f"Job finished with status: {status}")
            if "failureReason" in job_data:
                print(f"Failure Reason: {job_data['failureReason']}")
            elif "error" in job_data:
                print(f"Error: {job_data['error']}")
            sys.exit(1)
            
        time.sleep(10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Deploy and run a Fabric Notebook")
    parser.add_argument("--notebook", required=True, help="Path to the generated notebook (.py or .ipynb)")
    parser.add_argument("--workspace-id", required=True, help="Fabric Workspace ID")
    parser.add_argument("--lakehouse-id", required=True, help="Fabric Lakehouse ID to attach to the notebook")
    args = parser.parse_args()
    
    deploy_and_run_notebook(args.notebook, args.workspace_id, args.lakehouse_id)
