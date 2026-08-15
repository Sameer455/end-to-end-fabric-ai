import requests
import base64
import json
from discovery.fabric_auth import get_fabric_token

token = get_fabric_token()
workspace_id = "fa8d87b8-74eb-45df-b868-2d9360c3dbd1"
pipeline_id = "e07b088b-dc30-432d-9e6d-0b38606d0676"

resp = requests.post(
    f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}/items/{pipeline_id}/getDefinition",
    headers={"Authorization": f"Bearer {token}"}
)

parts = resp.json()["definition"]["parts"]
for part in parts:
    print(f"--- {part['path']} ---")
    decoded = base64.b64decode(part["payload"]).decode("utf-8")
    print(decoded)
    print()
