"""
fabric_auth.py
--------------
Authenticates to Microsoft Fabric using MSAL with a service principal.

Environment variables required (loaded from .env via python-dotenv):
    FABRIC_TENANT_ID      – Azure AD tenant ID
    FABRIC_CLIENT_ID      – Service principal (app) client ID
    FABRIC_CLIENT_SECRET  – Service principal client secret
"""

import os
from dotenv import load_dotenv
import msal

# Load .env from the project root (two levels up from this file).
_env_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_env_path)

# ---------------------------------------------------------------------------
# Read credentials from environment – fail early with a clear message if any
# required variable is missing.
# ---------------------------------------------------------------------------
_REQUIRED_VARS = ("FABRIC_TENANT_ID", "FABRIC_CLIENT_ID", "FABRIC_CLIENT_SECRET")

_missing = [v for v in _REQUIRED_VARS if not os.getenv(v)]
if _missing:
    raise EnvironmentError(
        f"Missing required environment variable(s): {', '.join(_missing)}. "
        "Make sure they are set in your .env file or shell environment."
    )

tenant_id: str = os.environ["FABRIC_TENANT_ID"]
client_id: str = os.environ["FABRIC_CLIENT_ID"]
client_secret: str = os.environ["FABRIC_CLIENT_SECRET"]

# MSAL authority URL for the target tenant.
_AUTHORITY = f"https://login.microsoftonline.com/{tenant_id}"

# Scope required for Microsoft Fabric REST API.
_FABRIC_SCOPES = ["https://api.fabric.microsoft.com/.default"]

# Scope required for OneLake / ADLS Gen2 storage access.
_ONELAKE_SCOPES = ["https://storage.azure.com/.default"]


def get_fabric_token() -> str:
    """Acquire a fresh OAuth2 access token for the Fabric API.

    A new ConfidentialClientApplication is created on every call so that no
    token is cached between invocations (simplicity over optimization).

    Returns
    -------
    str
        The raw access token string, ready to be used as a Bearer token.

    Raises
    ------
    RuntimeError
        If MSAL reports any error during token acquisition.  The error code
        and human-readable description from MSAL's result dict are included.
    """
    app = msal.ConfidentialClientApplication(
        client_id=client_id,
        client_credential=client_secret,
        authority=_AUTHORITY,
    )

    result: dict = app.acquire_token_for_client(scopes=_FABRIC_SCOPES)

    if "access_token" in result:
        return result["access_token"]

    # MSAL returns a dict with "error" and "error_description" on failure.
    error = result.get("error", "unknown_error")
    error_description = result.get("error_description", "No description provided by MSAL.")
    raise RuntimeError(
        f"Failed to acquire Fabric token.\n"
        f"  MSAL error        : {error}\n"
        f"  MSAL description  : {error_description}"
    )


def get_onelake_token() -> str:
    """Acquire a fresh OAuth2 access token for OneLake (ADLS Gen2).

    OneLake authenticates using the Azure Storage scope, not the Fabric
    REST API scope.  This token is suitable for use with the ``deltalake``
    Python package's ``storage_options={"bearer_token": token}``.

    Returns
    -------
    str
        The raw access token string for Azure Storage / OneLake.

    Raises
    ------
    RuntimeError
        If MSAL reports any error during token acquisition.
    """
    app = msal.ConfidentialClientApplication(
        client_id=client_id,
        client_credential=client_secret,
        authority=_AUTHORITY,
    )

    result: dict = app.acquire_token_for_client(scopes=_ONELAKE_SCOPES)

    if "access_token" in result:
        return result["access_token"]

    error = result.get("error", "unknown_error")
    error_description = result.get("error_description", "No description provided by MSAL.")
    raise RuntimeError(
        f"Failed to acquire OneLake token.\n"
        f"  MSAL error        : {error}\n"
        f"  MSAL description  : {error_description}"
    )
