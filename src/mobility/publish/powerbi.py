"""Trigger and wait for a Power BI semantic model refresh after the gold layer is rebuilt.

Uses a Microsoft Entra service principal (client credentials). Required env vars:
POWERBI_TENANT_ID, POWERBI_CLIENT_ID, POWERBI_CLIENT_SECRET, POWERBI_WORKSPACE_ID,
POWERBI_DATASET_ID. If they are absent the step is skipped (local / demo runs).
"""

from __future__ import annotations

import os
import time

from mobility.http_client import HttpClient, HttpError
from mobility.logging_utils import get_logger, kv

log = get_logger(__name__)

API = "https://api.powerbi.com/v1.0/myorg"
REQUIRED = ["POWERBI_TENANT_ID", "POWERBI_CLIENT_ID", "POWERBI_CLIENT_SECRET",
            "POWERBI_WORKSPACE_ID", "POWERBI_DATASET_ID"]


def _token(http: HttpClient, tenant: str, client_id: str, secret: str) -> str:
    resp = http.request(
        "POST",
        f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token",
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": secret,
            "scope": "https://analysis.windows.net/powerbi/api/.default",
        },
    )
    return resp.json()["access_token"]


def refresh_dataset(http: HttpClient | None = None, timeout_s: int = 1800,
                    poll_s: int = 30) -> str:
    missing = [v for v in REQUIRED if not os.environ.get(v)]
    if missing:
        log.info("Power BI refresh skipped: not configured", extra=kv(missing=missing))
        return "skipped"

    http = http or HttpClient()
    token = _token(http, os.environ["POWERBI_TENANT_ID"], os.environ["POWERBI_CLIENT_ID"],
                   os.environ["POWERBI_CLIENT_SECRET"])
    headers = {"Authorization": f"Bearer {token}"}
    base = (f"{API}/groups/{os.environ['POWERBI_WORKSPACE_ID']}"
            f"/datasets/{os.environ['POWERBI_DATASET_ID']}/refreshes")

    http.request("POST", base, headers=headers, json={"notifyOption": "NoNotification"})
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        time.sleep(poll_s)
        latest = http.request("GET", f"{base}?$top=1", headers=headers).json()["value"][0]
        status = latest["status"]  # Unknown (= in progress) | Completed | Failed | Disabled
        log.info("Power BI refresh status", extra=kv(status=status))
        if status == "Completed":
            return status
        if status in {"Failed", "Disabled"}:
            raise HttpError(f"Power BI refresh {status}: {latest.get('serviceExceptionJson')}")
    raise TimeoutError(f"Power BI refresh did not finish within {timeout_s}s")
