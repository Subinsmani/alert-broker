from __future__ import annotations

import os
import json
import asyncio
import random
from typing import Any, Dict, Optional

import httpx


# ---------- retry helpers ----------

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
ENTITY_NOT_INITIALIZED = "Entity is not initialized"
MAX_ACCESS_LIMIT_MSG = "maximum access limit"
BLOCKED_URL_MSG = "URL blocked as maximum access limit"


def _is_rate_limited(body: str | None) -> bool:
    if not body:
        return False
    b = body.lower()
    return (
        MAX_ACCESS_LIMIT_MSG in b
        or "maximum access" in b
        or "too many" in b
        or BLOCKED_URL_MSG.lower() in b
    )


def _is_entity_not_initialized(body: str | None) -> bool:
    if not body:
        return False
    return ENTITY_NOT_INITIALIZED.lower() in body.lower()


# ---------- error ----------

class SDPError(RuntimeError):
    def __init__(self, status: int, body: str, url: str):
        super().__init__(f"HTTP {status} for {url} // body: {body}")
        self.status = status
        self.body = body
        self.url = url


# ---------- client ----------

class SDPClient:
    """
    Async SDP v3 client with targeted retries and both JSON + multipart forms.

    - POST/PUT with `form_input_data` will send multipart/form-data (field: input_data).
    - All requests have exponential backoff + jitter for 5xx/429 and well-known SDP messages.
    """

    def __init__(self) -> None:
        base = os.getenv("SDP_BASE_URL", "").rstrip("/")
        if not base:
            raise SDPError(599, "SDP_BASE_URL not set", url="(init)")
        # Allow callers to pass full base or the root; we normalize to <base>/api/v3
        if not base.endswith("/api/v3"):
            base = f"{base}/api/v3"
        self.base_url = base

        token = os.getenv("SDP_AUTHTOKEN")
        if not token:
            raise SDPError(599, "SDP_AUTHTOKEN not set", url="(init)")
        self.authtoken = token

        self.portal_id = os.getenv("SDP_PORTAL_ID")  # optional
        self.verify_ssl = os.getenv("SDP_VERIFY_SSL", "true").lower() not in ("0", "false", "no")

        # Defaults you had
        self.template_id = int(os.getenv("SDP_TEMPLATE_ID", "301"))
        self.requester_id = os.getenv("SDP_REQUESTER_ID")  # e.g. "184"
        self.status_resolved_id = os.getenv("SDP_STATUS_RESOLVED_ID")  # e.g. "301"

        # Retry knobs
        self.max_retries = int(os.getenv("SDP_RETRIES", "4"))
        self.base_delay = float(os.getenv("SDP_RETRY_BASE_DELAY", "0.7"))

        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(20.0, connect=10.0),
            verify=self.verify_ssl,
            headers={"Accept": "application/vnd.manageengine.sdp.v3+json"},
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    # ---------- low-level with retries ----------

    def _headers(self) -> Dict[str, str]:
        h = {
            "Accept": "application/vnd.manageengine.sdp.v3+json",
            "authtoken": self.authtoken,
        }
        if self.portal_id:
            h["PORTALID"] = self.portal_id
        return h

    async def _send(
        self,
        method: str,
        path: str,
        *,
        json_payload: Dict[str, Any] | None = None,
        form_input_data: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        attempt = 0
        last_exc: Optional[Exception] = None

        while attempt <= self.max_retries:
            try:
                headers = self._headers()

                if form_input_data is not None:
                    # Multipart form with 'input_data'
                    files = {
                        "input_data": (None, json.dumps(form_input_data), "application/json")
                    }
                    resp = await self._client.request(method, url, headers=headers, files=files)
                else:
                    if json_payload is not None:
                        headers["Content-Type"] = "application/vnd.manageengine.sdp.v3+json"
                    resp = await self._client.request(method, url, headers=headers, json=json_payload)

                status = resp.status_code
                text = resp.text

                if 200 <= status < 300:
                    try:
                        return resp.json()
                    except Exception:
                        return {}

                retryable = (status in RETRYABLE_STATUS_CODES) or _is_rate_limited(text)
                if status == 400 and _is_entity_not_initialized(text):
                    retryable = True

                if retryable and attempt < self.max_retries:
                    attempt += 1
                    delay = self.base_delay * (1.8 ** (attempt - 1)) + random.uniform(0, 0.4)
                    await asyncio.sleep(delay)
                    continue

                raise SDPError(status, text, url)

            except (httpx.TransportError, httpx.ReadTimeout) as e:
                last_exc = e
                if attempt < self.max_retries:
                    attempt += 1
                    delay = self.base_delay * (1.8 ** (attempt - 1)) + random.uniform(0, 0.4)
                    await asyncio.sleep(delay)
                    continue
                raise SDPError(598, repr(e), url)

        if last_exc:
            raise SDPError(598, repr(last_exc), url)
        raise SDPError(599, "unknown error", url)

    # ---------- public API ----------

    async def health(self) -> Dict[str, Any]:
        # basic list call
        return await self._send("GET", "requests?limit=1")

    async def list_statuses(self) -> Dict[str, Any]:
        return await self._send("GET", "requests/statuses")

    async def get_request(self, request_id: str) -> Dict[str, Any]:
        return await self._send("GET", f"requests/{request_id}")

    async def add_note(self, request_id: str, note_text: str) -> Dict[str, Any]:
        # You were using the note API with multipart input_data
        payload = {
            "note": {
                "description": note_text,
                "show_to_requester": True,
                "notify_technician": False,
            }
        }
        return await self._send("POST", f"requests/{request_id}/notes", form_input_data=payload)

    async def set_status(self, request_id: str, status_id: int, reason: str = "") -> Dict[str, Any]:
        payload = {"request": {"status": {"id": status_id}}}
        if reason:
            # some SDP setups only accept `status_change_comments` at root level for updates
            payload["request"]["status_change_comments"] = reason
        return await self._send("PUT", f"requests/{request_id}", form_input_data=payload)

    async def update_request(self, request_id: str, request_patch: Dict[str, Any]) -> Dict[str, Any]:
        # If patch includes status_change_comments or resolution, send as multipart (more compatible)
        if "request" in request_patch and any(
            k in request_patch["request"] for k in ("status_change_comments", "resolution")
        ):
            return await self._send("PUT", f"requests/{request_id}", form_input_data=request_patch)
        return await self._send("PUT", f"requests/{request_id}", json_payload=request_patch)

    async def create_request(self, request_body: Dict[str, Any]) -> Dict[str, Any]:
        """
        request_body should be {"request": {...}}.
        Enforce template + requester if not present. Send as JSON (works reliably);
        multipart is used only when the tenant requires comments/resolution fields.
        """
        req = dict(request_body.get("request") or {})

        req.setdefault("template", {"id": self.template_id})
        if self.requester_id:
            req.setdefault("requester", {"id": int(self.requester_id)})

        return await self._send("POST", "requests", json_payload={"request": req})
