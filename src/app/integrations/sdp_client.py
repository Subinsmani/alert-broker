from __future__ import annotations

import os
import json
from typing import Any, Dict, Optional

import httpx


class SDPError(RuntimeError):
    pass


class SDPClient:
    def __init__(self) -> None:
        base = os.getenv("SDP_BASE_URL", "").rstrip("/")
        if not base:
            raise SDPError("SDP_BASE_URL not set")
        self.base_url = f"{base}/api/v3"

        token = os.getenv("SDP_AUTHTOKEN")
        if not token:
            raise SDPError("SDP_AUTHTOKEN not set")
        self.authtoken = token

        self.portal_id = os.getenv("SDP_PORTAL_ID")  # optional in your setup

        # Defaults you provided / already had
        self.template_id = int(os.getenv("SDP_TEMPLATE_ID", "301"))
        self.requester_id = os.getenv("SDP_REQUESTER_ID")  # "184"
        self.status_resolved_id = os.getenv("SDP_STATUS_RESOLVED_ID")  # "301" in your env

        # Session
        self._client = httpx.AsyncClient(timeout=30)

    # ---------- low-level helpers ----------

    def _headers(self) -> Dict[str, str]:
        h = {
            "Accept": "application/vnd.manageengine.sdp.v3+json",
            # NOTE: for v3, we generally *do not* set Content-Type when sending multipart
        }
        h["authtoken"] = self.authtoken
        if self.portal_id:
            h["PORTALID"] = self.portal_id
        return h

    async def _post_json_as_input_data(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """
        Send payload under multipart/form-data key 'input_data' per SDP v3.
        """
        url = f"{self.base_url}/{path.lstrip('/')}"
        data = {"input_data": json.dumps(payload)}
        r = await self._client.post(url, headers=self._headers(), data=data)
        if r.status_code // 100 != 2:
            body = r.text
            raise SDPError(f"HTTP {r.status_code} for {url} // body: {body}")
        try:
            return r.json()
        except Exception:
            # In some cases SDP returns empty body on success; normalize to {}
            return {}

    async def _put_json_as_input_data(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        data = {"input_data": json.dumps(payload)}
        r = await self._client.put(url, headers=self._headers(), data=data)
        if r.status_code // 100 != 2:
            body = r.text
            raise SDPError(f"HTTP {r.status_code} for {url} // body: {body}")
        try:
            return r.json()
        except Exception:
            return {}

    async def _get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        r = await self._client.get(url, headers=self._headers(), params=params)
        if r.status_code // 100 != 2:
            body = r.text
            raise SDPError(f"HTTP {r.status_code} GET {url} // body: {body}")
        try:
            return r.json()
        except Exception:
            return {}

    # ---------- public API ----------

    async def health(self) -> Dict[str, Any]:
        # shallow check
        return await self._get("requests?limit=1")

    async def list_statuses(self) -> Dict[str, Any]:
        return await self._get("requests/statuses")

    async def get_request(self, request_id: str) -> Dict[str, Any]:
        return await self._get(f"requests/{request_id}")

    async def add_note(self, request_id: str, note_text: str) -> Dict[str, Any]:
        payload = {
            "note": {
                "description": note_text,
                "show_to_requester": True,
                "notify_technician": False,
            }
        }
        return await self._post_json_as_input_data(f"requests/{request_id}/notes", payload)

    async def set_status(self, request_id: str, status_id: int, reason: str = "") -> Dict[str, Any]:
        payload = {
            "request": {
                "status": {"id": status_id},
            }
        }
        if reason:
            payload["request"]["closure_info"] = {"closure_comments": reason}
        return await self._put_json_as_input_data(f"requests/{request_id}", payload)

    async def update_request(self, request_id: str, request_patch: Dict[str, Any]) -> Dict[str, Any]:
        # request_patch should be {"request": {...}}
        return await self._put_json_as_input_data(f"requests/{request_id}", request_patch)

    async def create_request(self, request_body: Dict[str, Any]) -> Dict[str, Any]:
        """
        request_body should be {"request": {...}}.
        We will ensure template_id and requester are present (if configured).
        The server expects multipart/form-data with 'input_data'.
        """
        req = request_body.get("request") or {}

        # enforce template
        req.setdefault("template", {"id": self.template_id})

        # enforce requester (ID wins; fall back to email if needed)
        if self.requester_id:
            req.setdefault("requester", {"id": int(self.requester_id)})

        # ensure wrapped
        payload = {"request": req}

        return await self._post_json_as_input_data("requests", payload)

    async def aclose(self) -> None:
        await self._client.aclose()
