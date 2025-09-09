from __future__ import annotations
import os, time
from typing import Dict, Any, Optional
import httpx

def _bool(env: str, default: bool = True) -> bool:
    v = os.getenv(env)
    if v is None:
        return default
    return v.strip().lower() in ("1","true","yes","y","on")

class SDPClient:
    def __init__(self) -> None:
        self.mode = os.getenv("SDP_MODE", "onprem").lower().strip()
        base = os.getenv("SDP_BASE_URL", "").rstrip("/")
        base_path = os.getenv("SDP_BASE_PATH", "").strip().strip("/")
        if base_path:
            base = f"{base}/{base_path}"
        self.base_url = base
        if not self.base_url:
            raise RuntimeError("SDP_BASE_URL is required")

        self.verify_ssl = _bool("SDP_VERIFY_SSL", True)

        # On-Prem auth
        self.authtoken = os.getenv("SDP_AUTHTOKEN")
        self.portal_id = os.getenv("SDP_PORTAL_ID")  # <-- optional, but some installs need it

        # Cloud OAuth2
        self.client_id = os.getenv("SDP_OAUTH_CLIENT_ID")
        self.client_secret = os.getenv("SDP_OAUTH_CLIENT_SECRET")
        self.refresh_token = os.getenv("SDP_OAUTH_REFRESH_TOKEN")
        self.token_url = os.getenv("SDP_OAUTH_TOKEN_URL", "https://accounts.zoho.com/oauth/v2/token")

        self._access_token: Optional[str] = None
        self._access_expiry_ts: float = 0.0
        self.accept_header = "application/vnd.manageengine.sdp.v3+json"

    async def _get_cloud_access_token(self) -> str:
        if self._access_token and time.time() < (self._access_expiry_ts - 30):
            return self._access_token
        if not all([self.client_id, self.client_secret, self.refresh_token]):
            raise RuntimeError("Cloud OAuth2 requires SDP_OAUTH_CLIENT_ID/SECRET/REFRESH_TOKEN")
        async with httpx.AsyncClient(timeout=20.0, verify=self.verify_ssl) as http:
            r = await http.post(
                self.token_url,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": self.refresh_token,
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                },
            )
            r.raise_for_status()
            data = r.json()
            access = data.get("access_token")
            expires_in = int(data.get("expires_in", 3600))
            if not access:
                raise RuntimeError(f"OAuth token refresh failed: {data}")
            self._access_token = access
            self._access_expiry_ts = time.time() + expires_in
            return access

    async def _auth_headers(self) -> Dict[str, str]:
        headers = {"Accept": self.accept_header}
        if self.mode == "onprem":
            if not self.authtoken:
                raise RuntimeError("SDP_AUTHTOKEN is required for onprem mode")
            headers["authtoken"] = self.authtoken
            if self.portal_id:               # <-- include if provided
                headers["PORTALID"] = self.portal_id
            return headers
        elif self.mode == "cloud":
            token = await self._get_cloud_access_token()
            headers["Authorization"] = f"Bearer {token}"
            return headers
        else:
            raise RuntimeError(f"Unsupported SDP_MODE: {self.mode}")

    async def _get(self, path: str) -> httpx.Response:
        headers = await self._auth_headers()
        url = f"{self.base_url}{path}"
        async with httpx.AsyncClient(timeout=20.0, verify=self.verify_ssl) as http:
            r = await http.get(url, headers=headers)
            if r.status_code >= 400:
                # fallback: some on-prem builds accept authtoken only as query param
                if self.mode == "onprem" and "authtoken" in headers:
                    qp = {"authtoken": headers["authtoken"]}
                    if self.portal_id:
                        qp["PORTALID"] = self.portal_id
                    r2 = await http.get(url, headers={"Accept": self.accept_header}, params=qp)
                    if r2.status_code < 400:
                        return r2
                raise httpx.HTTPStatusError(
                    f"HTTP {r.status_code} for {url} // body: {r.text[:4000]}",
                    request=r.request, response=r
                )
            return r

    # ---------- Public helpers ----------
    async def health(self) -> Dict[str, Any]:
        # No query params - some builds reject 'limit'
        r = await self._get("/api/v3/requests")
        return {
            "ok": True,
            "mode": self.mode,
            "base_url": self.base_url,
            "status_code": r.status_code,
        }
