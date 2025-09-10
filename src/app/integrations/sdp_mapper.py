from __future__ import annotations
import os
import re
from typing import Optional, Dict, Any

# ---- IDs (read from env when provided) ----
SDP_TEMPLATE_ID         = int(os.getenv("SDP_TEMPLATE_ID", "301"))   # your 301 template
SDP_MODE_ID             = int(os.getenv("SDP_MODE_ID", "301"))       # "CheckMK Alert"
SDP_REQUEST_TYPE_ID     = int(os.getenv("SDP_REQUEST_TYPE_ID", "1")) # Incident
SDP_SERVICE_CATEGORY_ID = int(os.getenv("SDP_SERVICE_CATEGORY_ID", "10"))  # Servers
SDP_CATEGORY_ID         = int(os.getenv("SDP_CATEGORY_ID", "23"))    # Alerts
SDP_STATUS_OPEN_ID      = int(os.getenv("SDP_STATUS_OPEN_ID", "2"))  # Open

# Site mapping: CheckMK site -> SDP Site
SITE_MAP = {
    "DWK": {"id": 2,   "name": "Dwarka"},
    "GER": {"id": 301, "name": "Hetzner"},
}

# State → impact/urgency (priority is NOT sent; SDP matrix derives it)
IMPACT_BY_STATE = {  # 1 High, 2 Medium, 3 Low
    "CRITICAL": 1,
    "WARNING":  2,
    "OK":       3,
    "RECOVERY": 3,
}
URGENCY_BY_STATE = {  # 1 Urgent, 2 High, 3 Normal, 4 Low
    "CRITICAL": 1,
    "WARNING":  3,
    "OK":       4,
    "RECOVERY": 4,
}

# UDFs
UDF_HOST = "udf_sline_3548"  # HOST

SUBCAT = {
    "CPU":               301,
    "Memory":            306,
    "Disk":              307,
    "Service":           308,
    "Network":           309,
    "Uptime":            310,
    "System Down":       311,
    "Host Unreachable":  312,
    "SSL Certificate":   313,
    "Connectivity":      314,
}
SUBCAT_RULES = [
    (r"\b(cpu|load|load average)\b",                           SUBCAT["CPU"]),
    (r"\b(mem|memory|ram)\b",                                  SUBCAT["Memory"]),
    (r"\b(disk|filesystem|fs |mount|zpool|zfs)\b",             SUBCAT["Disk"]),
    (r"\b(ssl|certificate|cert)\b",                            SUBCAT["SSL Certificate"]),
    (r"\b(uptime)\b",                                          SUBCAT["Uptime"]),
    (r"\b(host unreachable|packet loss|rta)\b",                SUBCAT["Host Unreachable"]),
    (r"\b(system down|host down)\b",                           SUBCAT["System Down"]),
    (r"\b(link|interface|bandwidth|network)\b",                SUBCAT["Network"]),
    (r"\b(connect|connection|timeout|refused|unreachable)\b",  SUBCAT["Connectivity"]),
]

def _pick_subcategory_id(service_desc: str) -> int:
    s = (service_desc or "").lower()
    for pat, sid in SUBCAT_RULES:
        if re.search(pat, s):
            return sid
    return SUBCAT["Service"]

def site_to_sdp(site_code: Optional[str]) -> Optional[Dict[str, Any]]:
    if not site_code:
        return None
    return SITE_MAP.get(site_code)

def _requester_field() -> Optional[dict]:
    """Requester is mandatory in your template. Use ID or email from env."""
    rid = os.getenv("SDP_REQUESTER_ID")
    if rid and rid.isdigit():
        return {"id": int(rid)}
    remail = os.getenv("SDP_REQUESTER_EMAIL")
    if remail:
        return {"email_id": remail}
    return None

def build_request_payload(
    site_code: Optional[str],
    host: str,
    service: str,
    state: str,
    output: str,
) -> Dict[str, Any]:
    # subject format: "Alert - HOST Service"
    state_u = (state or "").upper()
    impact = IMPACT_BY_STATE.get(state_u, 2)
    urgency = URGENCY_BY_STATE.get(state_u, 3)
    subcat = _pick_subcategory_id(service)

    req: Dict[str, Any] = {
        "template": {"id": SDP_TEMPLATE_ID},
        "mode": {"id": SDP_MODE_ID},
        "request_type": {"id": SDP_REQUEST_TYPE_ID},
        "service_category": {"id": SDP_SERVICE_CATEGORY_ID},
        "category": {"id": SDP_CATEGORY_ID},
        "status": {"id": SDP_STATUS_OPEN_ID},
        # DO NOT send "priority": matrix will derive from impact+urgency
        "impact": {"id": impact},
        "urgency": {"id": urgency},
        "subcategory": {"id": subcat},
        "subject": f"Alert - {host} {service}",
        "description": f"Host: {host}\nService: {service}\nState: {state_u}\nOutput: {output}",
        "udf_fields": {
            UDF_HOST: host,  # HOST UDF
        },
    }

    requester = _requester_field()
    if requester:
        req["requester"] = requester

    # NOTE: do NOT include site on create (your instance rejects it as “Extra key”).
    return {"request": req}

def build_site_patch(site_code: Optional[str]) -> Optional[dict]:
    site = site_to_sdp(site_code)
    if not site:
        return None
    return {"request": {"site": {"id": site["id"]}}}

# public alias for validator (keep regex helper private if you want)
pick_subcategory_id = _pick_subcategory_id

__all__ = [
    "site_to_sdp",
    "build_request_payload",
    "pick_subcategory_id",
    "PRIORITY_BY_STATE",
    "IMPACT_BY_STATE",
    "URGENCY_BY_STATE",
    "SITE_MAP",
]
