# src/app/workers/sdp_validator.py
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Optional, Dict, Any, Tuple, List

from sqlalchemy import select, desc
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import OperationalError

from app.core.models import Alert, Site, Incident
from app.integrations.sdp_client import SDPClient
from app.integrations.sdp_mapper import site_to_sdp, pick_subcategory_id

# -------------------- constants / env --------------------

STATE_TEXT = {0: "OK", 1: "WARNING", 2: "CRITICAL", 3: "UNKNOWN"}

SDP_MODE_ID = 301
SDP_TEMPLATE_ID = int(os.getenv("SDP_TEMPLATE_ID", "301"))

SDP_REQUESTER_ID = os.getenv("SDP_REQUESTER_ID")
SDP_REQUESTER_EMAIL = os.getenv("SDP_REQUESTER_EMAIL")

SDP_STATUS_RESOLVED_ID_ENV = os.getenv("SDP_STATUS_RESOLVED_ID")
SDP_STATUS_RESOLVED_NAME = (os.getenv("SDP_STATUS_RESOLVED_NAME", "").strip() or None)

# Custom field mapping (HOST)
UDF_HOST_FIELD = "udf_sline_3548"  # goes under request.udf_fields

# Fixed taxonomy per your template
SDP_SERVICE_CATEGORY_ID = 10   # Servers
SDP_CATEGORY_ALERTS_ID  = 23   # Alerts

# Impact/Urgency (priority derived by SDP matrix)
IMPACT_BY_STATE = {  # 1 High, 2 Medium, 3 Low
    "CRITICAL": 1,
    "WARNING": 2,
    "UNKNOWN": 2,
    "OK": 3,
    "RECOVERY": 3,
}
URGENCY_BY_STATE = {  # 1 Urgent, 2 High, 3 Normal, 4 Low
    "CRITICAL": 1,
    "WARNING": 3,
    "UNKNOWN": 3,
    "OK": 4,
    "RECOVERY": 4,
}

CLOSE_NOTE = "Auto-closed by Alert Broker (recovery)."

# -------------------- helpers --------------------

async def _site_code(session: AsyncSession, site_id: int) -> Optional[str]:
    res = await session.execute(select(Site.name).where(Site.id == site_id))
    row = res.first()
    return row[0] if row else None


def _impact_urgency_for_state(state_txt: str) -> Tuple[int, int]:
    st = (state_txt or "UNKNOWN").upper()
    return (
        IMPACT_BY_STATE.get(st, 2),
        URGENCY_BY_STATE.get(st, 3),
    )


async def _resolve_status_id(client: SDPClient) -> Optional[int]:
    """Prefer explicit env ID; else resolve by name. Returns None if not found."""
    if SDP_STATUS_RESOLVED_ID_ENV:
        try:
            return int(SDP_STATUS_RESOLVED_ID_ENV)
        except ValueError:
            pass

    if not SDP_STATUS_RESOLVED_NAME:
        return None

    try:
        data = await client.list_statuses()
        for key in ("request_statuses", "statuses"):
            for item in (data.get(key) or []):
                nm = str(item.get("name", ""))
                if nm.lower() == SDP_STATUS_RESOLVED_NAME.lower():
                    return int(item["id"])
    except Exception:
        pass
    return None


def _build_request_payload(
    *,
    site_code: Optional[str],
    host: str,
    service: str,
    state_txt: str,
    output: str,
) -> Dict[str, Any]:
    """
    Build SDP payload:
      - template 301
      - requester (id or email)
      - service_category=10, category=23, subcategory via mapper (IDs 301..314)
      - impact + urgency only (NO priority)
      - HOST -> request.udf_fields[udf_sline_3548]
      - site -> {"id": ...} if mapping available (DWK→Dwarka, GER→Hetzner)
    """
    impact_id, urgency_id = _impact_urgency_for_state(state_txt)
    subcat_id = pick_subcategory_id(service)  # your mapping (CPU=301, Memory=306, ...)

    req: Dict[str, Any] = {
        "template": {"id": SDP_TEMPLATE_ID},
        "mode": {"id": SDP_MODE_ID},
        "subject": f"Alert - {host} {service}",
        "description": (
            f"Host: {host}\n"
            f"Service: {service}\n"
            f"State: {state_txt}\n"
            f"Output: {output}"
        ),
        "service_category": {"id": SDP_SERVICE_CATEGORY_ID},
        "category": {"id": SDP_CATEGORY_ALERTS_ID},
        "subcategory": {"id": subcat_id},
        "impact": {"id": impact_id},
        "urgency": {"id": urgency_id},
        "udf_fields": {UDF_HOST_FIELD: host},   # <-- FIX: custom field must live here
    }

    if SDP_REQUESTER_ID:
        req["requester"] = {"id": int(SDP_REQUESTER_ID)}
    elif SDP_REQUESTER_EMAIL:
        req["requester"] = {"email_id": SDP_REQUESTER_EMAIL}

    if site_code:
        sdp_site = site_to_sdp(site_code)
        if sdp_site and sdp_site.get("id"):
            req["site"] = {"id": sdp_site["id"]}

    return {"request": req}


async def _pick_incident_for_dedup(session: AsyncSession, dedup_key: str) -> Optional[Incident]:
    """
    Tolerate duplicates: pick one row.
      1) prefer one already linked (has sdp_request_id)
      2) else newest row
    """
    res = await session.execute(
        select(Incident)
        .where(Incident.dedup_key == dedup_key)
        .order_by(desc(Incident.sdp_request_id.is_(None)), desc(Incident.id))
    )
    rows: List[Incident] = [r for r in res.scalars()]
    return rows[0] if rows else None


async def _load_or_create_incident(session: AsyncSession, alert: Alert) -> Incident:
    inc = await _pick_incident_for_dedup(session, alert.dedup_key)
    if inc:
        inc.alert_id = alert.id
        inc.site_id = alert.site_id
        return inc

    inc = Incident(
        alert_id=alert.id,
        sdp_request_id=None,
        ticket_id=None,
        status_id=None,
        status_name=None,  # last pushed state text
        impact_id=None,
        urgency_id=None,
        priority_id=None,
        technician_id=None,
        site_id=alert.site_id,
        mode_id=str(SDP_MODE_ID),
        dedup_key=alert.dedup_key,
        opened_at=datetime.now(timezone.utc),
        closed_at=None,
        created_at=datetime.now(),
        updated_at=datetime.now(),
        status="Open",
    )
    session.add(inc)
    await session.flush()
    return inc


async def _safe_commit(session: AsyncSession) -> None:
    try:
        await session.commit()
    except OperationalError:
        await session.rollback()
        await session.commit()


def _is_sdp_rate_limited(err_body: str | None) -> bool:
    if not err_body:
        return False
    return "maximum access limit" in err_body.lower()


# -------------------- SDP close helpers --------------------

async def _get_sdp_request_safe(client: SDPClient, sdp_id: str) -> Dict[str, Any]:
    try:
        data = await client.get_request(sdp_id)
        return (data or {}).get("request") or {}
    except Exception:
        return {}


async def _close_on_sdp_if_no_tech(client: SDPClient, sdp_id: str) -> bool:
    """
    Close on SDP if technician is NOT assigned.
    Returns True if a close attempt was made (and did not 400).
    """
    req = await _get_sdp_request_safe(client, sdp_id)
    tech_assigned = bool((req.get("technician") or {}).get("id"))
    if tech_assigned:
        return False

    status_id = await _resolve_status_id(client)
    patch: Dict[str, Any] = {
        "request": {
            "resolution": {"content": CLOSE_NOTE},
            "status_change_comments": CLOSE_NOTE,
        }
    }
    if status_id is not None:
        patch["request"]["status"] = {"id": status_id}
    elif SDP_STATUS_RESOLVED_NAME:
        patch["request"]["status"] = {"name": SDP_STATUS_RESOLVED_NAME}

    try:
        await client.update_request(sdp_id, patch)
        try:
            await client.add_note(sdp_id, "Recovery detected. Ticket closed.")
        except Exception:
            pass
        return True
    except Exception as e:
        msg = getattr(e, "body", None) or str(e)
        if _is_sdp_rate_limited(msg):
            return False
        raise


# -------------------- main entry --------------------

async def validate_alert_against_sdp(alert: Alert, session: AsyncSession) -> str:
    """
    - Single Incident per dedup_key (handles duplicates)
    - Create/update SDP request for non-OK states
    - OK/RECOVERY:
        * Close in DB FIRST (always)
        * Then, if SDP exists AND no technician → close in SDP (with status_change_comments + resolution)
        * If DB already closed earlier and SDP still open (no tech) → also close SDP
    - Never send 'priority' (matrix derives from impact+urgency)
    - Always mirror SDP id into Alert.ticket_id
    """
    client = SDPClient()

    state_txt = STATE_TEXT.get(alert.checkmk_state, "UNKNOWN")
    site_code = await _site_code(session, alert.site_id)

    payload = _build_request_payload(
        site_code=site_code,
        host=alert.host_name,
        service=alert.service_desc,
        state_txt=state_txt,
        output=alert.plugin_output or "",
    )

    inc = await _load_or_create_incident(session, alert)

    # ---------- OK / RECOVERY ----------
    if state_txt in ("OK", "RECOVERY"):
        # 1) Close in DB first
        inc.status = "Closed"
        inc.closed_at = datetime.now(timezone.utc)
        inc.status_name = state_txt
        inc.updated_at = datetime.now()
        await _safe_commit(session)

        # 2) Close on SDP if we have a ticket AND no technician
        if inc.sdp_request_id:
            try:
                await _close_on_sdp_if_no_tech(client, inc.sdp_request_id)
            except Exception:
                pass

        alert.ticket_id = inc.sdp_request_id or ""
        try:
            await session.commit()
        except OperationalError:
            await session.rollback()
            a = await session.get(Alert, alert.id)
            if a:
                a.ticket_id = alert.ticket_id
            await session.commit()

        return inc.sdp_request_id or ""

    # ---------- Non-OK ----------
    # Create if missing
    if not inc.sdp_request_id:
        if not (SDP_REQUESTER_ID or SDP_REQUESTER_EMAIL):
            raise RuntimeError("SDP requester not configured (SDP_REQUESTER_ID or SDP_REQUESTER_EMAIL)")

        try:
            resp = await client.create_request(payload)
        except Exception as e:
            msg = getattr(e, "body", None) or str(e)
            if _is_sdp_rate_limited(msg):
                return inc.sdp_request_id or ""
            raise

        req = resp.get("request") or {}
        new_id = str(req.get("id") or "")
        if not new_id:
            raise RuntimeError(f"SDP create_request returned no id: {resp}")

        inc.sdp_request_id = new_id
        inc.ticket_id = new_id
        inc.status = "Open"
        inc.status_name = state_txt
        imp_id, urg_id = _impact_urgency_for_state(state_txt)
        inc.impact_id = str(imp_id)
        inc.urgency_id = str(urg_id)
        inc.updated_at = datetime.now()

        try:
            await client.add_note(new_id, "Initial alert created by Alert Broker (Checkmk).")
        except Exception:
            pass

        alert.ticket_id = new_id
        await _safe_commit(session)
        return new_id

    # Already has SDP: update impact/urgency (and site) if changed; add state note if state changed
    need_state_note = inc.status_name != state_txt
    imp_id, urg_id = _impact_urgency_for_state(state_txt)
    need_iu_update = (inc.impact_id != str(imp_id)) or (inc.urgency_id != str(urg_id))

    if need_state_note or need_iu_update:
        patch: Dict[str, Any] = {
            "request": {
                "impact": {"id": imp_id},
                "urgency": {"id": urg_id},
                # (optional) include site if it can change dynamically
            }
        }
        if site_code:
            sdp_site = site_to_sdp(site_code)
            if sdp_site and sdp_site.get("id"):
                patch["request"]["site"] = {"id": sdp_site["id"]}

        try:
            await client.update_request(inc.sdp_request_id, patch)
        except Exception as e:
            msg = getattr(e, "body", None) or str(e)
            if _is_sdp_rate_limited(msg):
                return inc.sdp_request_id or ""
            raise

        if need_state_note:
            try:
                await client.add_note(inc.sdp_request_id, f"State updated: {state_txt}")
            except Exception:
                pass

        inc.status_name = state_txt
        inc.impact_id = str(imp_id)
        inc.urgency_id = str(urg_id)
        inc.updated_at = datetime.now()

    alert.ticket_id = inc.sdp_request_id or ""

    # Commit, retry on transient DB issues
    try:
        await session.commit()
    except OperationalError:
        await session.rollback()
        a = await session.get(Alert, alert.id)
        if a:
            a.ticket_id = alert.ticket_id
        await session.commit()

    return inc.sdp_request_id or ""
