from __future__ import annotations
from datetime import datetime
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.models import AlertHistory, Alert, Site

async def log_history(
    session: AsyncSession,
    *,
    site: Site,
    alert: Alert,
    event_type: str,  # "RAISED" | "STATE_CHANGE" | "RECOVERED"
) -> None:
    rec = AlertHistory(
        site_id=site.id,
        host_name=alert.host_name,
        service_desc=alert.service_desc,
        dedup_key=alert.dedup_key,
        state=alert.checkmk_state,
        plugin_output=alert.plugin_output,
        ack=alert.is_acknowledged,
        downtime=alert.in_downtime,
        event_type=event_type,
        event_time=datetime.utcnow(),
        ticket_id=alert.ticket_id,
    )
    session.add(rec)
