from __future__ import annotations
from datetime import datetime
from typing import Optional, Tuple
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.models import Alert, Site


def dedup_key(site_name: str, host: str, service: Optional[str]) -> str:
    if service:
        return f"{site_name}:{host}:{service}"
    return f"{site_name}:{host}:_HOST_"


async def ensure_site(session: AsyncSession, *, name: str, url: str | None, host: str, port: int) -> Site:
    stmt = select(Site).where(Site.name == name)
    res = await session.execute(stmt)
    site = res.scalar_one_or_none()
    if site:
        # update transport details if changed
        changed = False
        if site.url != url:
            site.url = url
            changed = True
        if site.livestatus_host != host:
            site.livestatus_host = host
            changed = True
        if site.livestatus_port != port:
            site.livestatus_port = port
            changed = True
        if changed:
            await session.flush()
        return site
    site = Site(name=name, url=url, type="RAW", livestatus_host=host, livestatus_port=port)
    session.add(site)
    await session.flush()
    return site


async def upsert_service_alert(
    session: AsyncSession,
    *,
    site: Site,
    host_name: str,
    service_desc: str,
    state: int,
    last_state_change_epoch: int | None,
    acknowledged: int,
    downtime_depth: int,
    plugin_output: str | None,
) -> Tuple[Alert, bool, bool]:
    """Upsert a service-level alert.
    Returns: (Alert, created: bool, state_changed: bool)
    """
    key = dedup_key(site.name, host_name, service_desc)
    stmt = select(Alert).where(Alert.dedup_key == key)
    res = await session.execute(stmt)
    row = res.scalar_one_or_none()
    now = datetime.utcnow()
    last_change_dt = datetime.utcfromtimestamp(last_state_change_epoch) if last_state_change_epoch else None

    created = False
    state_changed = False

    if row is None:
        row = Alert(
            site_id=site.id,
            host_name=host_name,
            service_desc=service_desc,
            dedup_key=key,
            checkmk_state=state,
            plugin_output=plugin_output,
            is_acknowledged=bool(acknowledged),
            in_downtime=bool(downtime_depth > 0),
            first_seen=now,
            last_seen=now,
            last_state_change=last_change_dt,
            occurrence_count=1,
        )
        session.add(row)
        created = True
        return row, created, state_changed

    if row.checkmk_state != state:
        state_changed = True

    row.checkmk_state = state
    row.plugin_output = plugin_output
    row.is_acknowledged = bool(acknowledged)
    row.in_downtime = bool(downtime_depth > 0)
    row.last_seen = now
    row.occurrence_count = (row.occurrence_count or 0) + 1
    if state_changed:
        row.last_state_change = last_change_dt or now

    return row, created, state_changed


async def upsert_host_alert(
    session: AsyncSession,
    *,
    site: Site,
    host_name: str,
    state: int,
    last_state_change_epoch: int | None,
    acknowledged: int,
    downtime_depth: int,
    plugin_output: str | None,
) -> Tuple[Alert, bool, bool]:
    """Upsert a host-level alert.
    Returns: (Alert, created: bool, state_changed: bool)
    """
    key = dedup_key(site.name, host_name, None)
    stmt = select(Alert).where(Alert.dedup_key == key)
    res = await session.execute(stmt)
    row = res.scalar_one_or_none()
    now = datetime.utcnow()
    last_change_dt = datetime.utcfromtimestamp(last_state_change_epoch) if last_state_change_epoch else None

    created = False
    state_changed = False

    if row is None:
        row = Alert(
            site_id=site.id,
            host_name=host_name,
            service_desc=None,
            dedup_key=key,
            checkmk_state=state,
            plugin_output=plugin_output,
            is_acknowledged=bool(acknowledged),
            in_downtime=bool(downtime_depth > 0),
            first_seen=now,
            last_seen=now,
            last_state_change=last_change_dt,
            occurrence_count=1,
        )
        session.add(row)
        created = True
        return row, created, state_changed

    if row.checkmk_state != state:
        state_changed = True

    row.checkmk_state = state
    row.plugin_output = plugin_output
    row.is_acknowledged = bool(acknowledged)
    row.in_downtime = bool(downtime_depth > 0)
    row.last_seen = now
    row.occurrence_count = (row.occurrence_count or 0) + 1
    if state_changed:
        row.last_state_change = last_change_dt or now

    return row, created, state_changed
