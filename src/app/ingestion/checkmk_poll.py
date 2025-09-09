from __future__ import annotations
import os
import asyncio
from typing import List, Dict, Any, Set
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from datetime import datetime

from app.core.db import SessionLocal
from app.core.models import Site, Alert
from app.core.upsert import ensure_site, upsert_service_alert, upsert_host_alert, dedup_key
from app.core.history import log_history
from app.ingestion.livestatus import LivestatusClient, build_services_query, build_hosts_query


def load_sites_from_env() -> List[Dict[str, Any]]:
    raw = os.getenv("CKMK_SITE_IDS", "")
    site_ids = [s.strip() for s in raw.split(",") if s.strip()]
    sites: List[Dict[str, Any]] = []
    for sid in site_ids:
        prefix = f"CKMK_{sid}_"
        host = os.getenv(prefix + "LIVESTATUS_HOST")
        port = int(os.getenv(prefix + "LIVESTATUS_PORT", "6557"))
        name = os.getenv(prefix + "NAME", sid)
        url = os.getenv(prefix + "URL")
        if not host:
            print(f"[warn] Site {sid} skipped (missing {prefix}LIVESTATUS_HOST)")
            continue
        sites.append({"id": sid, "name": name, "host": host, "port": port, "url": url})
    return sites


async def poll_site(session: AsyncSession, site_cfg: Dict[str, Any]) -> None:
    site = await ensure_site(
        session,
        name=site_cfg["name"],
        url=site_cfg.get("url"),
        host=site_cfg["host"],
        port=site_cfg["port"],
    )
    client = LivestatusClient(site_cfg["host"], site_cfg["port"])
    seen: Set[str] = set()
    now = datetime.utcnow()

    try:
        # --- Non-OK services ---
        services = await client.query(build_services_query())
        for s in services:
            host_name, svc, state, last_chg, ack, dt, out = (
                s[0], s[1], int(s[2]), s[3], s[4], s[5], s[6] if len(s) > 6 else None
            )
            alert, created, state_changed = await upsert_service_alert(
                session,
                site=site,
                host_name=host_name,
                service_desc=svc,
                state=state,
                last_state_change_epoch=int(last_chg) if last_chg is not None else None,
                acknowledged=int(ack) if ack is not None else 0,
                downtime_depth=int(dt) if dt is not None else 0,
                plugin_output=out,
            )
            seen.add(dedup_key(site.name, host_name, svc))
            if created:
                await log_history(session, site=site, alert=alert, event_type="RAISED")
            elif state_changed:
                await log_history(session, site=site, alert=alert, event_type="STATE_CHANGE")

        # --- Non-OK hosts ---
        hosts = await client.query(build_hosts_query())
        for h in hosts:
            host_name, state, last_chg, ack, dt, out = (
                h[0], int(h[1]), h[2], h[3], h[4], h[5] if len(h) > 5 else None
            )
            alert, created, state_changed = await upsert_host_alert(
                session,
                site=site,
                host_name=host_name,
                state=state,
                last_state_change_epoch=int(last_chg) if last_chg is not None else None,
                acknowledged=int(ack) if ack is not None else 0,
                downtime_depth=int(dt) if dt is not None else 0,
                plugin_output=out,
            )
            seen.add(dedup_key(site.name, host_name, None))
            if created:
                await log_history(session, site=site, alert=alert, event_type="RAISED")
            elif state_changed:
                await log_history(session, site=site, alert=alert, event_type="STATE_CHANGE")

        # --- Recovery detection ---
        stmt = select(Alert).where(Alert.site_id == site.id, Alert.checkmk_state >= 1)
        res = await session.execute(stmt)
        stale = res.scalars().all()
        for a in stale:
            if a.dedup_key not in seen:
                a.checkmk_state = 0
                a.plugin_output = "Recovered (OK)"
                a.last_seen = now
                await log_history(session, site=site, alert=a, event_type="RECOVERED")

    except Exception as e:
        print(
            f"[error] Poll failed for site={site_cfg['name']} "
            f"@ {site_cfg['host']}:{site_cfg['port']} -> {type(e).__name__}: {repr(e)}"
        )


async def main() -> None:
    poll_interval = int(os.getenv("CKMK_POLL_INTERVAL_SEC", "20"))
    sites = load_sites_from_env()
    if not sites:
        print("[fatal] No sites configured via CKMK_SITE_IDS; exiting.")
        return

    print(f"[info] Polling {len(sites)} sites every {poll_interval}s")

    while True:
        try:
            async with SessionLocal() as session:  # type: AsyncSession
                async with session.begin():
                    for site in sites:
                        await poll_site(session, site)
        except Exception as e:
            print(f"[error] Poll cycle failed: {type(e).__name__}: {repr(e)}")

        await asyncio.sleep(poll_interval)


if __name__ == "__main__":
    asyncio.run(main())
