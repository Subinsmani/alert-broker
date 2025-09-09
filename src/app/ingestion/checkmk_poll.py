from __future__ import annotations
import os
import asyncio
from typing import List, Dict, Any

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.db import SessionLocal, engine
from app.core.models import Site
from app.core.upsert import ensure_site, upsert_service_alert, upsert_host_alert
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
        url  = os.getenv(prefix + "URL")
        if not host:
            print(f"[warn] Site {sid} skipped (missing {prefix}LIVESTATUS_HOST)")
            continue
        sites.append({"id": sid, "name": name, "host": host, "port": port, "url": url})
    return sites

async def poll_site(session: AsyncSession, site_cfg: Dict[str, Any]) -> None:
    # Ensure site row exists/updated
    site = await ensure_site(
        session,
        name=site_cfg["name"],
        url=site_cfg.get("url"),
        host=site_cfg["host"],
        port=site_cfg["port"],
    )

    client = LivestatusClient(site_cfg["host"], site_cfg["port"])
    try:
        # Non-OK services
        services = await client.query(build_services_query())
        for s in services:
            # columns order in query: host_name, description, state, last_state_change, acknowledged, scheduled_downtime_depth, plugin_output
            await upsert_service_alert(
                session,
                site=site,
                host_name=s[0],
                service_desc=s[1],
                state=int(s[2]),
                last_state_change_epoch=int(s[3]) if s[3] is not None else None,
                acknowledged=int(s[4]) if s[4] is not None else 0,
                downtime_depth=int(s[5]) if s[5] is not None else 0,
                plugin_output=s[6] if len(s) > 6 else None,
            )

        # Non-OK hosts
        hosts = await client.query(build_hosts_query())
        for h in hosts:
            # columns order: host_name, state, last_state_change, acknowledged, scheduled_downtime_depth, plugin_output
            await upsert_host_alert(
                session,
                site=site,
                host_name=h[0],
                state=int(h[1]),
                last_state_change_epoch=int(h[2]) if h[2] is not None else None,
                acknowledged=int(h[3]) if h[3] is not None else 0,
                downtime_depth=int(h[4]) if h[4] is not None else 0,
                plugin_output=h[5] if len(h) > 5 else None,
            )

    except Exception as e:
        print(f"[error] Poll failed for site={site_cfg['name']} @ {site_cfg['host']}:{site_cfg['port']} -> {e}")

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
                    # Poll each site sequentially (can make parallel later)
                    for site in sites:
                        await poll_site(session, site)
                # commit happens by session.begin() context manager
        except Exception as e:
            print(f"[error] Poll cycle failed: {e}")

        await asyncio.sleep(poll_interval)

if __name__ == "__main__":
    asyncio.run(main())
