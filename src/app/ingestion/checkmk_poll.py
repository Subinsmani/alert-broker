# src/app/ingestion/checkmk_poll.py
from __future__ import annotations

import asyncio
import json
import os
import socket
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable

from sqlalchemy import select, and_, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import OperationalError, SQLAlchemyError

from app.core.db import engine, Base, async_session_maker
from app.core.models import Site, Alert, AlertHistory

# ---------------------------------------------------------------------------
# Environment helpers
# ---------------------------------------------------------------------------

def _get_env(name: str, default: str | None = None) -> str:
    v = os.getenv(name, default)
    if v is None:
        raise RuntimeError(f"Missing required env var: {name}")
    return v

def _get_env_int(name: str, default: int) -> int:
    v = os.getenv(name, None)
    return int(v) if v is not None else default

def _csv_env(name: str, default: str = "") -> list[str]:
    raw = os.getenv(name, default)
    if not raw:
        return []
    return [x.strip() for x in raw.split(",") if x.strip()]

# ---------------------------------------------------------------------------
# DB readiness (resilient)  << ADDED
# ---------------------------------------------------------------------------

async def wait_for_db() -> None:
    """
    Wait until MariaDB is reachable and accepts queries.
    Uses exponential backoff; configurable via env:
      DB_WAIT_MAX_RETRIES (default 60)
      DB_WAIT_BASE_DELAY_SEC (default 0.5)
      DB_WAIT_MAX_DELAY_SEC (default 5)
    """
    max_retries = _get_env_int("DB_WAIT_MAX_RETRIES", 60)
    base_delay  = float(os.getenv("DB_WAIT_BASE_DELAY_SEC", "0.5"))
    max_delay   = float(os.getenv("DB_WAIT_MAX_DELAY_SEC", "5"))

    attempt = 0
    while True:
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            print("[db] ready")
            return
        except (OperationalError, SQLAlchemyError, OSError) as e:
            attempt += 1
            if attempt > max_retries:
                raise RuntimeError(f"DB not ready after {max_retries} attempts: {e}") from e
            delay = min(max_delay, base_delay * (2 ** (attempt - 1)))
            print(f"[db] not ready (attempt {attempt}/{max_retries}): {e}; retrying in {delay:.2f}s")
            await asyncio.sleep(delay)

# ---------------------------------------------------------------------------
# Livestatus client (RAW + CEE safe)
# ---------------------------------------------------------------------------

def _recv_all(sock: socket.socket, timeout: float = 5.0) -> bytes:
    sock.settimeout(timeout)
    chunks: list[bytes] = []
    while True:
        try:
            data = sock.recv(65536)
            if not data:
                break
            chunks.append(data)
        except socket.timeout:
            break
    return b"".join(chunks)

def livestatus_query(host: str, port: int, lines: Iterable[str]) -> str:
    """
    Send a Livestatus query (TCP) and return raw response as text.
    We do not force OutputFormat; we parse JSON if present, else TSV fallback.
    """
    payload = "\n".join(lines) + "\n\n"
    with socket.create_connection((host, port), timeout=5.0) as s:
        s.sendall(payload.encode("utf-8"))
        raw = _recv_all(s, timeout=5.0)
    return raw.decode("utf-8", errors="replace")

def _parse_livestatus(raw: str) -> list[dict[str, Any]] | list[list[str]]:
    """
    Try JSON first; if it fails, treat each line as TSV with ';' delimiter.
    For TSV we do NOT have headers in RAW by default (ResponseHeader: off),
    so callers must know the column order and map themselves.
    """
    raw = raw.strip()
    if not raw:
        return []

    # Try JSON
    try:
        data = json.loads(raw)
        # CEE returns list of dicts; RAW-with-JSON (if enabled) same idea.
        if isinstance(data, list):
            return data
        # Some Livestatus builds return {"columns":[...],"data":[...]}
        if isinstance(data, dict) and "data" in data:
            return data["data"]  # type: ignore[index]
    except Exception:
        pass

    # Fallback TSV lines (";")
    lines = [ln for ln in raw.splitlines() if ln.strip()]
    # drop livestatus error headers if any (e.g., "200 0" etc.)
    if lines and lines[0].startswith(("200 ", "404 ", "400 ", "500 ")):
        lines = lines[1:]

    rows: list[list[str]] = []
    for ln in lines:
        # most RAW outputs use semicolon as field delimiter when we don't
        # request JSON explicitly
        rows.append([x for x in ln.split(";")])
    return rows

# ---------------------------------------------------------------------------
# Poll logic
# ---------------------------------------------------------------------------

@dataclass
class SiteCfg:
    site_id: str
    name: str
    host: str
    port: int
    url: str | None
    blacklist_contains: list[str]
    blacklist_hosts: list[str]

def load_sites_from_env() -> list[SiteCfg]:
    site_ids = [x.strip() for x in _get_env("CKMK_SITE_IDS", "").split(",") if x.strip()]
    if not site_ids:
        raise RuntimeError("CKMK_SITE_IDS is empty. Example: CKMK_SITE_IDS=DWK,GER")

    def one(prefix: str) -> SiteCfg:
        # Specific per-site keys
        host = _get_env(f"CKMK_{prefix}_LIVESTATUS_HOST")
        port = _get_env_int(f"CKMK_{prefix}_LIVESTATUS_PORT", 6557)
        name = _get_env(f"CKMK_{prefix}_NAME", prefix)
        url = os.getenv(f"CKMK_{prefix}_URL", None)
        bl_contains = _csv_env(f"CKMK_{prefix}_BLACKLIST_CONTAINS")
        bl_hosts = _csv_env(f"CKMK_{prefix}_BLACKLIST_HOSTS")
        # Apply global blacklist as well
        gl_contains = _csv_env("CKMK_BLACKLIST_CONTAINS")
        gl_hosts = _csv_env("CKMK_BLACKLIST_HOSTS")
        return SiteCfg(
            site_id=prefix,
            name=name,
            host=host,
            port=port,
            url=url,
            blacklist_contains=sorted(set(bl_contains + gl_contains)),
            blacklist_hosts=sorted(set(bl_hosts + gl_hosts)),
        )

    return [one(sid) for sid in site_ids]

async def seed_sites(session: AsyncSession, cfgs: list[SiteCfg]) -> tuple[int, int]:
    inserted, updated = 0, 0
    for c in cfgs:
        res = await session.execute(select(Site).where(Site.name == c.site_id))
        row = res.scalar_one_or_none()
        if row is None:
            session.add(Site(
                name=c.site_id,
                url=c.url,
                type="RAW",  # conservative default; CEE also works
                livestatus_host=c.host,
                livestatus_port=c.port,
            ))
            inserted += 1
        else:
            changed = False
            if row.livestatus_host != c.host:
                row.livestatus_host = c.host; changed = True
            if row.livestatus_port != c.port:
                row.livestatus_port = c.port; changed = True
            if row.url != c.url:
                row.url = c.url; changed = True
            if changed:
                updated += 1
    await session.commit()
    return inserted, updated

def _blacklisted(
    cfg: SiteCfg,
    host: str,
    service_desc: str | None,
    plugin_output: str | None,
) -> bool:
    if host in cfg.blacklist_hosts:
        return True
    haystacks = [host, service_desc or "", plugin_output or ""]
    for needle in cfg.blacklist_contains:
        for hay in haystacks:
            if needle and needle.lower() in hay.lower():
                return True
    return False

async def upsert_alert(
    session: AsyncSession,
    site_id: int,
    host_name: str,
    service_desc: str | None,
    state: int,
    plugin_output: str | None,
    ack: bool,
    downtime: bool,
    when: datetime,
) -> None:
    # dedup_key policy
    sdesc = service_desc if service_desc else "_HOST_"
    dedup_key = f"{site_id}:{host_name}:{sdesc}"

    # Lookup alert by dedup_key
    res = await session.execute(
        select(Alert).where(Alert.dedup_key == dedup_key)
    )
    alert = res.scalar_one_or_none()
    if alert is None:
        # new
        alert = Alert(
            site_id=site_id,
            host_name=host_name,
            service_desc=None if sdesc == "_HOST_" else sdesc,
            dedup_key=dedup_key,
            checkmk_state=state,
            plugin_output=plugin_output,
            is_acknowledged=ack,
            in_downtime=downntime_to_bool(downtime),
            first_seen=when,
            last_seen=when,
            last_state_change=when,  # best-effort
            occurrence_count=1,
        )
        session.add(alert)
    else:
        # existing
        alert.checkmk_state = state
        alert.plugin_output = plugin_output
        alert.is_acknowledged = ack
        alert.in_downtime = downntime_to_bool(downtime)
        alert.last_seen = when
        alert.occurrence_count = (alert.occurrence_count or 0) + 1

    # history
    session.add(AlertHistory(
        site_id=site_id,
        host_name=host_name,
        service_desc=None if sdesc == "_HOST_" else sdesc,
        dedup_key=dedup_key,
        state=state,
        plugin_output=plugin_output,
        ack=ack,
        downtime=downntime_to_bool(downtime),
        event_type="RAISED" if state else "RECOVERED",
        event_time=when,
        ticket_id=alert.ticket_id if alert else None,
    ))

def downntime_to_bool(x: Any) -> bool:
    if isinstance(x, bool):
        return x
    if isinstance(x, (int, float)):
        return bool(int(x))
    if isinstance(x, str):
        return x.strip().lower() in ("1", "true", "yes", "y")
    return False

async def poll_once(session: AsyncSession, cfg: SiteCfg) -> tuple[int, int]:
    # Resolve site row (need numeric id)
    res = await session.execute(select(Site).where(Site.name == cfg.site_id))
    site = res.scalar_one_or_none()
    if not site:
        return (0, 0)

    now = datetime.utcnow()

    svc_cols = [
        "host_name",
        "description",
        "state",
        "plugin_output",
        "acknowledged",
        "in_downtime",
        "last_state_change",
    ]
    host_cols = [
        "host_name",
        "state",
        "plugin_output",
        "acknowledged",
        "in_downtime",
        "last_state_change",
    ]

    # Try query without OutputFormat first (RAW safe)
    svc_lines = [
        "GET services",
        f"Columns: {' '.join(svc_cols)}",
        "Filter: state >= 0",
        "ResponseHeader: off",
    ]
    host_lines = [
        "GET hosts",
        f"Columns: {' '.join(host_cols)}",
        "Filter: state >= 0",
        "ResponseHeader: off",
    ]

    svc_raw = livestatus_query(cfg.host, cfg.port, svc_lines)
    host_raw = livestatus_query(cfg.host, cfg.port, host_lines)

    svc_rows = _parse_livestatus(svc_raw)
    host_rows = _parse_livestatus(host_raw)

    svc_count = 0
    host_count = 0

    # services: TSV fallback returns list[list[str]]
    if isinstance(svc_rows, list) and svc_rows and isinstance(svc_rows[0], list):
        # TSV mode
        for row in svc_rows:
            try:
                h, desc, st, out, ack, dt, _ = row[:7]
                st_i = int(st)
                if _blacklisted(cfg, h, desc, out):
                    continue
                await upsert_alert(
                    session=session,
                    site_id=site.id,
                    host_name=h,
                    service_desc=desc,
                    state=st_i,
                    plugin_output=out,
                    ack=bool(int(ack)) if str(ack).isdigit() else downntime_to_bool(ack),
                    downtime=bool(int(dt)) if str(dt).isdigit() else downntime_to_bool(dt),
                    when=now,
                )
                svc_count += 1
            except Exception:
                # ignore malformed line
                continue
    else:
        # JSON-like (list[dict])
        for itm in svc_rows or []:
            try:
                h = itm["host_name"]
                desc = itm["description"]
                st_i = int(itm["state"])
                out = itm.get("plugin_output")
                ack = itm.get("acknowledged", False)
                dt = itm.get("in_downtime", False)
                if _blacklisted(cfg, h, desc, out):
                    continue
                await upsert_alert(
                    session=session,
                    site_id=site.id,
                    host_name=h,
                    service_desc=desc,
                    state=st_i,
                    plugin_output=out,
                    ack=downntime_to_bool(ack),
                    downtime=downntime_to_bool(dt),
                    when=now,
                )
                svc_count += 1
            except Exception:
                continue

    # hosts: same handling
    if isinstance(host_rows, list) and host_rows and isinstance(host_rows[0], list):
        for row in host_rows:
            try:
                h, st, out, ack, dt, _ = row[:6]
                st_i = int(st)
                if _blacklisted(cfg, h, None, out):
                    continue
                await upsert_alert(
                    session=session,
                    site_id=site.id,
                    host_name=h,
                    service_desc=None,
                    state=st_i,
                    plugin_output=out,
                    ack=bool(int(ack)) if str(ack).isdigit() else downntime_to_bool(ack),
                    downtime=bool(int(dt)) if str(dt).isdigit() else downntime_to_bool(dt),
                    when=now,
                )
                host_count += 1
            except Exception:
                continue
    else:
        for itm in host_rows or []:
            try:
                h = itm["host_name"]
                st_i = int(itm["state"])
                out = itm.get("plugin_output")
                ack = itm.get("acknowledged", False)
                dt = itm.get("in_downtime", False)
                if _blacklisted(cfg, h, None, out):
                    continue
                await upsert_alert(
                    session=session,
                    site_id=site.id,
                    host_name=h,
                    service_desc=None,
                    state=st_i,
                    plugin_output=out,
                    ack=downntime_to_bool(ack),
                    downtime=downntime_to_bool(dt),
                    when=now,
                )
                host_count += 1
            except Exception:
                continue

    await session.commit()
    return svc_count, host_count

# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

async def main() -> None:
    # Ensure DB is actually reachable before we do anything  << ADDED
    await wait_for_db()

    # Ensure tables exist for this process, too
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    poll_interval = _get_env_int("CKMK_POLL_INTERVAL_SEC", 20)
    sites_cfg = load_sites_from_env()
    print(f"[info] Polling every {poll_interval}s")

    # seed sites table each loop (upsert) so env changes are picked up
    while True:
        try:
            async with async_session_maker() as session:
                inserted, updated = await seed_sites(session, sites_cfg)
                print(f"[seed] sites={[c.site_id for c in sites_cfg]} (inserted={inserted}, updated={updated})")

                # reload with DB id’s
                # (we reuse sites_cfg for host/port but need DB row id during upsert)
                for cfg in sites_cfg:
                    try:
                        svc, host = await poll_once(session, cfg)
                        print(f"[poll:{cfg.site_id}] done at {datetime.utcnow()} (svc={svc} host={host})")
                    except Exception as e:
                        print(f"[poll:{cfg.site_id}] failed: {e}")
        except Exception as e:
            print(f"[loop] error: {e}")

        await asyncio.sleep(poll_interval)

if __name__ == "__main__":
    asyncio.run(main())
