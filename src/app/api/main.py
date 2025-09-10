from __future__ import annotations

import os
import socket
import asyncio
import redis.asyncio as redis
from fastapi import FastAPI, Depends, Query, HTTPException
from sqlalchemy import select, text, and_
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db import engine, Base, get_session, SessionLocal
from app.core.models import Alert, Site
from app.integrations.sdp_client import SDPClient
from app.workers.sdp_validator import validate_alert_against_sdp

app = FastAPI(title="Alert Broker")

# ---------- DB readiness ----------
async def _wait_for_db() -> None:
    max_tries = int(os.getenv("DB_CONNECT_MAX_RETRIES", "40"))
    delay = float(os.getenv("DB_CONNECT_RETRY_INTERVAL", "1.5"))
    last_err: Exception | None = None
    for _ in range(max_tries):
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            return
        except Exception as e:
            last_err = e
            await asyncio.sleep(delay)
    raise RuntimeError(
        f"DB not ready after {max_tries} attempts: {type(last_err).__name__}: {last_err}"
    )

# ---------- One-time validator on startup ----------
async def _startup_validate_once() -> None:
    """
    Kick a single-pass validator after startup.
    Controls:
      - VALIDATE_ON_STARTUP=1 to enable (default 1)
      - VALIDATE_ON_STARTUP_LIMIT (default 500)
    """
    if os.getenv("VALIDATE_ON_STARTUP", "1") not in ("1", "true", "TRUE", "yes", "YES"):
        return

    limit = int(os.getenv("VALIDATE_ON_STARTUP_LIMIT", "500"))
    try:
        async with SessionLocal() as session:
            stmt = select(Alert).order_by(Alert.last_seen.desc()).limit(limit)
            res = await session.execute(stmt)
            alerts = [row[0] for row in res.all()]

            for a in alerts:
                try:
                    await validate_alert_against_sdp(a, session)
                except Exception as e:
                    # soft-fail per alert; continue others
                    print(f"[startup-validate] alert_id={a.id} skipped: {e}")
            await session.commit()
        print(f"[startup-validate] completed for up to {limit} alerts")
    except Exception as e:
        # Don’t crash the API if this fails; it’s a best-effort warmup
        print(f"[startup-validate] failed: {type(e).__name__}: {e}")

@app.on_event("startup")
async def on_startup():
    await _wait_for_db()
    async with engine.begin() as conn:
        # ensure we only create missing tables
        await conn.run_sync(lambda sync: Base.metadata.create_all(sync, checkfirst=True))
    asyncio.create_task(_startup_validate_once())

# ---------- Base endpoints ----------
@app.get("/")
async def root():
    return {"status": "Alert Broker base is running!"}

@app.get("/health")
async def health():
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False

    r = redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
    )
    try:
        redis_ok = bool(await r.ping())
    except Exception:
        redis_ok = False
    finally:
        await r.close()

    return {
        "service": "alert-broker",
        "hostname": socket.gethostname(),
        "db_ok": db_ok,
        "redis_ok": redis_ok,
    }

STATE_TEXT = {0: "OK", 1: "WARN", 2: "CRIT", 3: "UNKNOWN"}

@app.get("/alerts")
async def list_alerts(
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    site: str | None = None,               # e.g. "DWK" or "GER"
    min_state: int = Query(1, ge=0, le=3), # default show non-OK (>=1)
    ack: bool | None = None,               # filter acknowledged
    downtime: bool | None = None,          # filter downtime
    search: str | None = None,             # substring match on host/service/output
    session: AsyncSession = Depends(get_session),
):
    conds = []
    stmt = select(Alert, Site.name).join(Site, Site.id == Alert.site_id)

    if site:
        conds.append(Site.name == site)
    if min_state is not None:
        conds.append(Alert.checkmk_state >= min_state)
    if ack is not None:
        conds.append(Alert.is_acknowledged == ack)
    if downtime is not None:
        conds.append(Alert.in_downtime == downtime)
    if search:
        like = f"%{search}%"
        conds.append(
            and_(
                (Alert.host_name.ilike(like))
                | (Alert.service_desc.ilike(like))
                | (Alert.plugin_output.ilike(like))
            )
        )

    if conds:
        stmt = stmt.where(and_(*conds))

    stmt = stmt.order_by(Alert.last_seen.desc()).offset(offset).limit(limit)
    res = await session.execute(stmt)
    rows = res.all()

    out = []
    for alert, site_name in rows:
        out.append({
            "id": alert.id,
            "site": site_name,
            "site_id": alert.site_id,
            "host_name": alert.host_name,
            "service_desc": alert.service_desc,
            "state": alert.checkmk_state,
            "state_text": STATE_TEXT.get(alert.checkmk_state, "UNKNOWN"),
            "plugin_output": alert.plugin_output,
            "dedup_key": alert.dedup_key,
            "ticket_id": alert.ticket_id,
            "ack": alert.is_acknowledged,
            "downtime": alert.in_downtime,
            "first_seen": alert.first_seen,
            "last_seen": alert.last_seen,
            "last_state_change": alert.last_state_change,
        })
    return out

# ---------- SDP health ----------
@app.get("/integrations/sdp/health")
async def sdp_health():
    try:
        client = SDPClient()
        result = await client.health()
        return result
    except Exception as e:
        raise HTTPException(
            status_code=502,
            detail=f"SDP health check failed: {type(e).__name__}: {e}"
        )

# ---------- Validator endpoints ----------
@app.post("/integrations/sdp/validate/{alert_id}")
async def sdp_validate_one(alert_id: int, session: AsyncSession = Depends(get_session)):
    res = await session.execute(select(Alert).where(Alert.id == alert_id))
    alert = res.scalar_one_or_none()
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")

    try:
        rid = await validate_alert_against_sdp(alert, session)
        await session.commit()
        return {"ok": True, "request_id": rid}
    except Exception as e:
        await session.rollback()
        raise HTTPException(status_code=502, detail=f"validator failed: {e}")

@app.post("/integrations/sdp/validate_all")
async def sdp_validate_all(
    limit: int = Query(200, ge=1, le=2000),
    session: AsyncSession = Depends(get_session),
):
    stmt = select(Alert).order_by(Alert.last_seen.desc()).limit(limit)
    res = await session.execute(stmt)
    alerts = [row[0] for row in res.all()]

    updated = []
    for a in alerts:
        try:
            rid = await validate_alert_against_sdp(a, session)
            updated.append({"alert_id": a.id, "request_id": rid})
        except Exception as e:
            updated.append({"alert_id": a.id, "error": str(e)})

    await session.commit()
    return {"ok": True, "count": len(updated), "results": updated}
