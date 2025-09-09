from __future__ import annotations
import os, socket, asyncio
import redis.asyncio as redis
from fastapi import FastAPI, Depends
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.db import engine, Base, get_session
from app.core.models import Alert

app = FastAPI(title="Alert Broker")

@app.on_event("startup")
async def on_startup():
    # Create tables if not present (simple bootstrap; Alembic can replace this later)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

@app.get("/")
async def root():
    return {"status": "Alert Broker base is running!"}

@app.get("/health")
async def health():
    # DB check
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        db_ok = True
    except Exception as e:
        db_ok = False

    # Redis check
    r = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=int(os.getenv("REDIS_PORT", "6379")), decode_responses=True)
    try:
        pong = await r.ping()
        redis_ok = bool(pong)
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

@app.get("/alerts")
async def list_alerts(limit: int = 50, session: AsyncSession = Depends(get_session)):
    stmt = select(Alert).order_by(Alert.last_seen.desc()).limit(limit)
    res = await session.execute(stmt)
    items = res.scalars().all()
    return [
        {
            "id": a.id,
            "site_id": a.site_id,
            "host_name": a.host_name,
            "service_desc": a.service_desc,
            "state": a.checkmk_state,
            "plugin_output": a.plugin_output,
            "dedup_key": a.dedup_key,
            "ticket_id": a.ticket_id,
            "ack": a.is_acknowledged,
            "downtime": a.in_downtime,
            "first_seen": a.first_seen,
            "last_seen": a.last_seen,
        }
        for a in items
    ]
