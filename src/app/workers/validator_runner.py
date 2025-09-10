from __future__ import annotations

import os
import asyncio
from datetime import datetime, timezone

from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db import engine, async_session_maker
from app.core.models import Alert
from app.workers.sdp_validator import validate_alert_against_sdp

INTERVAL_SEC = float(os.getenv("VALIDATOR_INTERVAL_SEC", "10"))
BATCH_LIMIT  = int(os.getenv("VALIDATOR_BATCH_LIMIT", "400"))

async def _wait_for_db() -> None:
    max_tries = int(os.getenv("DB_CONNECT_MAX_RETRIES", "60"))
    delay     = float(os.getenv("DB_CONNECT_RETRY_INTERVAL", "1.5"))
    last_err: Exception | None = None
    for _ in range(max_tries):
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            return
        except Exception as e:
            last_err = e
            await asyncio.sleep(delay)
    raise RuntimeError(f"DB not ready: {type(last_err).__name__}: {last_err}")

async def _wait_for_schema() -> None:
    """
    Wait until required tables (alerts) exist. Avoid running create_all here to
    prevent collisions with API/poller doing migrations.
    """
    while True:
        try:
            async with engine.connect() as conn:
                # Will raise if table `alerts` doesn't exist yet.
                await conn.execute(text("SELECT 1 FROM alerts LIMIT 1"))
                # Optional: also check `incidents` table presence (created by API/poller)
                await conn.execute(text("SELECT 1 FROM incidents LIMIT 1"))
            return
        except OperationalError as e:
            # 1146 = table doesn't exist
            if getattr(e.orig, "args", None) and e.orig.args and e.orig.args[0] == 1146:
                await asyncio.sleep(2.0)
                continue
            # Other DB operational issues: keep waiting
            await asyncio.sleep(2.0)
        except Exception:
            await asyncio.sleep(2.0)

async def _tick_once() -> None:
    async with async_session_maker() as session:  # type: AsyncSession
        stmt = select(Alert).order_by(Alert.last_seen.desc()).limit(BATCH_LIMIT)
        res  = await session.execute(stmt)
        alerts = [row[0] for row in res.all()]

        for a in alerts:
            try:
                await validate_alert_against_sdp(a, session)
            except Exception as e:
                print(f"[validator] alert_id={a.id} failed: {e}")
        try:
            await session.commit()
        except Exception as e:
            await session.rollback()
            print(f"[validator] commit failed: {e}")

async def main() -> None:
    await _wait_for_db()
    await _wait_for_schema()
    print(f"[validator] running: interval={INTERVAL_SEC:.1f}s batch={BATCH_LIMIT}")
    while True:
        t0 = datetime.now(timezone.utc)
        try:
            await _tick_once()
        except Exception as e:
            print(f"[validator] tick failed: {e}")
        # keep a steady cadence
        elapsed = (datetime.now(timezone.utc) - t0).total_seconds()
        await asyncio.sleep(max(0.0, INTERVAL_SEC - elapsed))

if __name__ == "__main__":
    asyncio.run(main())
