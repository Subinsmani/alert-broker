# src/app/workers/validator_daemon.py
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError, OperationalError

from app.core.db import async_sessionmaker
from app.core.models import Alert
from app.workers.sdp_validator import validate_alert_against_sdp

INTERVAL_SEC = float(os.getenv("VALIDATOR_INTERVAL_SEC", "10"))
BATCH_LIMIT  = int(os.getenv("VALIDATOR_BATCH_LIMIT", "400"))

async def _tick():
    async with async_sessionmaker() as session:
        try:
            # newest first to stabilize dedup behavior
            res = await session.execute(
                select(Alert).order_by(Alert.last_seen.desc()).limit(BATCH_LIMIT)
            )
            alerts = list(res.scalars())

            for a in alerts:
                try:
                    # skip OK if you only want to reconcile active; but we keep OK for close flow
                    await validate_alert_against_sdp(a, session)
                except Exception as e:
                    print(f"[validator] alert_id={a.id} failed: {e}")
                    # rollback the current unit of work and continue
                    try:
                        await session.rollback()
                    except Exception:
                        pass

            # single commit for the batch
            try:
                await session.commit()
            except OperationalError as e:
                # if a deadlock / 1020 pops up here, rollback and continue
                print(f"[validator] commit failed: {e}")
                await session.rollback()

        except SQLAlchemyError as e:
            print(f"[validator] tick failed: {e}")
            try:
                await session.rollback()
            except Exception:
                pass

async def main():
    print(f"[validator] running: interval={INTERVAL_SEC:.1f}s batch={BATCH_LIMIT}")
    while True:
        await _tick()
        await asyncio.sleep(INTERVAL_SEC)

if __name__ == "__main__":
    asyncio.run(main())
