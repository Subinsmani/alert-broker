from __future__ import annotations
import os
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import declarative_base

Base = declarative_base()

def _dsn() -> str:
    host = os.getenv("DB_HOST", "db")
    user = os.getenv("DB_USER", "broker")
    pw   = os.getenv("DB_PASSWORD", "brokerpass")
    name = os.getenv("DB_NAME", "alertbroker")
    # aiomysql driver
    return f"mysql+aiomysql://{user}:{pw}@{host}:3306/{name}"

engine = create_async_engine(
    _dsn(),
    pool_pre_ping=True,
    pool_recycle=1800,
    echo=False,  # set True for SQL debug
)

SessionLocal = async_sessionmaker(bind=engine, expire_on_commit=False, class_=AsyncSession)

async def get_session() -> AsyncSession:
    async with SessionLocal() as session:
        yield session
