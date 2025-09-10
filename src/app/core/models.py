# src/app/core/models.py
from __future__ import annotations
from datetime import datetime
from sqlalchemy import (
    Integer, String, Boolean, DateTime, SmallInteger, Text,
    ForeignKey, UniqueConstraint, Index, BigInteger
)
from sqlalchemy.orm import Mapped, mapped_column, relationship
from .db import Base


class Site(Base):
    __tablename__ = "sites"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(32), unique=True, index=True)      # e.g., DWK/GER/CHA
    url: Mapped[str | None] = mapped_column(String(255), nullable=True)         # optional Checkmk URL
    type: Mapped[str] = mapped_column(String(16), default="RAW")                # RAW/CEE
    livestatus_host: Mapped[str | None] = mapped_column(String(128))
    livestatus_port: Mapped[int | None] = mapped_column(Integer)

    alerts: Mapped[list["Alert"]] = relationship(back_populates="site", cascade="all,delete-orphan")


class Alert(Base):
    """
    Canonical current state for a host/service.
    One row per dedup_key (site:host:service)
    """
    __tablename__ = "alerts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    site_id: Mapped[int] = mapped_column(ForeignKey("sites.id", ondelete="CASCADE"), index=True)

    host_name: Mapped[str] = mapped_column(String(128), index=True)
    service_desc: Mapped[str | None] = mapped_column(String(256), nullable=True)   # null for host-level
    dedup_key: Mapped[str] = mapped_column(String(512), unique=True, index=True)   # site:host:service or site:host:_HOST_

    checkmk_state: Mapped[int] = mapped_column(SmallInteger, index=True)  # 0 OK, 1 WARN, 2 CRIT, 3 UNKNOWN
    plugin_output: Mapped[str | None] = mapped_column(Text, nullable=True)

    is_acknowledged: Mapped[bool] = mapped_column(Boolean, default=False)
    in_downtime:   Mapped[bool] = mapped_column(Boolean, default=False)

    first_seen: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    last_seen:  Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    last_state_change: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

    occurrence_count: Mapped[int] = mapped_column(Integer, default=1)

    # legacy/back-compat; may mirror latest Incident.sdp_request_id
    ticket_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)

    site: Mapped["Site"] = relationship(back_populates="alerts")
    incidents: Mapped[list["Incident"]] = relationship(back_populates="alert", cascade="all,delete-orphan")

    __table_args__ = (
        UniqueConstraint("dedup_key", name="uq_alerts_dedup_key"),
    )


class Incident(Base):
    __tablename__ = "incidents"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    alert_id: Mapped[int] = mapped_column(ForeignKey("alerts.id", ondelete="CASCADE"), index=True)

    # SDP / external mapping
    sdp_request_id: Mapped[str | None] = mapped_column(String(64), index=True)  # numeric string from SDP
    ticket_id:      Mapped[str | None] = mapped_column(String(64), index=True)  # human ticket key if any

    # Status & metadata (IDs are SDP ids as strings)
    status_id:    Mapped[str | None] = mapped_column(String(16), index=True)
    status_name:  Mapped[str | None] = mapped_column(String(64))
    impact_id:    Mapped[str | None] = mapped_column(String(16))
    urgency_id:   Mapped[str | None] = mapped_column(String(16))
    priority_id:  Mapped[str | None] = mapped_column(String(16))
    technician_id:Mapped[str | None] = mapped_column(String(16))  # keep as text; you said “technician should be blank”
    site_id:      Mapped[int | None] = mapped_column(Integer)
    mode_id:      Mapped[str | None] = mapped_column(String(16))

    # Broker keys
    dedup_key: Mapped[str | None] = mapped_column(String(512), index=True)

    # Timestamps
    opened_at:  Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    closed_at:  Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    # Readable status field (Open/Assigned/OnHold/Resolved/Closed)
    status: Mapped[str] = mapped_column(String(32), default="Open")

    alert: Mapped["Alert"] = relationship(back_populates="incidents")

class Rule(Base):
    __tablename__ = "rules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(128))
    pattern: Mapped[str] = mapped_column(String(512))          # host/service regex
    priority_warn: Mapped[str] = mapped_column(String(8), default="P3")
    priority_crit: Mapped[str] = mapped_column(String(8), default="P2")
    queue: Mapped[str | None] = mapped_column(String(64), nullable=True)
    auto_assign_to: Mapped[str | None] = mapped_column(String(64), nullable=True)
    auto_close_on_recovery: Mapped[bool] = mapped_column(Boolean, default=True)
    reopen_on_regression: Mapped[bool] = mapped_column(Boolean, default=True)


class AlertHistory(Base):
    __tablename__ = "alerts_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    # identity at the time of the event
    site_id: Mapped[int] = mapped_column(ForeignKey("sites.id", ondelete="CASCADE"), index=True)
    site: Mapped["Site"] = relationship()  # lightweight link; no backref to avoid huge joins

    host_name: Mapped[str] = mapped_column(String(128), index=True)
    service_desc: Mapped[str | None] = mapped_column(String(256), nullable=True)
    dedup_key: Mapped[str] = mapped_column(String(512), index=True)

    state: Mapped[int] = mapped_column(SmallInteger, index=True)  # 0..3
    plugin_output: Mapped[str | None] = mapped_column(Text, nullable=True)
    ack: Mapped[bool] = mapped_column(Boolean, default=False)
    downtime: Mapped[bool] = mapped_column(Boolean, default=False)

    event_type: Mapped[str] = mapped_column(String(16), index=True)  # RAISED | STATE_CHANGE | RECOVERED
    event_time: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, index=True)

    ticket_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
