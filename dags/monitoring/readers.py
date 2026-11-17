"""job_runs / alert_state 읽기·쓰기 (SQLAlchemy Core)."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone

import sqlalchemy as sa

from .alerts import AlertState, Key
from .rules import Run

_md = sa.MetaData()
job_runs_table = sa.Table(
    "job_runs", _md,
    sa.Column("id", sa.BigInteger().with_variant(sa.Integer, "sqlite"), primary_key=True, autoincrement=True),
    sa.Column("job_name", sa.Text, nullable=False),
    sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
    sa.Column("finished_at", sa.DateTime(timezone=True)),
    sa.Column("status", sa.Text, nullable=False),
    sa.Column("items_ok", sa.Integer, nullable=False, server_default="0"),
    sa.Column("items_failed", sa.Integer, nullable=False, server_default="0"),
    sa.Column("error", sa.Text),
)
_md2 = sa.MetaData()
alert_state_table = sa.Table(
    "alert_state", _md2,
    sa.Column("job_name", sa.Text, primary_key=True),
    sa.Column("rule", sa.Integer, primary_key=True),
    sa.Column("first_seen", sa.DateTime(timezone=True), nullable=False),
    sa.Column("last_alerted", sa.DateTime(timezone=True), nullable=False),
)
# 테스트에서 job_runs_table.metadata.create_all / alert_state_table.metadata.create_all 사용


def _utc(dt: datetime | None) -> datetime | None:
    if dt is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def fetch_runs(engine: sa.Engine, job_names: Sequence[str], limit_per_job: int = 20) -> dict[str, list[Run]]:
    t = job_runs_table
    out: dict[str, list[Run]] = {}
    with engine.connect() as conn:
        for name in job_names:
            rows = conn.execute(
                sa.select(t).where(t.c.job_name == name).order_by(t.c.started_at.desc()).limit(limit_per_job)
            ).all()
            out[name] = [Run(r.job_name, _utc(r.started_at), _utc(r.finished_at), r.status,
                             r.items_ok, r.items_failed, r.error) for r in rows]
    return out


def load_alert_state(engine: sa.Engine) -> dict[Key, AlertState]:
    with engine.connect() as conn:
        rows = conn.execute(sa.select(alert_state_table)).all()
    return {(r.job_name, r.rule): AlertState(_utc(r.first_seen), _utc(r.last_alerted)) for r in rows}


def save_alert_state(engine: sa.Engine, state: Mapping[Key, AlertState]) -> None:
    with engine.begin() as conn:
        conn.execute(alert_state_table.delete())
        if state:
            conn.execute(alert_state_table.insert(), [
                {"job_name": k[0], "rule": k[1], "first_seen": v.first_seen, "last_alerted": v.last_alerted}
                for k, v in state.items()])
