from datetime import datetime, timedelta, timezone

import sqlalchemy as sa

from monitoring.alerts import AlertState
from monitoring.readers import (alert_state_table, fetch_runs, job_runs_table, load_alert_state,
                                save_alert_state)

NOW = datetime(2026, 11, 17, 12, 0, tzinfo=timezone.utc)


def make_engine():
    e = sa.create_engine("sqlite://")
    job_runs_table.metadata.create_all(e)
    return e


def add(e, job, minutes_ago, status="ok", ok=1, failed=0, error=None):
    t = NOW - timedelta(minutes=minutes_ago)
    with e.begin() as c:
        c.execute(job_runs_table.insert().values(
            job_name=job, started_at=t, finished_at=None if status == "running" else t,
            status=status, items_ok=ok, items_failed=failed, error=error))


def test_fetch_runs_returns_newest_first_and_limited():
    e = make_engine()
    for m in (30, 10, 20, 40):
        add(e, "a", m)
    out = fetch_runs(e, ["a"], limit_per_job=3)
    assert [r.started_at for r in out["a"]] == [NOW - timedelta(minutes=m) for m in (10, 20, 30)]
    assert all(r.started_at.tzinfo is not None for r in out["a"])


def test_fetch_runs_missing_job_returns_empty_list():
    assert fetch_runs(make_engine(), ["nope"]) == {"nope": []}


def test_alert_state_roundtrip():
    e = sa.create_engine("sqlite://")
    alert_state_table.metadata.create_all(e)
    st = {("a", 1): AlertState(NOW, NOW + timedelta(hours=1))}
    save_alert_state(e, st)
    assert load_alert_state(e) == st
    save_alert_state(e, {})
    assert load_alert_state(e) == {}
