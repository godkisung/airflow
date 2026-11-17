from datetime import datetime, timedelta, timezone

import sqlalchemy as sa

from monitoring.check import run_check
from monitoring.readers import alert_state_table, job_runs_table, load_alert_state
from monitoring.rules import JobSla

NOW = datetime(2026, 11, 17, 12, 0, tzinfo=timezone.utc)
SLAS = {"src": [JobSla("a", timedelta(hours=1), timedelta(minutes=30))]}


def engines(with_runs=True):
    src = sa.create_engine("sqlite://")
    if with_runs:
        job_runs_table.metadata.create_all(src)
    alert = sa.create_engine("sqlite://")
    alert_state_table.metadata.create_all(alert)
    return src, alert


def test_stale_job_fires_and_state_recorded():
    src, alert = engines()
    sent = []
    failed = run_check(slas=SLAS, engines={"src": src}, alert_engine=alert, send=sent.append, now=NOW)
    assert failed == [] and len(sent) == 1 and "규칙1" in sent[0]
    assert ("a", 1) in load_alert_state(alert)


def test_unreadable_db_sends_alert_and_reports_failed_source():
    src, alert = engines(with_runs=False)   # job_runs 테이블 없음 → 조회 실패
    sent = []
    failed = run_check(slas=SLAS, engines={"src": src}, alert_engine=alert, send=sent.append, now=NOW)
    assert failed == ["src"]
    assert any("DB를 읽지 못함" in s for s in sent)


def test_telegram_failure_is_not_recorded_and_retried():
    src, alert = engines()
    def boom(text):
        raise RuntimeError("token-in-url")
    run_check(slas=SLAS, engines={"src": src}, alert_engine=alert, send=boom, now=NOW)
    assert load_alert_state(alert) == {}
    sent = []
    run_check(slas=SLAS, engines={"src": src}, alert_engine=alert, send=sent.append, now=NOW)
    assert len(sent) == 1


def test_rule6_collapses_per_source():
    src, alert = engines()
    slas = {"src": [JobSla(f"j{i}", timedelta(hours=1), timedelta(minutes=30)) for i in range(3)]}
    sent = []
    run_check(slas=slas, engines={"src": src}, alert_engine=alert, send=sent.append, now=NOW)
    assert len(sent) == 1 and "규칙6" in sent[0]


def test_unreadable_db_keeps_existing_alert_state_and_sends_no_false_recover():
    from monitoring.alerts import AlertState, Message
    from monitoring.readers import save_alert_state
    src, alert = engines(with_runs=False)
    save_alert_state(alert, {("a", 1): AlertState(NOW, NOW)})
    sent = []
    run_check(slas=SLAS, engines={"src": src}, alert_engine=alert, send=sent.append, now=NOW)
    assert not any("복구" in s for s in sent)
    assert ("a", 1) in load_alert_state(alert)
