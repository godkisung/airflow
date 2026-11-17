from datetime import datetime, timedelta, timezone

import pytest
import requests

from monitoring import alerts
from monitoring.alerts import AlertState, apply_delivered, plan_alerts, send_telegram
from monitoring.rules import Finding

NOW = datetime(2026, 11, 17, 12, 0, tzinfo=timezone.utc)
F = Finding("job", 1, "[job] 규칙1 stale")
KEY = ("job", 1)


def test_new_finding_fires_once():
    msgs = plan_alerts([F], {}, NOW)
    assert [(m.kind, m.key) for m in msgs] == [("fire", KEY)]


def test_persisting_finding_within_6h_is_silent():
    st = {KEY: AlertState(NOW - timedelta(hours=2), NOW - timedelta(hours=2))}
    assert plan_alerts([F], st, NOW) == []


def test_persisting_finding_after_6h_reminds():
    st = {KEY: AlertState(NOW - timedelta(hours=7), NOW - timedelta(hours=6, minutes=1))}
    assert [m.kind for m in plan_alerts([F], st, NOW)] == ["remind"]


def test_resolved_finding_recovers():
    st = {KEY: AlertState(NOW - timedelta(hours=1), NOW - timedelta(hours=1))}
    msgs = plan_alerts([], st, NOW)
    assert [(m.kind, m.key) for m in msgs] == [("recover", KEY)]


def test_undelivered_fire_is_not_recorded():
    msgs = plan_alerts([F], {}, NOW)
    assert apply_delivered({}, [], NOW) == {}
    assert [m.kind for m in plan_alerts([F], apply_delivered({}, [], NOW), NOW)] == ["fire"]
    assert apply_delivered({}, msgs, NOW)[KEY].last_alerted == NOW


def test_delivered_recover_removes_state():
    st = {KEY: AlertState(NOW, NOW)}
    msgs = plan_alerts([], st, NOW)
    assert apply_delivered(st, msgs, NOW) == {}


def test_send_telegram_raises_on_http_error(monkeypatch):
    class Resp:
        def raise_for_status(self):
            raise requests.HTTPError("500")
    monkeypatch.setattr(alerts.requests, "post", lambda *a, **k: Resp())
    with pytest.raises(requests.HTTPError):
        send_telegram("hi", "tok", "1")
