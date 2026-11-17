"""알림 상태 전이(fire/remind/recover)와 텔레그램 전송."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal

import requests

from .rules import Finding

Key = tuple[str, int]


@dataclass(frozen=True)
class AlertState:
    first_seen: datetime
    last_alerted: datetime


@dataclass
class Message:
    key: Key
    kind: Literal["fire", "remind", "recover"]
    text: str


def plan_alerts(findings: Sequence[Finding], state: Mapping[Key, AlertState], now: datetime,
                reminder: timedelta = timedelta(hours=6)) -> list[Message]:
    """보낼 메시지 목록만 계산한다. 상태는 바꾸지 않는다."""
    msgs: list[Message] = []
    current = {(f.job_name, f.rule): f for f in findings}
    for key, f in current.items():
        st = state.get(key)
        if st is None:
            msgs.append(Message(key, "fire", f"🚨 {f.message}"))
        elif now - st.last_alerted >= reminder:
            msgs.append(Message(key, "remind", f"⏰ (지속 중) {f.message}"))
    for key in state:
        if key not in current:
            msgs.append(Message(key, "recover", f"✅ [{key[0]}] 규칙{key[1]} 복구됨"))
    return msgs


def apply_delivered(state: Mapping[Key, AlertState], delivered: Sequence[Message],
                    now: datetime) -> dict[Key, AlertState]:
    """전송에 성공한 메시지만 상태에 반영한다."""
    new = dict(state)
    for m in delivered:
        if m.kind == "fire":
            new[m.key] = AlertState(now, now)
        elif m.kind == "remind":
            new[m.key] = AlertState(new[m.key].first_seen, now)
        else:
            new.pop(m.key, None)
    return new


def send_telegram(text: str, token: str, chat_id: str) -> None:
    resp = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                         json={"chat_id": chat_id, "text": text}, timeout=15)
    resp.raise_for_status()
