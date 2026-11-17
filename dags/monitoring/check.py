"""DAG 태스크의 본체. DB 엔진과 전송 함수를 주입받아 테스트할 수 있다."""
from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime

import sqlalchemy as sa

from .alerts import apply_delivered, plan_alerts
from .readers import fetch_runs, load_alert_state, save_alert_state
from .rules import Finding, JobSla, evaluate_all

log = logging.getLogger(__name__)
MONITOR_RULE = 7   # 모니터 자체 장애(소스 DB 읽기 실패). 규칙 1~6 과 별개.


def run_check(*, slas: Mapping[str, Sequence[JobSla]], engines: Mapping[str, sa.Engine],
              alert_engine: sa.Engine, send: Callable[[str], None], now: datetime) -> list[str]:
    """판정 → 알림 전송 → 상태 저장. 소스 DB 를 읽지 못한 소스 이름 목록을 돌려준다."""
    findings: list[Finding] = []
    failed_sources: list[str] = []
    for source, source_slas in slas.items():
        try:
            runs = fetch_runs(engines[source], [s.name for s in source_slas])
        except Exception as e:   # 메시지에 접속 문자열이 섞일 수 있어 타입만 남긴다
            log.error("cannot read job_runs from %s: %s", source, type(e).__name__)
            failed_sources.append(source)
            findings.append(Finding(f"monitor:{source}", MONITOR_RULE,
                                    f"[monitor] {source} DB를 읽지 못함 ({type(e).__name__})"))
            continue
        for f in evaluate_all(source_slas, runs, now):
            name = f"*:{source}" if f.job_name == "*" else f.job_name
            findings.append(Finding(name, f.rule, f.message))

    # 읽지 못한 소스의 기존 알림 상태는 건드리지 않는다 (가짜 "복구" 메시지/상태 삭제 방지)
    full_state = load_alert_state(alert_engine)
    blind = {s_ for s_ in failed_sources}
    def _blind(key) -> bool:
        return any(key[0] in {x.name for x in slas[src]} or key[0] == f"*:{src}" for src in blind)
    held = {k: v for k, v in full_state.items() if _blind(k)}
    state = {k: v for k, v in full_state.items() if k not in held}
    delivered = []
    for msg in plan_alerts(findings, state, now):
        try:
            send(msg.text)
            delivered.append(msg)
        except Exception as e:   # 전송 실패는 기록하지 않아 다음 실행에서 재시도한다
            log.error("alert send failed (%s): %s", msg.key, type(e).__name__)
    save_alert_state(alert_engine, {**apply_delivered(state, delivered, now), **held})
    return failed_sources
