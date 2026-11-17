"""파이프라인 헬스 규칙 엔진 — DB/네트워크 없이 동작하는 순수 함수."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

_FINISHED = ("ok", "failed")


@dataclass(frozen=True)
class Run:
    job_name: str
    started_at: datetime
    finished_at: datetime | None
    status: str
    items_ok: int
    items_failed: int
    error: str | None


@dataclass(frozen=True)
class JobSla:
    name: str
    period: timedelta
    timeout: timedelta
    stale_factor: float = 1.5
    allow_zero: bool = False
    partial_failure_ratio: float = 0.3
    max_consecutive_failures: int = 2
    max_zero_runs: int = 3


@dataclass(frozen=True)
class Finding:
    job_name: str
    rule: int
    message: str


def _last_error(runs: Sequence[Run]) -> str:
    for r in runs:
        if r.error:
            return r.error[:200]
    return "-"


def evaluate_job(sla: JobSla, runs: Sequence[Run], now: datetime) -> list[Finding]:
    """runs 는 최신순. 규칙 1~5 를 판정한다."""
    out: list[Finding] = []
    name = sla.name
    last_ok = next((r for r in runs if r.status == "ok"), None)

    # 1. stale
    limit = sla.period * sla.stale_factor
    if last_ok is None:
        out.append(Finding(name, 1, f"[{name}] 규칙1 stale: 성공 기록 없음"))
    else:
        ref = last_ok.finished_at or last_ok.started_at
        if now - ref > limit:
            out.append(Finding(name, 1, f"[{name}] 규칙1 stale: 마지막 성공 {ref.isoformat()} "
                                        f"(기준 {limit}) 마지막 에러: {_last_error(runs)}"))

    finished = [r for r in runs if r.status in _FINISHED]

    # 2. 연속 실패
    n = sla.max_consecutive_failures
    if len(finished) >= n and all(r.status == "failed" for r in finished[:n]):
        out.append(Finding(name, 2, f"[{name}] 규칙2 연속 {n}회 실패: {_last_error(finished)}"))

    # 3. 조용한 공백
    z = sla.max_zero_runs
    if not sla.allow_zero and len(finished) >= z and all(
            r.status == "ok" and r.items_ok == 0 for r in finished[:z]):
        out.append(Finding(name, 3, f"[{name}] 규칙3 조용한 공백: 연속 {z}회 처리 0건"))

    # 4. 부분 실패
    if finished:
        latest = finished[0]
        total = latest.items_ok + latest.items_failed
        if total > 0 and latest.items_failed / total > sla.partial_failure_ratio:
            out.append(Finding(name, 4, f"[{name}] 규칙4 부분 실패: {latest.items_failed}/{total}건 "
                                        f"마지막 에러: {_last_error(finished)}"))

    # 5. 멈춤/크래시 — 최신 실행이 아니어도 오래된 running 이면 잡는다
    for r in runs:
        if r.status == "running" and now - r.started_at > sla.timeout:
            out.append(Finding(name, 5, f"[{name}] 규칙5 멈춤: {r.started_at.isoformat()} 시작 후 "
                                        f"{sla.timeout} 초과 running"))
            break
    return out


def evaluate_all(slas: Sequence[JobSla], runs_by_job: Mapping[str, Sequence[Run]],
                 now: datetime) -> list[Finding]:
    findings: list[Finding] = []
    for sla in slas:
        findings.extend(evaluate_job(sla, runs_by_job.get(sla.name, []), now))
    stale = {f.job_name for f in findings if f.rule == 1}
    if len(slas) >= 3 and stale == {s.name for s in slas}:
        rest = [f for f in findings if f.rule != 1]
        rest.append(Finding("*", 6, f"규칙6 호스트/백엔드 다운 의심: 전체 잡 {len(slas)}개가 모두 stale"))
        return rest
    return findings
