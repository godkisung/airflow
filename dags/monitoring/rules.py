"""파이프라인 헬스 규칙 엔진 — DB/네트워크 없이 동작하는 순수 함수."""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

_FINISHED = ("ok", "failed")

_KV = re.compile(r"(?i)\b(api[_-]?key|crtfc_key|token|secret|password|auth)=[^\s&\"')]+")
_BOT = re.compile(r"bot\d+:[\w-]+")
_QUERY = re.compile(r"\?[^\s\"')>\]]+")


def redact(text: str) -> str:
    """에러 문자열에서 API 키/봇 토큰/쿼리스트링을 지운다 (job_runs.error 에 URL 이 섞여 들어올 수 있다)."""
    text = _KV.sub(lambda m: f"{m.group(1)}=<redacted>", text)
    text = _BOT.sub("bot<redacted>", text)
    return _QUERY.sub("?<redacted>", text)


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
    partial_failure_min_total: int = 5   # 이보다 적은 건수에서는 비율로 규칙4 를 판정하지 않는다


@dataclass(frozen=True)
class Finding:
    job_name: str
    rule: int
    message: str


def _last_error(runs: Sequence[Run]) -> str:
    for r in runs:
        if r.error:
            return redact(r.error)[:200]
    return "-"


def evaluate_job(sla: JobSla, runs: Sequence[Run], now: datetime,
                 watch_since: datetime | None = None) -> list[Finding]:
    """runs 는 최신순. 규칙 1~5 를 판정한다.

    watch_since: 같은 소스에서 가장 오래된 실행 기록 시각(계측 시작 추정). 성공도 실패도 없는 잡
    (기록 없음, 또는 첫 실행이 진행 중)은 이 시각부터 period*stale_factor 가 지나기 전까지
    stale 로 보지 않는다(첫 배포 유예). 실패 기록이 있으면 유예하지 않는다.
    """
    out: list[Finding] = []
    name = sla.name
    last_ok = next((r for r in runs if r.status == "ok"), None)

    # 1. stale
    limit = sla.period * sla.stale_factor
    if last_ok is None:
        if watch_since is not None and not any(r.status == "failed" for r in runs):
            if now - watch_since > limit:
                out.append(Finding(name, 1, f"[{name}] 규칙1 stale: 성공 기록 없음 "
                                            f"(계측 시작 {watch_since.isoformat()} 이후 실행 기록 없음, 기준 {limit})"))
        else:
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
        if total >= sla.partial_failure_min_total and latest.items_failed / total > sla.partial_failure_ratio:
            out.append(Finding(name, 4, f"[{name}] 규칙4 부분 실패: {latest.items_failed}/{total}건 "
                                        f"마지막 에러: {_last_error(finished)}"))

    # 5. 멈춤/크래시 — 최신 실행이 아니어도 오래된 running 이면 잡는다.
    #    단 고아 행이 영원히 재알림하지 않도록 max(period, timeout)*2 를 넘으면 더는 보지 않는다.
    horizon = max(sla.period, sla.timeout) * 2
    for r in runs:
        if r.status == "running" and sla.timeout < now - r.started_at <= horizon:
            out.append(Finding(name, 5, f"[{name}] 규칙5 멈춤: {r.started_at.isoformat()} 시작 후 "
                                        f"{sla.timeout} 초과 running"))
            break
    return out


def evaluate_all(slas: Sequence[JobSla], runs_by_job: Mapping[str, Sequence[Run]],
                 now: datetime) -> list[Finding]:
    findings: list[Finding] = []
    # 소스 전체에 기록이 하나도 없으면 watch_since=None → 모든 잡이 stale → 규칙6 (백엔드 다운/미배포)
    starts = [r.started_at for s in slas for r in runs_by_job.get(s.name, [])]
    watch_since = min(starts) if starts else None
    for sla in slas:
        findings.extend(evaluate_job(sla, runs_by_job.get(sla.name, []), now, watch_since))
    stale = {f.job_name for f in findings if f.rule == 1}
    if len(slas) >= 3 and stale == {s.name for s in slas}:
        rest = [f for f in findings if f.rule != 1]
        rest.append(Finding("*", 6, f"규칙6 호스트/백엔드 다운 의심: 전체 잡 {len(slas)}개가 모두 stale"))
        return rest
    return findings
