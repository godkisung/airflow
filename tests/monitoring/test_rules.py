from datetime import datetime, timedelta, timezone

from monitoring.rules import Finding, JobSla, Run, evaluate_all, evaluate_job

NOW = datetime(2026, 11, 17, 12, 0, tzinfo=timezone.utc)
SLA = JobSla(name="j", period=timedelta(hours=1), timeout=timedelta(minutes=30))


def run(minutes_ago: float, status: str = "ok", ok: int = 1, failed: int = 0,
        error: str | None = None, job: str = "j") -> Run:
    t = NOW - timedelta(minutes=minutes_ago)
    fin = None if status == "running" else t
    return Run(job, t, fin, status, ok, failed, error)


def rules(findings: list[Finding]) -> set[int]:
    return {f.rule for f in findings}


def test_stale_when_last_ok_older_than_period_times_factor():
    assert 1 in rules(evaluate_job(SLA, [run(91)], NOW))
    assert 1 not in rules(evaluate_job(SLA, [run(89)], NOW))


def test_never_ran_is_stale_without_error():
    assert rules(evaluate_job(SLA, [], NOW)) == {1}


def test_two_consecutive_failures_trigger_rule_2():
    runs = [run(5, "failed", 0, 0, "boom"), run(10, "failed", 0, 0, "boom")]
    assert 2 in rules(evaluate_job(SLA, runs, NOW))


def test_single_failure_then_ok_does_not():
    runs = [run(5, "failed", 0, 0, "boom"), run(10, "ok")]
    assert 2 not in rules(evaluate_job(SLA, runs, NOW))


def test_zero_items_three_times_triggers_rule_3():
    runs = [run(5, ok=0), run(10, ok=0), run(15, ok=0)]
    assert 3 in rules(evaluate_job(SLA, runs, NOW))


def test_allow_zero_suppresses_rule_3():
    sla = JobSla(name="j", period=timedelta(hours=1), timeout=timedelta(minutes=30), allow_zero=True)
    runs = [run(5, ok=0), run(10, ok=0), run(15, ok=0)]
    assert 3 not in rules(evaluate_job(sla, runs, NOW))


def test_zero_items_with_failed_status_not_counted_as_rule_3():
    runs = [run(5, ok=0), run(10, "failed", 0, 0, "x"), run(15, ok=0)]
    assert 3 not in rules(evaluate_job(SLA, runs, NOW))


def test_partial_failure_ratio_over_threshold_triggers_rule_4():
    assert 4 in rules(evaluate_job(SLA, [run(5, ok=6, failed=4)], NOW))
    assert 4 not in rules(evaluate_job(SLA, [run(5, ok=8, failed=2)], NOW))


def test_running_over_timeout_triggers_rule_5():
    runs = [run(5, "ok"), run(120, "running")]   # 최신이 ok여도 오래된 running 은 잡힌다
    assert 5 in rules(evaluate_job(SLA, runs, NOW))


def test_running_within_timeout_is_not_a_finding():
    assert 5 not in rules(evaluate_job(SLA, [run(10, "running"), run(20, "ok")], NOW))


def _slas(n):
    return [JobSla(name=f"j{i}", period=timedelta(hours=1), timeout=timedelta(minutes=30)) for i in range(n)]


def test_all_stale_collapses_to_single_rule_6():
    slas = _slas(4)
    out = evaluate_all(slas, {s.name: [] for s in slas}, NOW)
    assert [(f.job_name, f.rule) for f in out] == [("*", 6)]


def test_two_jobs_stale_does_not_collapse():
    slas = _slas(4)
    by = {"j0": [], "j1": [], "j2": [run(5, job="j2"), run(200, job="j2")], "j3": [run(5, job="j3")]}
    out = evaluate_all(slas, by, NOW)
    assert {(f.job_name, f.rule) for f in out} == {("j0", 1), ("j1", 1)}


def test_never_ran_job_is_silent_within_grace_after_source_starts_recording():
    # 실환경 검증(2026-12-04): 첫 배포 직후 한 잡만 돌면, 아직 안 돈 잡이 전부 "성공 기록 없음"으로 알려졌다
    slas = _slas(4)
    by = {"j0": [run(5, job="j0")], "j1": [], "j2": [], "j3": []}
    assert evaluate_all(slas, by, NOW) == []


def test_never_ran_job_is_stale_after_grace():
    slas = _slas(4)
    by = {"j0": [run(5, job="j0"), run(91, job="j0")], "j1": [], "j2": [], "j3": []}
    out = evaluate_all(slas, by, NOW)
    assert {(f.job_name, f.rule) for f in out} == {("j1", 1), ("j2", 1), ("j3", 1)}
    assert all("기록 없음" in f.message for f in out)


def test_grace_uses_each_jobs_own_period():
    weekly = JobSla(name="w", period=timedelta(days=7), timeout=timedelta(hours=1))
    slas = _slas(3) + [weekly]
    by = {s.name: [run(5, job=s.name), run(60 * 24 * 2, job=s.name)] for s in slas[:3]}
    by["w"] = []
    assert evaluate_all(slas, by, NOW) == []   # 2일 경과: 주 1회 잡의 유예(10.5일) 안


def test_first_run_still_running_is_within_grace():
    # 첫 실행이 아직 진행 중(running/skipped)이면 실패 기록이 없으므로 유예한다. 멈춤은 규칙5 가 본다
    slas = _slas(4)
    by = {"j0": [run(5, job="j0")], "j1": [run(2, "running", job="j1")], "j2": [], "j3": []}
    assert evaluate_all(slas, by, NOW) == []


def test_never_ran_job_with_failed_runs_is_still_stale():
    # 기록이 있는데 성공이 없는 것은 유예 대상이 아니다
    slas = _slas(4)
    by = {"j0": [run(5, job="j0")], "j1": [run(3, "failed", 0, 0, "boom", job="j1")], "j2": [], "j3": []}
    out = evaluate_all(slas, by, NOW)
    assert ("j1", 1) in {(f.job_name, f.rule) for f in out}


def test_orphan_running_row_ages_out():
    # 리뷰 #3: 고아 running 행이 영원히 재알림하지 않도록 period*2 를 넘으면 무시한다
    runs = [run(5, "ok"), run(60 * 24 * 10, "running")]
    assert 5 not in rules(evaluate_job(SLA, runs, NOW))


def test_blocked_only_run_does_not_trigger_rule_4():
    # 리뷰 #4: 처리 0건 + 사이트 1곳 실패(총 1건)는 비율 100%여도 규칙4 가 아니다
    assert 4 not in rules(evaluate_job(SLA, [run(5, ok=0, failed=1)], NOW))


def test_secrets_are_redacted_from_alert_text():
    from monitoring.rules import redact
    raw = ("error sending request for url (https://opendart.fss.or.kr/api/x.json?crtfc_key=SECRET123&a=1) "
           "and https://api.telegram.org/bot123456:ABC-def_GH/sendMessage token=XYZ")
    out = redact(raw)
    for secret in ("SECRET123", "123456:ABC-def_GH", "XYZ"):
        assert secret not in out
    f = evaluate_job(SLA, [run(200, "failed", 0, 0, raw), run(300, "failed", 0, 0, raw)], NOW)
    assert all("SECRET123" not in x.message and "ABC-def_GH" not in x.message for x in f)
