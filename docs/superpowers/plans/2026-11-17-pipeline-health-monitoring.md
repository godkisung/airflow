# 파이프라인 끊김 감지 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** ks-sheet와 job-matcher가 `job_runs`에 실행 기록을 남기고, Airflow DAG `pipeline_health`가 15분마다 SLA 규칙 6개로 이상을 판정해 텔레그램으로 알린다.

**Architecture:** 판정 로직(`rules.py`, `alerts.py`)은 DB/네트워크와 분리된 순수 함수로 만들어 단위 테스트한다. DAG는 두 DB에서 `job_runs`를 읽어 순수 함수에 넘기고 결과를 텔레그램으로 보낸다. 두 앱은 각자 DB에 `airflow/schemas/job_runs.sql`을 따르는 테이블을 만들고 실행을 기록한다.

**Tech Stack:** Airflow 3.1.1(`airflow.sdk`), Python ≥3.11, SQLAlchemy, PyYAML, pytest / Rust(tokio_cron_scheduler 0.10, sqlx 0.8) / Python(psycopg, pytest)

**Spec:** `airflow/docs/superpowers/specs/2026-11-17-pipeline-health-monitoring-design.md`

## Global Constraints

- 스키마 원본은 `airflow/schemas/job_runs.sql`. 컬럼: `id, job_name, started_at, finished_at, status(running|ok|failed|skipped), items_ok, items_failed, error`
- 기존 스케줄러(Tokio cron, 시스템 cron)는 대체하지 않는다. 잡 본문 로직은 바꾸지 않는다.
- 규칙 기본값: stale = period×1.5 / 연속 실패 2회 / 조용한 공백 연속 3회 / 부분 실패 비율 > 30% / 멈춤 = running이 timeout 초과
- 알림: 정상→이상 1회, 지속 시 6시간마다 재알림, 복구 시 복구 메시지
- DAG 위치 `airflow/dags/monitoring/pipeline_health.py`, 주기 15분, `catchup=False`
- 비목표: 데이터 내용 품질 검증, Grafana, Kafka 연동, 잡 실행의 Airflow 이관
- 모든 시각은 UTC `timestamptz`로 비교한다.
- git 저장소가 다른 세 곳이다. 각 Task의 commit은 해당 폴더의 저장소에서 한다.

## Review Focus

1. 주말/휴장일에 시장 잡이 `items_ok=0`으로 정상 종료 → 규칙 3이 오탐하지 않아야 한다 (`allow_zero`). → Task 2
2. 프로세스가 도중에 죽어 `running` 행이 남음 → 이후 새 실행이 성공해도 그 오래된 `running`은 규칙 5로 잡혀야 한다. → Task 2
3. `job_runs` 행이 한 번도 없는 잡(신규/미실행)은 예외 없이 stale로 취급한다. → Task 2
4. Airflow가 DB에 접속하지 못하면 조용히 성공하지 말고 "모니터가 DB를 못 읽음" 알림을 보내고 태스크는 실패한다. → Task 5
5. 텔레그램 전송이 실패하면 그 알림은 "보냈음"으로 기록하지 않아 다음 실행에서 재시도한다. → Task 3
6. `job_runs` 기록(INSERT/UPDATE) 자체가 실패해도 본 잡은 영향받지 않는다 (로그만 남김). → Task 6, 7

---

### Task 1: 공통 스키마 원본과 pytest 환경

**Files:**
- Create: `airflow/schemas/job_runs.sql`, `airflow/schemas/alert_state.sql`
- Create: `airflow/dags/monitoring/__init__.py`, `airflow/tests/monitoring/__init__.py`
- Modify: `airflow/pyproject.toml` (의존성 `pyyaml`, `requests`, dev `pytest`; `[tool.pytest.ini_options] pythonpath = ["dags"]`)

**Interfaces:**
- Produces: 테이블 `job_runs(id BIGSERIAL PK, job_name TEXT NOT NULL, started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ NULL, status TEXT NOT NULL CHECK (status IN ('running','ok','failed','skipped')), items_ok INT NOT NULL DEFAULT 0, items_failed INT NOT NULL DEFAULT 0, error TEXT NULL)` + 인덱스 `(job_name, started_at DESC)`. `alert_state(job_name TEXT, rule INT, first_seen TIMESTAMPTZ, last_alerted TIMESTAMPTZ, PRIMARY KEY(job_name, rule))`. 두 SQL 모두 `CREATE ... IF NOT EXISTS`.

- [ ] **Step 1:** 위 두 SQL 파일과 빈 `__init__.py`, pyproject 변경을 만든다.
- [ ] **Step 2:** Run: `cd airflow && uv sync && uv run pytest tests/monitoring -v` — Expected: `no tests ran` (에러 없이 종료)
- [ ] **Step 3:** Commit (airflow 저장소): `git add schemas dags/monitoring tests pyproject.toml uv.lock && git commit -m "feat: job_runs/alert_state 스키마와 pytest 환경"`

### Task 2: 규칙 엔진 `rules.py` (순수 함수)

**Files:**
- Create: `airflow/dags/monitoring/rules.py`
- Test: `airflow/tests/monitoring/test_rules.py`

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True) Run(job_name: str, started_at: datetime, finished_at: datetime | None, status: str, items_ok: int, items_failed: int, error: str | None)`
  - `@dataclass(frozen=True) JobSla(name: str, period: timedelta, timeout: timedelta, stale_factor: float = 1.5, allow_zero: bool = False, partial_failure_ratio: float = 0.3, max_consecutive_failures: int = 2, max_zero_runs: int = 3)`
  - `@dataclass(frozen=True) Finding(job_name: str, rule: int, message: str)`
  - `evaluate_job(sla: JobSla, runs: Sequence[Run], now: datetime) -> list[Finding]` — `runs`는 최신순. 규칙 1~5.
  - `evaluate_all(slas: Sequence[JobSla], runs_by_job: Mapping[str, Sequence[Run]], now: datetime) -> list[Finding]` — 규칙 6 적용: 잡이 3개 이상이고 **전부** 규칙 1이면 규칙 1 결과를 `Finding("*", 6, ...)` 하나로 대체.

- [ ] **Step 1: 실패하는 테스트 작성** — 테스트 이름과 단언:
  - `test_stale_when_last_ok_older_than_period_times_factor`: period 1h, 마지막 ok 91분 전 → 규칙 1 포함 / 89분 전 → 없음
  - `test_never_ran_is_stale_without_error`: `runs=[]` → 규칙 1 하나, 예외 없음
  - `test_two_consecutive_failures_trigger_rule_2` / `test_single_failure_then_ok_does_not`
  - `test_zero_items_three_times_triggers_rule_3` / `test_allow_zero_suppresses_rule_3` / `test_zero_items_with_failed_status_not_counted_as_rule_3`
  - `test_partial_failure_ratio_over_threshold_triggers_rule_4` (ok 6, failed 4 → 40% 발동 / ok 8, failed 2 → 20% 없음, 최신 실행 기준)
  - `test_running_over_timeout_triggers_rule_5` — 최신이 ok여도 더 오래된 `running`이 timeout을 넘었으면 발동 (Review Focus 2)
  - `test_running_within_timeout_is_not_a_finding`
  - `test_all_stale_collapses_to_single_rule_6` / `test_two_jobs_stale_does_not_collapse` (잡 4개 중 2개 stale이면 개별 유지)
- [ ] **Step 2:** Run: `uv run pytest tests/monitoring/test_rules.py -v` — Expected: FAIL (ImportError)
- [ ] **Step 3:** `rules.py` 구현. `finished_at`이 없는 `running` 외 행은 `started_at`을 기준 시각으로 쓴다. 메시지에는 규칙 번호, 마지막 성공 시각, 마지막 `error`를 포함한다.
- [ ] **Step 4:** Run: `uv run pytest tests/monitoring/test_rules.py -v` — Expected: 전부 PASS
- [ ] **Step 5:** Commit

### Task 3: 알림 상태 전이와 텔레그램 전송

**Files:**
- Create: `airflow/dags/monitoring/alerts.py`
- Test: `airflow/tests/monitoring/test_alerts.py`

**Interfaces:**
- Consumes: `Finding` (Task 2)
- Produces:
  - `@dataclass(frozen=True) AlertState(first_seen: datetime, last_alerted: datetime)`; 키는 `(job_name, rule)`
  - `@dataclass Message(key: tuple[str, int], kind: Literal["fire","remind","recover"], text: str)`
  - `plan_alerts(findings: Sequence[Finding], state: Mapping[tuple[str,int], AlertState], now: datetime, reminder: timedelta = timedelta(hours=6)) -> list[Message]` — 상태 변경은 하지 않는다.
  - `apply_delivered(state: Mapping[...], delivered: Sequence[Message], now: datetime) -> dict[tuple[str,int], AlertState]` — 전송 **성공한** 메시지만 반영: fire→새 상태, remind→`last_alerted` 갱신, recover→삭제.
  - `send_telegram(text: str, token: str, chat_id: str) -> None` — 실패 시 예외를 그대로 올린다.

- [ ] **Step 1: 실패하는 테스트 작성:**
  - `test_new_finding_fires_once`: 상태 없음 + finding → `kind=="fire"` 1개
  - `test_persisting_finding_within_6h_is_silent` / `test_persisting_finding_after_6h_reminds`
  - `test_resolved_finding_recovers`: 상태 있음 + finding 없음 → `kind=="recover"`
  - `test_undelivered_fire_is_not_recorded` (Review Focus 5): `apply_delivered(state, [], now)`는 상태 불변 → 다음 `plan_alerts`가 다시 fire
  - `test_send_telegram_raises_on_http_error` (`requests.post`를 monkeypatch해 500 응답)
- [ ] **Step 2:** Run: `uv run pytest tests/monitoring/test_alerts.py -v` — Expected: FAIL
- [ ] **Step 3:** 구현. `send_telegram`은 `https://api.telegram.org/bot{token}/sendMessage`에 POST, `raise_for_status()`. URL/토큰은 로그에 남기지 않는다.
- [ ] **Step 4:** Run: 위와 동일 — Expected: PASS
- [ ] **Step 5:** Commit

### Task 4: SLA 설정 로더와 잡 목록

**Files:**
- Create: `airflow/config/pipeline_sla.yaml`, `airflow/dags/monitoring/sla.py`
- Test: `airflow/tests/monitoring/test_sla.py`

**Interfaces:**
- Consumes: `JobSla` (Task 2)
- Produces: `load_sla(path: str | Path) -> dict[str, list[JobSla]]` — 키는 소스 이름 `"ks_sheet"`, `"job_matcher"`. YAML의 `period`/`timeout`은 `"30m"`, `"2h"`, `"1d"`, `"7d"` 형식 문자열.

YAML 내용 (잡 이름은 Task 7의 `run_tracked` 첫 인자와 정확히 같아야 한다):

| 소스 | job_name | period | timeout | allow_zero |
|---|---|---|---|---|
| ks_sheet | rag_ingestion | 30m | 20m | true |
| ks_sheet | news_crawl, telegram_pdf_crawl | 2h | 1h | true |
| ks_sheet | kiwoom_sync, dart_financials, macro_fetch, technical_indicators, market_activity, risk_metrics | 1d | 1h | true (주말/휴장 오탐 방지) |
| ks_sheet | research_crawl, dart_disclosures, layer1_summary, layer2_report, telegram_digest, rag_cleanup | 1d | 1h | true |
| ks_sheet | dart_corp_code, sector_refresh, watch_tickers_refresh, etf_analysis | 7d | 1h | true |
| job_matcher | jobmatcher | 12h | 1h | false |

- [ ] **Step 1: 실패하는 테스트:** `test_load_sla_parses_durations` (`"30m"`→`timedelta(minutes=30)`, `"7d"`→7일), `test_all_ks_sheet_jobs_present` (위 표의 ks_sheet 잡 19개가 전부 있음), `test_invalid_duration_raises_value_error`
- [ ] **Step 2:** Run: `uv run pytest tests/monitoring/test_sla.py -v` — Expected: FAIL
- [ ] **Step 3:** `sla.py`와 YAML 구현.
- [ ] **Step 4:** Run: 위와 동일 — Expected: PASS
- [ ] **Step 5:** Commit

### Task 5: DB 리더와 DAG `pipeline_health`

**Files:**
- Create: `airflow/dags/monitoring/readers.py`, `airflow/dags/monitoring/pipeline_health.py`
- Test: `airflow/tests/monitoring/test_readers.py`, `airflow/tests/monitoring/test_dag_import.py`
- Modify: `airflow/.env` 예시 키 `KS_DB_URL`, `JM_DB_URL`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `ALERT_DB_URL`

**Interfaces:**
- Consumes: `Run`, `evaluate_all` (Task 2), `plan_alerts`, `apply_delivered`, `send_telegram` (Task 3), `load_sla` (Task 4)
- Produces:
  - `fetch_runs(engine: sqlalchemy.Engine, job_names: Sequence[str], limit_per_job: int = 20) -> dict[str, list[Run]]` (최신순)
  - `load_alert_state(engine) -> dict[tuple[str,int], AlertState]`, `save_alert_state(engine, state) -> None`
  - DAG id `pipeline_health`, 스케줄 `"*/15 * * * *"`, `catchup=False`. 태스크 하나(`check_pipelines`)가 두 소스를 읽고 → `evaluate_all` → `plan_alerts` → 전송 → `apply_delivered` → 저장.
  - 소스 DB 접속 실패 시: `Finding("monitor", 7, ...)`에 해당하는 알림("모니터가 <소스> DB를 읽지 못함")을 전송을 시도한 뒤 태스크를 실패시킨다.

- [ ] **Step 1: 실패하는 테스트:** `test_fetch_runs_returns_newest_first_and_limited` (sqlite 인메모리에 `job_runs`를 만들어 삽입), `test_fetch_runs_missing_job_returns_empty_list`, `test_dag_imports_without_errors` (`DagBag(dag_folder="dags", include_examples=False)`에 `pipeline_health`가 있고 import 오류 없음)
- [ ] **Step 2:** Run: `uv run pytest tests/monitoring/test_readers.py tests/monitoring/test_dag_import.py -v` — Expected: FAIL
- [ ] **Step 3:** 구현. 테스트용 sqlite에서도 되도록 `fetch_runs`는 SQLAlchemy Core `text()` 쿼리를 쓴다. DB 접속 실패 분기는 `check_pipelines` 안에서 try/except로 처리한다.
- [ ] **Step 4:** Run: 위와 동일 — Expected: PASS
- [ ] **Step 5:** Commit

### Task 6: job-matcher 계측

**Files:**
- Modify: `job-matcher/src/jobmatcher/store.py` (SCHEMA_SQL에 `job_runs` 추가, `start_job_run`/`finish_job_run` 추가), `job-matcher/src/jobmatcher/pipeline.py` (`run_once` 감싸기), `job-matcher/tests/conftest.py` (DROP 목록에 `job_runs` 추가)
- Test: `job-matcher/tests/test_job_runs.py` (`TEST_DATABASE_URL` 필요, 없으면 skip — 기존 `conn` fixture 사용)

**Interfaces:**
- Produces:
  - `store.start_job_run(conn, job_name: str) -> int | None` — `running` 행 INSERT 후 id 반환. 실패하면 로그만 남기고 `None` (Review Focus 6)
  - `store.finish_job_run(conn, run_id: int | None, status: str, items_ok: int, items_failed: int, error: str | None = None) -> None` — `run_id`가 `None`이면 아무것도 안 한다.
  - `run_once`: 락 획득 실패(`locked`)면 `status="skipped"`로 한 행을 남기고 반환. 정상 종료는 `status="ok"`, `items_ok = new + evaluated`, `items_failed = llm_failed + (site_status가 "error"/"blocked"인 사이트 수)`. 예외가 나면 `failed` + `error=f"{type(e).__name__}: {e}"`로 기록한 뒤 **예외를 다시 올린다**. `job_name="jobmatcher"`.
  - 스키마는 `airflow/schemas/job_runs.sql`과 동일해야 한다 (`BIGSERIAL`, CHECK 제약 포함).

- [ ] **Step 1: 실패하는 테스트:** `test_run_once_records_ok_row` (가짜 어댑터/LLM/notifier로 `run_once` → `status=='ok'`, `finished_at IS NOT NULL`), `test_locked_run_records_skipped` (락을 선점한 뒤 호출), `test_exception_records_failed_and_reraises`, `test_job_run_insert_failure_does_not_break_run` (존재하지 않는 테이블 상황을 흉내내 `start_job_run`이 `None`을 반환하고 `run_once`는 정상 `RunSummary` 반환), `test_blocked_site_counts_as_failed_item`
- [ ] **Step 2:** Run: `cd job-matcher && TEST_DATABASE_URL=<테스트 DB> uv run pytest tests/test_job_runs.py -v` — Expected: FAIL
- [ ] **Step 3:** 구현. 기존 `tests/test_pipeline.py`의 가짜 어댑터/LLM 패턴을 재사용한다. 기존 `runs` 테이블과 `record_run`은 건드리지 않는다.
- [ ] **Step 4:** Run: `TEST_DATABASE_URL=... uv run pytest tests -q` — Expected: 기존 테스트 포함 전부 PASS
- [ ] **Step 5:** Commit (job-matcher 저장소)

### Task 7: ks-sheet 계측 (`run_tracked`)

**Files:**
- Create: `ks-sheet/backend/migrations/00024_job_runs.sql` (스키마 원본과 동일), `ks-sheet/backend/src/services/job_runs.rs`
- Modify: `ks-sheet/backend/src/services/mod.rs` (`pub mod job_runs;`), `ks-sheet/backend/src/services/scheduler.rs`
- Test: `ks-sheet/backend/src/services/job_runs.rs` 내 `#[sqlx::test]` 모듈 (`DATABASE_URL` 필요)

**Interfaces:**
- Produces:
  - `pub struct Stats { pub ok: i32, pub failed: i32 }` (`Default` 구현)
  - `pub async fn run_tracked<F, Fut>(db: &PgPool, job: &str, f: F) where F: FnOnce() -> Fut, Fut: Future<Output = anyhow::Result<Stats>>` — 시작 시 `running` INSERT, 종료 시 UPDATE(`ok`/`failed`, `items_ok`, `items_failed`, `error`, `finished_at`). INSERT/UPDATE가 실패하면 `tracing::warn!`만 하고 `f`는 그대로 실행/완료한다. 반환값 없음.
  - 잡 이름은 Task 4의 표와 정확히 일치: `rag_ingestion, kiwoom_sync, dart_financials, macro_fetch, technical_indicators, market_activity, research_crawl, risk_metrics, dart_corp_code, sector_refresh, watch_tickers_refresh, dart_disclosures, layer1_summary, layer2_report, telegram_digest, rag_cleanup, news_crawl, etf_analysis, telegram_pdf_crawl`

- [ ] **Step 1: 실패하는 테스트 (`#[sqlx::test]`):** `records_ok_with_counts` (`Ok(Stats{ok:3,failed:1})` → status `ok`, items 3/1, `finished_at` not null), `records_failed_with_error_message` (`Err(anyhow!("boom"))` → status `failed`, error `"boom"`), `tracking_failure_does_not_prevent_job_from_running` (`job_runs` 테이블을 DROP한 뒤 호출해도 `f`가 실행되었음을 확인하는 플래그)
- [ ] **Step 2:** Run: `cd ks-sheet/backend && DATABASE_URL=<테스트 DB> cargo test job_runs` — Expected: FAIL (컴파일 에러)
- [ ] **Step 3:** `job_runs.rs`와 마이그레이션 구현.
- [ ] **Step 4:** Run: 위와 동일 — Expected: PASS
- [ ] **Step 5:** `scheduler.rs`의 잡 19개를 `run_tracked`로 감싼다. 기존 `match`의 `Ok/Err` 로그는 유지하고 `Result<Stats>`를 반환하도록 최소 변경한다. 종목별 루프 잡(`dart_financials`, `technical_indicators`, `market_activity`)은 종목 성공/실패를 `Stats`에 센다. 나머지는 성공 시 `Stats{ok:1, failed:0}`(건수를 알 수 있으면 그 값). 3개 잡씩 묶어 컴파일 확인 후 진행한다.
- [ ] **Step 6:** Run: `cargo build && cargo test` — Expected: 빌드 성공, 기존 테스트 PASS
- [ ] **Step 7:** Commit (ks-sheet 저장소)

### Task 8: 배포 연결, README, 장애 주입 데모

**Files:**
- Modify: `airflow/docker-compose.yaml` (환경변수 주입, ks-db/job-matcher DB에 접근할 네트워크 또는 `host.docker.internal` 연결), `airflow/README.md`
- Create: `airflow/docs/monitoring-demo.md`, `airflow/scripts/inject_failure.sh`

**Interfaces:**
- Consumes: DAG `pipeline_health` (Task 5), 두 앱의 `job_runs` (Task 6, 7)

- [ ] **Step 1:** compose에 `.env`의 `KS_DB_URL`, `JM_DB_URL`, `TELEGRAM_*`, `ALERT_DB_URL`을 DAG 실행 컨테이너에 전달하고 `schemas/*.sql`을 해당 DB에 적용하는 방법을 README에 적는다.
- [ ] **Step 2:** `inject_failure.sh`: 시나리오 3개(잡 행 삭제로 stale, `status='failed'` 행 2건 삽입, 오래된 `running` 행 삽입)를 인자로 받아 `job_runs`에 직접 삽입/삭제한다. 실제 서비스 데이터는 건드리지 않는다.
- [ ] **Step 3:** 실제 환경에서 `docker compose up -d` 후 Airflow UI에서 `pipeline_health`를 수동 트리거 — Expected: 태스크 성공, 정상 시 알림 없음
- [ ] **Step 4:** 시나리오별로 스크립트 실행 → DAG 트리거 → 텔레그램 수신 확인 → 복구 후 복구 메시지 확인. 결과 스크린샷/로그를 `monitoring-demo.md`에 기록한다.
- [ ] **Step 5:** README에 "airflow 폴더 = 모니터링 프로젝트, ks-sheet/job-matcher = 계측 대상" 구조, 아키텍처 다이어그램, 규칙 표를 쓴다.
- [ ] **Step 6:** Commit
