# 파이프라인 끊김 감지 (ks-sheet + job-matcher) 설계

날짜: 2026-11-17 / 상태: 승인됨 (사용자 "진행해")

## 의도와 이유
ks-sheet(Rust, 약 20개 tokio_cron_scheduler 잡)와 job-matcher(Python, cron 09:00/18:00)는
실패를 로그로만 남겨서 "안 돌았는지 / 실패했는지 / 일부만 실패했는지"를 알 수 없다.
포트폴리오 목적으로, 기존 `airflow/` 프로젝트를 실제 파이프라인 두 개의 헬스 모니터로 붙인다.

## 목표
- 두 프로젝트에 공통 `job_runs` 실행 기록을 남긴다.
- Airflow DAG `pipeline_health`가 15분마다 SLA 규칙 6개로 이상을 판정하고 텔레그램으로 알린다.
- 장애 주입 데모와 규칙별 테스트로 동작을 증명한다.

## 비목표 / 안티골
- 기존 스케줄러(Tokio cron, 시스템 cron)를 Airflow로 대체하지 않는다 (관찰만).
- 적재 데이터의 내용 품질 검증, Grafana 대시보드, Kafka 연동은 하지 않는다.
- 안티골: 알림 폭주. 같은 이상을 반복 알림하면 실패로 본다.

## 접근법 (사용자가 C 선택)
- A. Airflow가 외부에서 마지막 데이터 시각만 조회: 앱 무수정, 원인 불명.
- B. 앱 내 하트비트 + cron 스크립트: 단순하나 포트폴리오 가치 약함.
- **C. 앱이 `job_runs`를 기록하고 Airflow가 SLA 검증/알림 (채택)**: 원인을 아는 감지, 계측+오케스트레이션+알림 시연. 앱 코드를 조금 수정해야 함.

## 설계

### 1. 공통 스키마 `job_runs` (각 프로젝트 자기 DB)
**스키마 원본(SQL)은 `airflow/schemas/job_runs.sql`에 두고, 두 앱은 이를 따라 구현한다 (공통 계약을 한 곳에).**
`id, job_name, started_at, finished_at, status(running|ok|failed|skipped), items_ok, items_failed, error`

- ks-sheet: sqlx migration 추가. `run_tracked(db, "job_name", || async {...})` 래퍼(`services/job_runs.rs`)로
  `scheduler.rs`의 잡을 감싼다. 래퍼는 시작 시 `running` 행을 INSERT, 종료 시 UPDATE.
  잡 본문은 `Result<Stats{ok,failed}>`를 반환하도록 최소 수정. 종목별 루프는 성공/실패를 센다.
- job-matcher: `store.py` 스키마에 `job_runs` 추가. 기존 `runs`(사이트별)는 유지.
  `run_once`를 감싸 실행 단위 기록(`job_name="jobmatcher"`)을 남기고, `locked`로 건너뛰면 `skipped`로 기록.
  `items_ok=new+evaluated`, `items_failed=llm_failed + error/blocked 사이트 수`.

### 2. 판정 규칙 (Airflow DAG, `dags/monitoring/pipeline_health.py`, 15분 주기; 연습용 Kafka DAG와 분리해 `dags/monitoring/` 하위에 둔다)
기대 주기는 `config/pipeline_sla.yaml`(잡별 period, grace, 타임아웃, 규칙 임계값)로 관리.

| # | 규칙 | 조건 |
|---|---|---|
| 1 | stale | 마지막 `ok` 이후 period×1.5 초과 |
| 2 | 연속 실패 | 최근 실행 2회 이상 연속 `failed` |
| 3 | 조용한 공백 | `ok`인데 `items_ok=0`이 연속 3회 이상 (job-matcher는 사이트별 `runs`의 blocked/error/0건 포함) |
| 4 | 부분 실패 | `items_failed/(ok+failed) > 30%` |
| 5 | 멈춤/크래시 | `running`인데 타임아웃 초과 |
| 6 | 호스트 장애 | 모든 잡이 동시에 stale이면 개별 알림 대신 1건("호스트/백엔드 다운")으로 묶음 |

규칙 판정은 DB 접근과 분리된 순수 함수로 구현해 단위 테스트한다.

### 3. 알림
- 텔레그램. 정상→이상 전이 시 1회, 지속 시 6시간마다 재알림, 복구 시 복구 메시지.
- 중복 방지용 `alert_state(job_name, rule, status, first_seen, last_alerted)` 테이블 (Airflow Postgres).
- 메시지: 잡 이름, 규칙 번호, 마지막 성공 시각, 마지막 에러.

### 4. 포트폴리오 산출물
- README: "airflow 폴더 = 모니터링 프로젝트, ks-sheet/job-matcher = 계측 대상" 구조 설명, 아키텍처 다이어그램, 규칙 표, 사용법.
- 장애 주입 데모 스크립트/문서: 잡 중단, 잘못된 API 키, 크롤러 차단 등으로 알림 발생을 기록.
- 규칙별 pytest (가짜 `job_runs` 데이터).

## 제약
- Airflow 3.1.1 (`airflow.sdk` 사용, 기존 DAG와 동일).
- Airflow 컨테이너가 ks-db / job-matcher DB에 접근해야 함 (Docker 네트워크 연결 또는 포트 노출).
- ks-sheet 잡 시각은 UTC cron. 잡 수가 많아 SLA YAML은 `scheduler.rs` 주석 기준으로 작성.

## 빌더 판단에 맡기는 부분 (설계자의 선택 — 확인 필요)
- 네트워크 연결 방식(공유 Docker 네트워크 vs host 포트), Airflow Connection/Variable 구성.
- 규칙 임계값의 초기값(위 표 값은 기본값), 텔레그램 봇 토큰 보관 위치(.env).
- ks-sheet에서 `run_tracked` 래퍼 적용 순서 (실패 영향이 큰 잡부터 점진 적용 가능).
- 구동 환경(상시 서버 vs PC)은 사용자가 답하지 않음: 규칙 6(호스트 장애 묶음)으로 완화하며,
  Airflow가 꺼져 있는 시간 자체는 감지 범위 밖이다.
