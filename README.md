# airflow — 파이프라인 헬스 모니터링

`ks-sheet`(Rust 스케줄러 잡 19개)와 `job-matcher`(cron 09:00/18:00)가 실제로 돌고 있는지 감시한다.
이 폴더가 **모니터링 프로젝트**이고, 두 앱은 **계측 대상**이다. (`dags/etl_dag.py`, `scripts/*generater.py`는 별개의 Kafka ETL 연습용)

```
 ks-sheet (Rust)  ── run_tracked ──▶ job_runs (ks-db) ──┐
                                                         ├─▶ DAG pipeline_health (15분) ─▶ 텔레그램
 job-matcher (Py) ── run_once ────▶ job_runs (jm-db) ──┘        │
                                                          alert_state (중복/재알림/복구)
```

## 공통 계약
`schemas/job_runs.sql` 이 원본이다. 두 앱은 이 스키마를 따라 실행마다 한 행을 남긴다
(`running` → `ok|failed|skipped`, `items_ok`, `items_failed`, `error`). 기록이 실패해도 본 잡은 영향받지 않는다.

## 판정 규칙 (`dags/monitoring/rules.py`, 기대 주기는 `config/pipeline_sla.yaml`)
| # | 규칙 | 조건 |
|---|---|---|
| 1 | stale | 마지막 `ok` 이후 period×1.5 초과 |
| 2 | 연속 실패 | 최근 실행 2회 연속 `failed` |
| 3 | 조용한 공백 | `ok`인데 `items_ok=0`이 연속 3회 (`allow_zero: true` 잡은 제외) |
| 4 | 부분 실패 | 최근 실행의 실패 비율 > 30% |
| 5 | 멈춤/크래시 | `running`이 timeout 초과 |
| 6 | 호스트 다운 의심 | 한 소스의 모든 잡이 동시에 stale → 1건으로 묶음 |
| 7 | 모니터 장애 | 소스 DB를 읽지 못함 (알림 후 태스크 실패) |

알림은 정상→이상 1회, 지속 시 6시간마다 재알림, 복구 시 복구 메시지. 전송에 실패하면 기록하지 않아 다음 실행에서 재시도한다.

## 설정
1. 각 DB에 스키마 적용: ks-sheet 는 마이그레이션 `00024_job_runs.sql`(백엔드 시작 시 자동), job-matcher 는 `init_schema`(자동). 모니터용 `alert_state` 는 `psql $ALERT_DB_URL -f schemas/alert_state.sql`.
2. `.env.monitoring.example` 의 키를 `.env` 에 추가한다. 컨테이너는 `host.docker.internal` 로 호스트에 노출된 DB 포트에 접속한다.
3. `docker compose up -d` 후 Airflow UI 에서 `pipeline_health` 를 켠다.

## 개발
```bash
uv sync && uv run pytest tests/monitoring -v     # 규칙/알림/리더/DAG import (DB 불필요)
```
장애 주입 데모: `docs/monitoring-demo.md`, `scripts/inject_failure.sh`.
