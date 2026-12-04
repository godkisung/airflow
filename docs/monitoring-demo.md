# 장애 주입 데모

`scripts/inject_failure.sh <DB_URL> <failed|hung|empty|clean> <job_name>` 으로 `job_runs` 에
`INJECTED` 표식 행을 넣고, DAG 를 실행해 알림을 확인한다. 실제 기록은 건드리지 않고 `clean` 이 표식 행만 지운다.
(`psql` 이 없으면 `PSQL="docker run --rm -i --network host postgres:16 psql"`)

| 시나리오 | 명령 | 기대 알림 |
|---|---|---|
| 연속 실패 | `... failed kiwoom_sync` | 규칙2 |
| 멈춤 | `... hung jobmatcher` | 규칙5 |
| 조용한 공백 | `... empty jobmatcher` | 규칙3 |
| 잡 중단 | 백엔드 정지 후 period×1.5 경과 (또는 YAML period 를 짧게) | 규칙1 / 전부면 규칙6 |
| 복구 | `... clean <job>` | 복구 메시지 |

## 로컬 검증 기록 (2026-11-17)
일회용 PostgreSQL 컨테이너 2개(ks-sheet 용, job-matcher 용)에 `run_check` 를 직접 실행했다.
텔레그램은 가짜 전송 함수로 대체했다 (실제 봇 전송은 아직 검증하지 않음).

1. 기록 없음 → `🚨 규칙6 호스트/백엔드 다운 의심: 전체 잡 19개가 모두 stale`, `🚨 [jobmatcher] 규칙1 stale`
2. `empty` + `hung` 주입 → `🚨 규칙3 조용한 공백`, `🚨 규칙5 멈춤`, `✅ 규칙1 복구됨`
3. 같은 상태에서 재실행 → 새 알림 없음 (중복 억제)
4. `clean` → `🚨 규칙1 stale`, `✅ 규칙3 복구됨`, `✅ 규칙5 복구됨`

## 실환경 검증 기록 (2026-12-04)

실제 텔레그램 봇과 Airflow Docker 스택(apache/airflow:3.1.1, CeleryExecutor)으로 확인했다. 소스 DB는 실제 운영 DB다(ks-sheet `kssheet`, job-matcher `jobmatcher`, 둘 다 호스트 5433).

준비
- job-matcher: `jobmatcher init-db`로 `job_runs` 생성. 브랜치 코드가 11/17부터 cron에서 돌았지만 테이블이 없어 매 실행마다 `job_runs start failed` 오류가 로그에 남고 있었다(파이프라인 자체는 계속 동작). 생성 후 18:00 cron 실행이 `ok`로 기록됐다.
- ks-sheet: 마이그레이션 전 `pg_dump` 백업 후 백엔드를 feature 브랜치로 기동해 00024 적용(`_sqlx_migrations` 최대 버전 24).
- Airflow: 비밀값은 저장소 밖 env 파일(`ENV_FILE_PATH`)에 두었다. `airflow/.env`는 git에 추적되므로 쓰지 않았다. 호스트 포트 충돌(5433은 ks-sheet DB, 8080은 ks-sheet 백엔드)은 저장소 밖 compose override로 피했다(Airflow 메타 DB는 호스트 포트 미노출, API 서버 8090). Kafka 등 연습용 서비스는 띄우지 않고 Airflow 핵심 서비스만 기동했다.
- `schemas/alert_state.sql`을 Airflow 메타 DB에 적용.

결과
| 단계 | 기대 | 결과 |
|---|---|---|
| DAG 로드 | import 오류 없음 | `list-import-errors` 없음, `pipeline_health` 등록 |
| 첫 실행 | 태스크 성공 | success. job-matcher는 정상이라 알림 없음 |
| 첫 실행의 ks-sheet | — | 규칙6 "호스트/백엔드 다운 의심" 1건 전송. 백엔드를 막 기동해 19개 잡 모두 기록이 없었기 때문(알려진 첫 배포 오탐, 소스별 묶음 덕분에 19건이 아니라 1건) |
| `inject_failure.sh ... failed jobmatcher` 후 실행 | 규칙2 알림 | `alert_state`에 (jobmatcher, 2) 기록 = 전송 성공 |
| `inject_failure.sh ... clean jobmatcher` 후 실행 | 복구 메시지, 상태 해제 | jobmatcher 알림 상태 삭제 = 복구 메시지 전송 |

- 전송 확인 근거: `send_telegram`은 HTTP 오류에서 예외를 던지고, `run_check`는 전송에 성공한 메시지만 `alert_state`에 저장한다. 태스크 로그에 `alert send failed`, `cannot read job_runs`가 없다.
- 주입 행은 `INJECTED` 표식 행만 넣고 `clean`으로 지웠다. 실제 실행 기록은 건드리지 않았다.

발견한 문제
- **첫 배포 직후 알림 폭주 위험(미뤄둔 Minor가 실환경에서 확인됨):** ks-sheet 잡 하나라도 성공하면 규칙6 묶음이 풀리고, 아직 한 번도 안 돈 나머지 잡이 각각 규칙1 "성공 기록 없음"으로 알려진다. 주 1회 잡은 최대 7일간 6시간마다 재알림된다. 그래서 검증 후 DAG를 **일시정지**했다. 해결책: 잡별 첫 기록 전 grace(예: 배포 시각 + period) 또는 "기록 없음"은 규칙6에서만 다루기.

수정 (2026-12-04, 같은 날)
- `rules.evaluate_all`이 소스별로 가장 오래된 실행 기록 시각(`watch_since`, 계측 시작 추정)을 구해 `evaluate_job`에 넘긴다. 성공도 실패도 없는 잡(기록 없음, 또는 첫 실행이 진행 중)은 `watch_since`부터 `period × stale_factor`가 지나기 전까지 규칙1로 보지 않는다. 실패 기록이 있으면 유예하지 않는다.
- 소스 전체에 기록이 하나도 없으면 `watch_since`가 없어 기존대로 모든 잡이 stale → 규칙6(백엔드 다운/미배포)을 낸다.
- 테스트 5개 추가(유예 안 침묵, 유예 후 stale, 잡별 주기 적용, 첫 실행 진행 중, 실패 기록은 유예 안 함). 전체 42개 통과.
- 재확인: 수정 후 실제 DB로 판정(ks-sheet 2/19개 잡만 기록) → 알림 0건, 수정 전 규칙이면 17건. DAG 재가동 후 첫 실행 success, ks_sheet 규칙6 상태 해제(복구 메시지).
