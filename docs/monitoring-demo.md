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
