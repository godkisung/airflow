#!/usr/bin/env bash
# 장애 주입 데모: job_runs 에 'INJECTED' 표식 행을 넣어 pipeline_health 알림을 재현한다.
# 실제 잡 기록은 삭제/수정하지 않고, clean 으로 표식 행만 지운다.
# 사용: scripts/inject_failure.sh <DB_URL> <failed|hung|empty|clean> <job_name>
#   failed : 연속 2회 실패 행   -> 규칙 2
#   hung   : 3시간 전부터 running 인 행 -> 규칙 5
#   empty  : 처리 0건 ok 3회    -> 규칙 3 (allow_zero:false 인 잡, 예: jobmatcher)
#   clean  : 표식 행 삭제 -> 복구 메시지 확인
# psql 이 없으면: PSQL="docker run --rm -i --network host postgres:16 psql" scripts/inject_failure.sh ...
set -euo pipefail
[ $# -eq 3 ] || { sed -n 2,9p "$0"; exit 2; }
URL=$1; SCENARIO=$2; JOB=$3
q() { printf '%s\n' "$1" | ${PSQL:-psql} "$URL" -v ON_ERROR_STOP=1 -v job="$JOB" -q -f -; }
case "$SCENARIO" in
  failed) q "INSERT INTO job_runs (job_name,status,finished_at,error) SELECT :'job','failed',now(),'INJECTED failure' FROM generate_series(1,2)";;
  hung)   q "INSERT INTO job_runs (job_name,status,started_at,error) VALUES (:'job','running',now()-interval '3 hours','INJECTED')";;
  empty)  q "INSERT INTO job_runs (job_name,status,finished_at,items_ok,error) SELECT :'job','ok',now(),0,'INJECTED' FROM generate_series(1,3)";;
  clean)  q "DELETE FROM job_runs WHERE job_name=:'job' AND error LIKE 'INJECTED%'";;
  *) echo "unknown scenario: $SCENARIO" >&2; exit 2;;
esac
echo "done: $SCENARIO $JOB"
