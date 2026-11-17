"""ks-sheet / job-matcher 의 job_runs 를 15분마다 검사해 이상을 텔레그램으로 알린다."""
import os
from datetime import datetime, timezone
from pathlib import Path

import sqlalchemy as sa
from airflow.sdk import dag, task

from monitoring.alerts import send_telegram
from monitoring.check import run_check
from monitoring.sla import load_sla

SLA_PATH = Path(os.environ.get("PIPELINE_SLA_PATH", Path(__file__).parents[2] / "config" / "pipeline_sla.yaml"))


@dag(dag_id="pipeline_health", schedule="*/15 * * * *", start_date=datetime(2025, 1, 1), catchup=False,
     max_active_runs=1, tags=["monitoring"])
def pipeline_health():
    @task
    def check_pipelines():
        engines = {"ks_sheet": sa.create_engine(os.environ["KS_DB_URL"]),
                   "job_matcher": sa.create_engine(os.environ["JM_DB_URL"])}
        token, chat = os.environ["TELEGRAM_BOT_TOKEN"], os.environ["TELEGRAM_CHAT_ID"]
        failed = run_check(slas=load_sla(SLA_PATH), engines=engines,
                           alert_engine=sa.create_engine(os.environ["ALERT_DB_URL"]),
                           send=lambda text: send_telegram(text, token, chat),
                           now=datetime.now(timezone.utc))
        if failed:
            raise RuntimeError(f"cannot read job_runs from: {', '.join(failed)}")

    check_pipelines()


pipeline_health()
