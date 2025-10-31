import pandas as pd
from sqlalchemy import create_engine
from airflow.sdk import dag, task
from datetime import datetime
from faker import Faker
import pandas as pd
import random
from kafka import KafkaConsumer

def Consume_from_Kafka():
    consumer = KafkaConsumer(
        bootst
    )




@task
def run_etl_process():
    # E
    df = pd.read_json('/opt/airflow/data/source_logs.json')
    print({len(df)})

    # T 스키마에 맞게 trance
    df_transform = pd.DataFrame()
    df_transform['client_id'] = df['ip_address']
    df_transform['endpoint'] = df['request_path']
    df_transform['respones_code'] = df['status_code']
    df_transform['is_error'] = df['status_code'].apply(lambda x:x >= 400)
    df_transform['log_time'] = pd.to_datetime(df['timestamp'])
    
    # L
    engine = create_engine('postgresql://airflow:airflow@postgres:5432/airflow')
    with engine.begin() as conn:
         df_transform.to_sql('web_logs', conn, if_exists='append', index=False, method='multi')
    print(f"{len(df_transform)} add complete")
    print('ETL complete')



@dag(dag_id = 'web_log_pipeline', start_date=datetime(2025, 1, 1), schedule='@daily', catchup=False)


def web_log_pipeline():
    run_etl_process()

web_log_pipeline()