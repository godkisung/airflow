import pandas as pd
from sqlalchemy import create_engine
from airflow.sdk import dag, task
from datetime import datetime
from faker import Faker
import pandas as pd
import random
from kafka import KafkaConsumer
import json

MAX_MESSAGES_PER_RUN = 500

@task
def run_etl_process():
    consumer = KafkaConsumer(
        'my_log_topic',
        bootstrap_servers = 'kafka:9092',
        auto_offset_reset = 'earliest',
        group_id = 'my_air_flow_consumer_group_v2',
        consumer_timeout_ms=10000
    )

    messages = []
    for message in consumer:
        messages.append(message.value.decode('utf-8'))
    
        if len(messages) >= MAX_MESSAGES_PER_RUN:
            print('max messages compilet')
            break
    
    consumer.close()

    if not messages:
        print('not load message')
        return
    
    log_data = [json.loads(m) for m in messages]
    df = pd.DataFrame(log_data)

    df_transform = pd.DataFrame()
    df_transform['client_id'] = df['ip_address']
    df_transform['endpoint'] = df['request_path']
    df_transform['respones_code'] = df['status_code']
    df_transform['is_error'] = df['status_code'].apply(lambda x:x >= 400)
    df_transform['log_time'] = pd.to_datetime(df['timestamp'])

    engine = create_engine('postgresql://airflow:airflow@postgres:5432/airflow')
    with engine.begin() as conn:
         df_transform.to_sql('web_logs', conn, if_exists='append', index=False, method='multi')
    print(f"{len(df_transform)} add complete")
    print('ETL complete')


@dag(dag_id = 'web_log_pipeline', start_date=datetime(2025, 1, 1), schedule='@daily', catchup=False)


def web_log_pipeline():
    run_etl_process()

web_log_pipeline()