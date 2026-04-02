from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pendulum
import sys
import os

sys.path.insert(0, os.path.abspath(os.path.dirname(__file__) + '/../src'))

from producer import fetch_and_publish_scores

default_args = {
    'owner': 'mp',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'nba_kafka_ingestion',
    default_args=default_args,
    description='Fetching live data from NBA API and sending to Kafka',
    schedule_interval=timedelta(hours=1),
    start_date=pendulum.datetime(2026,3,1,tz='UTC'),
    catchup=False,
    tags=['nba','ingestion']
) as dag:
    ingest_live_scores =  PythonOperator(
        task_id = 'publish_live_scores_to_kafka',
        python_callable=fetch_and_publish_scores
    )
    ingest_live_scores