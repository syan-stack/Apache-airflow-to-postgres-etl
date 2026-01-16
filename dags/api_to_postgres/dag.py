from airflow import DAG
from airflow.utils.dates import days_ago

from api_to_postgres.config import (
    DAG_ID,
    DEFAULT_ARGS,
    API_URL,
    POSTGRES_CONN_ID,
)

from api_to_postgres.tasks.extract import extract
from api_to_postgres.tasks.transform import transform
from api_to_postgres.tasks.load import load
from api_to_postgres.tasks.dq_check import dq_check


with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    tags=["api", "etl", "postgres"],
) as dag:

    raw_data = extract(API_URL)
    clean_data = transform(raw_data)
    load(clean_data, POSTGRES_CONN_ID)
    dq_task = dq_check(POSTGRES_CONN_ID)