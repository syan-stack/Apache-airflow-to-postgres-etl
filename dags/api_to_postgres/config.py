from datetime import datetime, timedelta

DAG_ID = "api_to_postgres_etl_v2"

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2)
}

START_DATE = datetime(2024, 1, 1)

API_URL = "https://fakestoreapi.com/products"

POSTGRES_CONN_ID = "postgres_default"

TARGET_TABLE = "products"