from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import psycopg2
import time

DB_HOST = "postgres"
DB_NAME = "airflow"
DB_USER = "airflow"
DB_PASSWORD = "airflow"


# ---------- EXTRACT ----------
def extract_api(**context):
    url = "https://fakestoreapi.com/products"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()

    context["ti"].xcom_push(key="raw_products", value=data)


# ---------- TRANSFORM ----------
def transform_data(**context):
    raw_data = context["ti"].xcom_pull(
        key="raw_products",
        task_ids="extract_api"
    )

    transformed = []
    for item in raw_data:
        transformed.append({
            "id": item["id"],
            "title": item["title"],
            "price": item["price"],
            "category": item["category"]
        })

    context["ti"].xcom_push(key="clean_products", value=transformed)


# ---------- LOAD ----------
def load_to_postgres(**context):
    products = context["ti"].xcom_pull(
        key="clean_products",
        task_ids="transform_data"
    )

    for _ in range(5):
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD
            )
            break
        except psycopg2.OperationalError:
            time.sleep(5)

    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS products (
            id INTEGER PRIMARY KEY,
            title TEXT,
            price NUMERIC,
            category TEXT
        )
    """)

    for item in products:
        cur.execute("""
            INSERT INTO products (id, title, price, category)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
        """, (
            item["id"],
            item["title"],
            item["price"],
            item["category"]
        ))

    conn.commit()
    cur.close()
    conn.close()


with DAG(
    dag_id="api_to_postgres_etl",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["etl", "api", "postgres"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_api",
        python_callable=extract_api,
        retries=2,
        retry_delay=timedelta(seconds=5),
    )

    transform_task = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
        retries=3,
        retry_delay=timedelta(seconds=10),
    )

    extract_task >> transform_task >> load_task
