import logging
from airflow.decorators import task 
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger("airflow.task")

TABLE_NAME = "products"


@task
def dq_check(postgres_conn_id: str):
    logger.info("Starting data quality check")

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # 1️⃣ Check table not empty
    cursor.execute(f"SELECT COUNT(*) FROM {TABLE_NAME}")
    row_count = cursor.fetchone()[0]

    if row_count == 0:
        raise ValueError("DQ FAILED: products table is empty")

    # 2️⃣ Check primary key uniqueness
    cursor.execute(f"""
        SELECT COUNT(*) - COUNT(DISTINCT id)
        FROM {TABLE_NAME}
    """)
    duplicate_count = cursor.fetchone()[0]

    if duplicate_count > 0:
        raise ValueError("DQ FAILED: duplicate IDs found")

    cursor.close()
    conn.close()

    logger.info(f"DQ PASSED: {row_count} records in {TABLE_NAME}")