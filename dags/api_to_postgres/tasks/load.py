import logging
from typing import List, Dict

from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger("airflow.task")

TABLE_NAME = "products"


@task
def load(clean_data: List[Dict], postgres_conn_id: str):
    """
    Load cleaned API data into Postgres table.
    """

    logger.info("Starting load into Postgres")

    # 1. Get Postgres connection via Airflow Connection
    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # 2. Create table (idempotent)
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
        id INTEGER PRIMARY KEY,
        title TEXT,
        price NUMERIC,
        category TEXT,
        description TEXT,
        ingested_at TIMESTAMP DEFAULT now()
    );
    """
    cursor.execute(create_table_sql)

    existing_sql = f"SELECT COUNT(*) FROM {TABLE_NAME};"
    cursor.execute(existing_sql)
    existing_count = cursor.fetchone()[0]

    logger.info(f"Existing rows in table before load: {existing_count}")


    # 3. Prepare insert statement
    insert_sql = f"""
    INSERT INTO {TABLE_NAME} (id, title, price, category, description)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (id) DO NOTHING;
    """

    # 4. Prepare rows
    rows = [
        (
            item["id"],
            item["title"],
            item["price"],
            item["category"],
            item["description"],
        )
        for item in clean_data
    ]

    # 5. Insert data
    if rows:
        cursor.executemany(insert_sql, rows)
        conn.commit()
        logger.info(f"Loaded {len(rows)} records into '{TABLE_NAME}'")
    else:
        logger.warning("No data to load")

    # 6. Cleanup
    cursor.close()
    conn.close()
