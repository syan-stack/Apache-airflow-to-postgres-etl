import logging
import requests
from airflow.decorators import task

logger = logging.getLogger("airflow.task")

@task
def extract(api_url: str) -> list:
    logger.info(f"Fetching data from API: {api_url}")

    response = requests.get(api_url, timeout=30)
    response.raise_for_status()

    data = response.json()

    if not data:
        raise ValueError("API returned empty dataset")

    logger.info(f"Fetched {len(data)} records from API")
    return data
