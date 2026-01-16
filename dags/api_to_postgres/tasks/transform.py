import logging
from airflow.decorators import task

logger = logging.getLogger("airflow.task")

REQUIRED_FIELDS = {
    "id": int,
    "title": str,
    "price": float,
    "category": str,
    "description": str,
}

@task
def transform(raw_data: list) -> list:
    logger.info("Starting data transformation")

    cleaned_data = []

    for record in raw_data:
        transformed_record = {}

        for field, field_type in REQUIRED_FIELDS.items():
            if field not in record:
                raise ValueError(f"Missing required field: {field}")

            value = record[field]

            try:
                transformed_record[field] = field_type(value)
            except Exception as e:
                raise ValueError(
                    f"Invalid type for field '{field}': {value}"
                ) from e

        cleaned_data.append(transformed_record)

    if not cleaned_data:
        raise ValueError("No valid records after transformation")

    logger.info(f"Transformed {len(cleaned_data)} records successfully")
    return cleaned_data
