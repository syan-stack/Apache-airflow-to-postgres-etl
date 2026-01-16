# Date engineering project (API to postgres ETL pipeline) with APACHE AIRFLOW

##  Project  Overview
This project demonstrates a production style ETL pipeline built with **Apache Airflow**, **Docker**, and **PostgreSQL**.

The pipeline extracts product data from a public/fake API(for buid portfolio only), performs data cleaning and transformation, and loads the data incrementally into a Postgres database.

---

## Project Architecture @ Overview

API → Airflow DAG → Postgres

- **Extract**: Fetch data from external REST API
- **Transform**: Clean and checking the data, do normalize fields
- **Load**: Incrementally load data into Postgres
- **Orchestration**: Managed by Apache Airflow

External API
↓
[Extract Task]
↓
[Transform Task]
↓
[Load Task]
↓
[Data Quality Check]
↓
PostgreSQL
---
## Design Decisions (How and why this design?)

- **Modular task structure** improves readability, testing, and reusability
- **Airflow Connections** are used for secure credential management
- **Incremental load strategy** avoiding duplicate inserts without relying on source timestamps
- **Post-load DQ checks** ensure downstream systems never consume bad data
- **Fail-fast principle** aligns with production-grade pipelines

## Tech Stack(tools)

- Python 3.12
- Apache Airflow 2.9
- PostgreSQL 15
- Docker & Docker Compose

---

##  Key Features

- Modular DAG structure (tasks separated by dependency and responsibil)
- incremental loading strategy
- Automatic table creation
- Audit column (`ingested_at`) for lineage & debugging
- Airflow Connections for secure credential handling

---

## 📂 Project Structure

airflow-etl/
├── dags/
│ └── api_to_postgres/
│ ├── dags.py
│ ├── config.py
│ └── tasks/
│ ├── extract.py
│ ├── transform.py
│ └── load.py
├── docker-compose.yml
└── README.md