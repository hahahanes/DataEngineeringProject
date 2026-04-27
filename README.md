# Bike Sharing Data Engineering Platform

A batch-processing data architecture for a data-intensive machine learning application, built as part of the IU Data Engineering course (DLMDSEDE02).

## Architecture Overview

```
CSV Files → Ingestion Service → MinIO (Data Lake) → Spark Aggregation → PostgreSQL → Streamlit Dashboard
                                                              ↑
                                               Apache Airflow (Orchestration)
```

| Component | Technology | Role |
|---|---|---|
| Ingestion | Python microservice | Reads monthly CSV chunks, uploads raw files to MinIO, records metadata in PostgreSQL |
| Data Lake | MinIO (S3-compatible) | Stores raw CSV files |
| Processing | Apache Spark | Reads raw files from MinIO, aggregates ride counts by date/hour/weekday, writes to PostgreSQL |
| Feature Store | PostgreSQL | Stores aggregated data ready for ML consumption |
| Orchestration | Apache Airflow 3.x | Schedules ingestion (monthly) and aggregation (quarterly) batch jobs |
| Visualization | Streamlit | Displays aggregated ride statistics |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- Docker Compose (included with Docker Desktop)

## Setup

### 1. Clone the repository

```bash
git clone <repository-url>
cd data-engineering-project
```

### 2. Create the Docker network

All services communicate over a shared external network that must be created once:

```bash
docker network create de_network
```

### 3. Build and start all services

```bash
docker compose up -d
```

This will:
- Start PostgreSQL (data warehouse) and MinIO (object storage)
- Run the Airflow database migration and set the admin password
- Start the Airflow webserver, scheduler, and DAG processor
- Start the Streamlit dashboard

Wait about 30–60 seconds for all services to become healthy. Check the status with:

```bash
docker compose ps
```

All services should show `running` or `healthy`. `airflow_init` will show `exited (0)` — this is expected.

## Accessing the Services

| Service | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Streamlit Dashboard | http://localhost:8501 | — |

## Running the Pipeline

The pipeline runs automatically on a schedule (every 5 minutes for ingestion, every 15 minutes for Spark in debug mode). To trigger it manually:

1. Open Airflow at http://localhost:8080
2. Trigger `bike_batch_pipeline_ingestion` — processes the next uningested monthly CSV file
3. Once ingestion completes, trigger `bike_batch_pipeline_spark` — aggregates all raw data and writes results to PostgreSQL
4. Open Streamlit at http://localhost:8501 to see the results

The ingestion DAG automatically selects the next unprocessed month on each run, cycling through the available CSV files in `data/monthly_chunks/`.

## Data

The dataset is the [European Bike Sharing Dataset](https://github.com/TUMFTM/european-bike-sharing-dataset) (TU Munich). One sample file (`trips_2022-08.csv`) is included in this repository to allow immediate pipeline execution. Each file contains timestamped bike trip records. The remaining monthly files exceed GitHub's 100 MB file size limit and must be downloaded separately.

To extend the dataset with 2023 data, download the full `trips.csv` from the source repository and run:

```bash
python data/preparation/split_dataset.py
```

## Project Structure

```
.
├── airflow/
│   ├── dags/
│   │   └── bike_batch_pipeline.py   # Ingestion + Spark DAGs
│   ├── Dockerfile                   # Custom Airflow image
│   ├── init_airflow.sh              # DB migration + password setup
│   └── requirements.txt
├── services/
│   ├── ingestion/                   # Python ingestion microservice
│   └── Spark/                       # PySpark aggregation microservice
├── services/streamlit/              # Streamlit dashboard
├── sql/                             # PostgreSQL init scripts
├── data/
│   ├── monthly_chunks/              # Monthly CSV input files
│   └── preparation/                 # Script to regenerate chunks from source
├── docker-compose.yml
└── .env                             # Environment variables (dev credentials only)
```

## Stopping the Project

```bash
# Stop all containers (data is preserved)
docker compose down

# Stop and remove all data volumes (clean slate)
docker compose down -v
```
