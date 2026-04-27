import glob
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

DEBUG = True

INGESTION_SCHEDULE = "*/5 * * * *" if DEBUG else "0 2 1 * *"
SPARK_SCHEDULE = "*/15 * * * *" if DEBUG else "0 3 1 1,4,7,10 *"

DATA_PATH = os.environ.get(
    "HOST_DATA_PATH",
    r"C:\Users\goldfuss\OneDrive - adesso Group\Hannes_Privat\data-engineering-project\data",
)

POSTGRES_CONN = "postgresql+psycopg2://mluser:mlpassword@postgres:5432/mlwarehouse"
MONTHLY_CHUNKS_DIR = "/data/monthly_chunks"


def find_next_file() -> str | bool:
    from sqlalchemy import create_engine, text

    available = sorted(glob.glob(f"{MONTHLY_CHUNKS_DIR}/trips_*.csv"))
    if not available:
        return False

    engine = create_engine(POSTGRES_CONN)
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT source_file_name FROM ingestion_runs WHERE status = 'SUCCESS'")
        ).fetchall()

    processed = {row[0] for row in rows}

    for path in available:
        filename = os.path.basename(path)
        if filename not in processed:
            return filename

    return False


with DAG(
    dag_id="bike_batch_pipeline_ingestion",
    start_date=datetime(2025, 1, 1),
    schedule=INGESTION_SCHEDULE,
    catchup=False,
    tags=["data-engineering", "batch", "bike"],
) as ingestion_dag:

    next_file = ShortCircuitOperator(
        task_id="find_next_file",
        python_callable=find_next_file,
    )

    run_ingestion = DockerOperator(
        task_id="run_ingestion",
        image="de_ingestion:latest",
        api_version="auto",
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        network_mode="de_network",
        mounts=[
            Mount(
                source=DATA_PATH,
                target="/data",
                type="bind",
            )
        ],
        environment={
            "POSTGRES_HOST": "postgres",
            "POSTGRES_PORT": "5432",
            "POSTGRES_DB": "mlwarehouse",
            "POSTGRES_USER": "mluser",
            "POSTGRES_PASSWORD": "mlpassword",
            "MINIO_ENDPOINT": "http://minio:9000",
            "MINIO_ACCESS_KEY": "minioadmin",
            "MINIO_SECRET_KEY": "minioadmin123",
            "INGESTION_BUCKET": "raw-bike-data",
            "INGESTION_OBJECT_PREFIX": "trips",
            "INGESTION_SOURCE_FILE": "/data/monthly_chunks/{{ ti.xcom_pull(task_ids='find_next_file') }}",
            "INGESTION_TIMESTAMP_COLUMN": "time_start",
            "INGESTION_CHUNK_SIZE": "100000",
        },
        mount_tmp_dir=False,
    )

    next_file >> run_ingestion

with DAG(
    dag_id="bike_batch_pipeline_spark",
    start_date=datetime(2025, 1, 1),
    schedule=SPARK_SCHEDULE,
    catchup=False,
    tags=["data-engineering", "batch", "bike"],
) as spark_dag:

    run_spark = DockerOperator(
        task_id="run_spark_aggregation",
        image="de_spark:latest",
        api_version="auto",
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        network_mode="de_network",
        environment={
            "MINIO_ROOT_USER": "minioadmin",
            "MINIO_ROOT_PASSWORD": "minioadmin123",
            "SPARK_APP_NAME": "BikeDataAggregation",
            "SPARK_S3_BUCKET": "raw-bike-data",
            "SPARK_TIMESTAMP_COLUMN": "time_start",
            "JDBC_URL": "jdbc:postgresql://postgres:5432/mlwarehouse",
            "JDBC_USER": "mluser",
            "JDBC_PASSWORD": "mlpassword",
            "JDBC_TABLE": "aggregated_rides",
        },
        mount_tmp_dir=False,
    )
