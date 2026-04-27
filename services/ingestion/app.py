import hashlib
import io
import os
import sys
from datetime import datetime
from typing import Optional, Tuple

import boto3
import pandas as pd
from botocore.client import Config
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


# -----------------------------
# Configuration
# -----------------------------
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "mlwarehouse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "mluser")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "mlpassword")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "minioadmin"))
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"))
MINIO_BUCKET = os.getenv("INGESTION_BUCKET", "raw-bike-data")
MINIO_OBJECT_PREFIX = os.getenv("INGESTION_OBJECT_PREFIX", "trips")

SOURCE_FILE = os.getenv("INGESTION_SOURCE_FILE", "/data/trips.csv")
TIMESTAMP_COLUMN = os.getenv("INGESTION_TIMESTAMP_COLUMN", "started_at")
CHUNK_SIZE = int(os.getenv("INGESTION_CHUNK_SIZE", "100000"))


# -----------------------------
# Helpers
# -----------------------------
def log(message: str) -> None:
    print(f"[INGESTION] {datetime.utcnow().isoformat()}Z - {message}", flush=True)


def fail(message: str, exit_code: int = 1) -> None:
    log(f"ERROR: {message}")
    sys.exit(exit_code)


def get_db_engine():
    db_url = (
        f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )
    return create_engine(db_url, future=True)


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket_exists(s3_client, bucket_name: str) -> None:
    existing = s3_client.list_buckets()
    bucket_names = [b["Name"] for b in existing.get("Buckets", [])]
    if bucket_name not in bucket_names:
        log(f"Bucket '{bucket_name}' does not exist. Creating it.")
        s3_client.create_bucket(Bucket=bucket_name)
    else:
        log(f"Bucket '{bucket_name}' already exists.")


def compute_file_hash(file_path: str) -> str:
    sha256 = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def get_file_size(file_path: str) -> int:
    return os.path.getsize(file_path)


def build_object_name(file_path: str, file_hash: str) -> str:
    file_name = os.path.basename(file_path)
    timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    return f"{MINIO_OBJECT_PREFIX}/{timestamp}_{file_hash[:12]}_{file_name}"


def validate_source_file(file_path: str) -> None:
    if not os.path.exists(file_path):
        fail(f"Source file not found: {file_path}")
    if not os.path.isfile(file_path):
        fail(f"Source path is not a file: {file_path}")


def analyze_csv(file_path: str, timestamp_column: str, chunk_size: int) -> Tuple[int, Optional[pd.Timestamp], Optional[pd.Timestamp]]:
    total_rows = 0
    min_ts = None
    max_ts = None
    column_checked = False

    log(f"Analyzing CSV in chunks of {chunk_size} rows.")
    for chunk in pd.read_csv(file_path, chunksize=chunk_size):
        if not column_checked:
            if timestamp_column not in chunk.columns:
                available_columns = ", ".join(chunk.columns.astype(str).tolist())
                fail(
                    f"Timestamp column '{timestamp_column}' not found. "
                    f"Available columns: {available_columns}"
                )
            column_checked = True

        total_rows += len(chunk)

        ts_series = pd.to_datetime(
            chunk[timestamp_column],
            errors="coerce",
            unit="s"
        )
        chunk_min = ts_series.min()
        chunk_max = ts_series.max()

        if pd.notna(chunk_min):
            min_ts = chunk_min if min_ts is None else min(min_ts, chunk_min)
        if pd.notna(chunk_max):
            max_ts = chunk_max if max_ts is None else max(max_ts, chunk_max)

        log(f"Processed chunk. Current total rows: {total_rows}")

    if not column_checked:
        fail("CSV file appears to be empty or unreadable.")

    return total_rows, min_ts, max_ts


def upload_file_to_minio(s3_client, file_path: str, bucket_name: str, object_name: str) -> None:
    log(f"Uploading file to MinIO: s3://{bucket_name}/{object_name}")
    s3_client.upload_file(file_path, bucket_name, object_name)
    log("Upload finished successfully.")


def ingestion_run_exists(engine, file_hash: str) -> bool:
    sql = text("""
        SELECT 1
        FROM ingestion_runs
        WHERE source_file_hash = :file_hash
        LIMIT 1
    """)
    with engine.connect() as conn:
        result = conn.execute(sql, {"file_hash": file_hash}).first()
        return result is not None


def insert_ingestion_run(
    engine,
    source_file_name: str,
    source_file_hash: str,
    bucket_name: str,
    object_name: str,
    file_size_bytes: int,
    row_count: int,
    timestamp_column: str,
    min_timestamp,
    max_timestamp,
    status: str,
    message: Optional[str],
) -> None:
    sql = text("""
        INSERT INTO ingestion_runs (
            source_file_name,
            source_file_hash,
            bucket_name,
            object_name,
            file_size_bytes,
            row_count,
            timestamp_column,
            min_timestamp,
            max_timestamp,
            status,
            message,
            started_at,
            finished_at
        )
        VALUES (
            :source_file_name,
            :source_file_hash,
            :bucket_name,
            :object_name,
            :file_size_bytes,
            :row_count,
            :timestamp_column,
            :min_timestamp,
            :max_timestamp,
            :status,
            :message,
            CURRENT_TIMESTAMP,
            CURRENT_TIMESTAMP
        )
    """)
    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "source_file_name": source_file_name,
                "source_file_hash": source_file_hash,
                "bucket_name": bucket_name,
                "object_name": object_name,
                "file_size_bytes": file_size_bytes,
                "row_count": row_count,
                "timestamp_column": timestamp_column,
                "min_timestamp": min_timestamp.to_pydatetime() if min_timestamp is not None else None,
                "max_timestamp": max_timestamp.to_pydatetime() if max_timestamp is not None else None,
                "status": status,
                "message": message,
            },
        )


def main() -> None:
    log("Starting ingestion service.")
    validate_source_file(SOURCE_FILE)

    source_file_name = os.path.basename(SOURCE_FILE)
    file_size_bytes = get_file_size(SOURCE_FILE)
    source_file_hash = compute_file_hash(SOURCE_FILE)

    log(f"Source file: {SOURCE_FILE}")
    log(f"File size: {file_size_bytes} bytes")
    log(f"SHA256: {source_file_hash}")

    try:
        engine = get_db_engine()
        s3_client = get_s3_client()
    except Exception as e:
        fail(f"Could not initialize database or object storage clients: {e}")

    try:
        if ingestion_run_exists(engine, source_file_hash):
            log("This file was already ingested before. Skipping duplicate ingestion.")
            return

        ensure_bucket_exists(s3_client, MINIO_BUCKET)

        row_count, min_ts, max_ts = analyze_csv(
            SOURCE_FILE,
            TIMESTAMP_COLUMN,
            CHUNK_SIZE,
        )

        object_name = build_object_name(SOURCE_FILE, source_file_hash)
        upload_file_to_minio(s3_client, SOURCE_FILE, MINIO_BUCKET, object_name)

        insert_ingestion_run(
            engine=engine,
            source_file_name=source_file_name,
            source_file_hash=source_file_hash,
            bucket_name=MINIO_BUCKET,
            object_name=object_name,
            file_size_bytes=file_size_bytes,
            row_count=row_count,
            timestamp_column=TIMESTAMP_COLUMN,
            min_timestamp=min_ts,
            max_timestamp=max_ts,
            status="SUCCESS",
            message="Raw file uploaded and metadata recorded.",
        )

        log("Ingestion completed successfully.")
        log(f"Rows: {row_count}")
        log(f"Time range: {min_ts} -> {max_ts}")

    except SQLAlchemyError as e:
        fail(f"Database error: {e}")
    except Exception as e:
        fail(f"Ingestion failed: {e}")


if __name__ == "__main__":
    main()
