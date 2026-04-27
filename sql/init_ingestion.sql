CREATE TABLE IF NOT EXISTS ingestion_runs (
    id SERIAL PRIMARY KEY,
    source_file_name TEXT NOT NULL,
    source_file_hash TEXT NOT NULL UNIQUE,
    bucket_name TEXT NOT NULL,
    object_name TEXT NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    row_count BIGINT NOT NULL,
    timestamp_column TEXT NOT NULL,
    min_timestamp TIMESTAMP NULL,
    max_timestamp TIMESTAMP NULL,
    status TEXT NOT NULL,
    message TEXT,
    started_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMP NULL
);
