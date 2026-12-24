CREATE SCHEMA IF NOT EXISTS bronze; 
CREATE TABLE IF NOT EXISTS bronze.raw_api_snapshots ( 
    id BIGSERIAL PRIMARY KEY, 
    source_system TEXT NOT NULL,
    endpoint_name TEXT NOT NULL, 
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload_hash TEXT NOT NULL UNIQUE,
    raw_payload JSONB NOT NULL 
);
CREATE INDEX IF NOT EXISTS idx_bronze_source_ingested
    ON bronze.raw_api_snapshots (source_system, ingested_at DESC);
ALTER TABLE bronze.raw_api_snapshots ENABLE ROW LEVEL SECURITY;
