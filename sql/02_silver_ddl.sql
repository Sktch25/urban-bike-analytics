CREATE SCHEMA IF NOT EXISTS silver;

-- Tracks which Bronze snapshots have already been unpacked into Silver
CREATE TABLE IF NOT EXISTS silver.processed_snapshots (
    bronze_snapshot_id  BIGINT PRIMARY KEY REFERENCES bronze.raw_api_snapshots(id),
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 1. Cleaned Citi Bike Station Metadata
CREATE TABLE IF NOT EXISTS silver.station_information (
    id                  BIGSERIAL PRIMARY KEY,
    bronze_snapshot_id  BIGINT NOT NULL REFERENCES bronze.raw_api_snapshots(id),
    station_id          TEXT NOT NULL,
    name                TEXT NOT NULL,
    short_name          TEXT,
    lat                 DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN 40.4 AND 41.0),
    lon                 DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -74.3 AND -73.6),
    capacity            INTEGER NOT NULL CHECK (capacity >= 0),
    region_id           TEXT,
    snapshot_at         TIMESTAMPTZ NOT NULL,
    UNIQUE (station_id, snapshot_at)
);

-- 2. Cleaned Citi Bike Station Status (snapped to UTC hour for longitudinal alignment)
CREATE TABLE IF NOT EXISTS silver.station_status (
    id                      BIGSERIAL PRIMARY KEY,
    bronze_snapshot_id      BIGINT NOT NULL REFERENCES bronze.raw_api_snapshots(id),
    station_id              TEXT NOT NULL,
    num_bikes_available     INTEGER NOT NULL CHECK (num_bikes_available >= 0),
    num_ebikes_available    INTEGER NOT NULL DEFAULT 0 CHECK (num_ebikes_available >= 0),
    num_docks_available     INTEGER NOT NULL CHECK (num_docks_available >= 0),
    is_installed            BOOLEAN NOT NULL,
    is_renting              BOOLEAN NOT NULL,
    is_returning            BOOLEAN NOT NULL,
    last_reported_at        TIMESTAMPTZ,
    snapshot_hour_utc       TIMESTAMPTZ NOT NULL,
    UNIQUE (station_id, snapshot_hour_utc)
);

CREATE INDEX IF NOT EXISTS idx_silver_status_hour
    ON silver.station_status (snapshot_hour_utc DESC, station_id);

-- 3. Cleaned Open-Meteo Hourly Weather Forecast
CREATE TABLE IF NOT EXISTS silver.weather_hourly (
    id                          BIGSERIAL PRIMARY KEY,
    bronze_snapshot_id          BIGINT NOT NULL REFERENCES bronze.raw_api_snapshots(id),
    forecast_hour_utc           TIMESTAMPTZ NOT NULL UNIQUE,
    temperature_2m              DOUBLE PRECISION,
    apparent_temperature        DOUBLE PRECISION,
    precipitation_probability   INTEGER CHECK (precipitation_probability BETWEEN 0 AND 100),
    precipitation               DOUBLE PRECISION CHECK (precipitation >= 0),
    rain                        DOUBLE PRECISION CHECK (rain >= 0),
    wind_speed_10m              DOUBLE PRECISION CHECK (wind_speed_10m >= 0),
    weather_code                INTEGER,
    ingested_at                 TIMESTAMPTZ NOT NULL
);

-- 4. Cleaned NYC Permitted Events
CREATE TABLE IF NOT EXISTS silver.permitted_events (
    id                      BIGSERIAL PRIMARY KEY,
    bronze_snapshot_id      BIGINT NOT NULL REFERENCES bronze.raw_api_snapshots(id),
    event_id                TEXT NOT NULL,
    event_name              TEXT NOT NULL,
    start_date_time         TIMESTAMPTZ NOT NULL,
    end_date_time           TIMESTAMPTZ NOT NULL,
    event_agency            TEXT,
    event_type              TEXT,
    event_borough           TEXT,
    event_location          TEXT,
    street_closure_type     TEXT,
    CHECK (end_date_time >= start_date_time),
    UNIQUE (event_id, start_date_time)
);

CREATE INDEX IF NOT EXISTS idx_silver_events_window
    ON silver.permitted_events (start_date_time, end_date_time);

-- 5. Automated Quarantine Table for Schema Drift / Validation Failures
CREATE TABLE IF NOT EXISTS silver.silver_quarantine (
    id                  BIGSERIAL PRIMARY KEY,
    bronze_snapshot_id  BIGINT NOT NULL REFERENCES bronze.raw_api_snapshots(id),
    source_system       TEXT NOT NULL,
    endpoint_name       TEXT NOT NULL,
    raw_record          JSONB NOT NULL,
    error_message       TEXT NOT NULL,
    quarantined_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Enable Row Level Security (matching Bronze layer)
ALTER TABLE silver.processed_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.station_information ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.station_status ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.weather_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.permitted_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE silver.silver_quarantine ENABLE ROW LEVEL SECURITY;
