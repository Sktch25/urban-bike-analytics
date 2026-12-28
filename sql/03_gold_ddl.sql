CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Conformed Calendar Date Dimension
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key        INTEGER PRIMARY KEY, -- YYYYMMDD
    full_date       DATE NOT NULL UNIQUE,
    year            SMALLINT NOT NULL,
    quarter         SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month           SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name      TEXT NOT NULL,
    day_of_month    SMALLINT NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    day_of_week     SMALLINT NOT NULL CHECK (day_of_week BETWEEN 1 AND 7), -- ISO: 1=Mon, 7=Sun
    day_name        TEXT NOT NULL,
    is_weekend      BOOLEAN NOT NULL
);

-- Pre-populate dim_date for 2026-2027 (idempotent)
INSERT INTO gold.dim_date (
    date_key, full_date, year, quarter, month, month_name,
    day_of_month, day_of_week, day_name, is_weekend
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER            AS date_key,
    d::DATE                                    AS full_date,
    EXTRACT(YEAR FROM d)::SMALLINT             AS year,
    EXTRACT(QUARTER FROM d)::SMALLINT          AS quarter,
    EXTRACT(MONTH FROM d)::SMALLINT            AS month,
    TRIM(TO_CHAR(d, 'Month'))                  AS month_name,
    EXTRACT(DAY FROM d)::SMALLINT              AS day_of_month,
    EXTRACT(ISODOW FROM d)::SMALLINT           AS day_of_week,
    TRIM(TO_CHAR(d, 'Day'))                    AS day_name,
    EXTRACT(ISODOW FROM d) IN (6, 7)           AS is_weekend
FROM generate_series('2026-01-01'::DATE, '2027-12-31'::DATE, '1 day'::INTERVAL) AS d
ON CONFLICT (date_key) DO NOTHING;

-- 2. Station Dimension (SCD Type 2)
CREATE TABLE IF NOT EXISTS gold.dim_station (
    surrogate_key           BIGSERIAL PRIMARY KEY,
    business_key            TEXT NOT NULL, -- Citi Bike station_id
    station_name            TEXT NOT NULL,
    lat                     DOUBLE PRECISION NOT NULL,
    lon                     DOUBLE PRECISION NOT NULL,
    region_id               TEXT,
    station_capacity        INTEGER NOT NULL CHECK (station_capacity >= 0),
    is_renting              BOOLEAN NOT NULL,
    is_returning            BOOLEAN NOT NULL,
    ebike_fleet_share_tier  TEXT NOT NULL CHECK (ebike_fleet_share_tier IN ('NONE', 'LOW', 'MEDIUM', 'HIGH', 'UNKNOWN')),
    valid_from              TIMESTAMPTZ NOT NULL,
    valid_to                TIMESTAMPTZ,
    is_current              BOOLEAN NOT NULL DEFAULT TRUE,
    CHECK (valid_to IS NULL OR valid_to > valid_from)
);

-- Enforce at most one active row per station_id
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_station_current
    ON gold.dim_station (business_key)
    WHERE is_current = TRUE;

-- Fast point-in-time (AS OF) lookups
CREATE INDEX IF NOT EXISTS idx_dim_station_pit
    ON gold.dim_station (business_key, valid_from, valid_to);

-- 3. Periodic Snapshot Fact Table (Grain: 1 row per station per UTC hour)
CREATE TABLE IF NOT EXISTS gold.fact_station_hourly_status (
    id                      BIGSERIAL PRIMARY KEY,
    station_sk              BIGINT NOT NULL REFERENCES gold.dim_station(surrogate_key),
    date_key                INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    hour_bucket             TIMESTAMPTZ NOT NULL,
    num_bikes_available     INTEGER NOT NULL CHECK (num_bikes_available >= 0),
    num_ebikes_available    INTEGER NOT NULL DEFAULT 0 CHECK (num_ebikes_available >= 0),
    num_docks_available     INTEGER NOT NULL CHECK (num_docks_available >= 0),
    num_docks_disabled      INTEGER CHECK (num_docks_disabled >= 0),
    temperature_2m          DOUBLE PRECISION,
    precipitation           DOUBLE PRECISION CHECK (precipitation >= 0),
    wind_speed_10m          DOUBLE PRECISION CHECK (wind_speed_10m >= 0),
    nearby_event_count      INTEGER NOT NULL DEFAULT 0 CHECK (nearby_event_count >= 0),
    UNIQUE (station_sk, hour_bucket)
);

-- Explicit indexes on referencing foreign keys and time keys
CREATE INDEX IF NOT EXISTS idx_fact_station_sk
    ON gold.fact_station_hourly_status (station_sk);

CREATE INDEX IF NOT EXISTS idx_fact_date_hour
    ON gold.fact_station_hourly_status (date_key, hour_bucket);

CREATE INDEX IF NOT EXISTS idx_fact_hour_bucket
    ON gold.fact_station_hourly_status (hour_bucket DESC);

-- Enable Row Level Security (matching Bronze & Silver layers)
ALTER TABLE gold.dim_date ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.dim_station ENABLE ROW LEVEL SECURITY;
ALTER TABLE gold.fact_station_hourly_status ENABLE ROW LEVEL SECURITY;
