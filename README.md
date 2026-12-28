# Urban Bike-Share Longitudinal Data Warehouse & Prescriptive Analytics

An end-to-end, automated **Medallion + Kimball Star Schema** data warehouse and prescriptive decision-support pipeline built on **PostgreSQL (Supabase)**, **Python**, **Pydantic**, and **GitHub Actions**.

This project ingests three unlinked real-time urban mobility and environmental feeds—**Citi Bike GBFS**, **Open-Meteo Hourly Weather**, and **NYC Open Data Permitted Events**—resolves them across time and geography, preserves historical station state via **Slowly Changing Dimensions (SCD Type 2)**, and feeds a **Monte Carlo rebalancing simulation** and executive BI dashboard to identify station stockout and overflow risks.

---

## Architecture Overview

```text
+-------------------------------------------------------------------------+
|                        External Data Feeds (Unlinked)                   |
|  1. Citi Bike GBFS (station_information, station_status)                |
|  2. Open-Meteo Forecast API (hourly temp, precip, wind)                 |
|  3. NYC Open Data (Permitted Events: street closures, parks, parades)   |
+------------------------------------+------------------------------------+
                                     |  GitHub Actions (Daily 08:00 UTC)
                                     v
+-------------------------------------------------------------------------+
|  BRONZE LAYER (Immutable Raw Capture)                                   |
|  - bronze.raw_api_snapshots (JSONB payloads, SHA-256 hash, ingested_at) |
+------------------------------------+------------------------------------+
                                     |  src/transform_silver.py
                                     v
+-------------------------------------------------------------------------+
|  SILVER LAYER (Pydantic Validation, Cleansing & Quarantine)             |
|  - silver.station_information, silver.station_status (UTC hour-snapped) |
|  - silver.weather_hourly, silver.permitted_events                       |
|  - silver.silver_quarantine (isolates schema drift / invalid rows)      |
+------------------------------------+------------------------------------+
                                     |  src/transform_gold.py
                                     v
+-------------------------------------------------------------------------+
|  GOLD LAYER (Kimball Star Schema + SCD Type 2)                          |
|  - gold.dim_date (conformed calendar dimension)                         |
|  - gold.dim_station (SCD Type 2: surrogate_key, valid_from/to, current) |
|  - gold.fact_station_hourly_status (grain: 1 row / station / UTC hour)  |
+------------------------------------+------------------------------------+
                                     |  Prescriptive Model & BI Layer
                                     v
+-------------------------------------------------------------------------+
|  PRESCRIPTIVE ANALYTICS & EXECUTIVE BI                                  |
|  - Monte Carlo stockout/overflow simulation & sensitivity analysis      |
|  - Truck rebalancing prioritization & Tableau / Power BI dashboard      |
+-------------------------------------------------------------------------+
```

---

## Data Sources & Entity Resolution

The three source feeds share **no common primary key**, requiring temporal alignment and multi-attribute entity resolution:

| Source | Feed / Endpoint | Granularity | Resolution Strategy |
| :--- | :--- | :--- | :--- |
| **Citi Bike NYC** | GBFS `station_information` & `station_status` | ~2,200+ stations | Natural key `station_id`; timestamps snapped to UTC hour buckets (`snapshot_hour_utc`) to absorb 5–30 min GitHub Actions cron drift. |
| **Open-Meteo** | Hourly Weather API (`temperature_2m`, `precipitation`, `wind_speed_10m`) | Hourly UTC | Joined to station snapshots on aligned UTC hour bucket (`forecast_hour_utc = snapshot_hour_utc`). |
| **NYC Open Data** | Permitted Event Information | Event window + borough/street text | Resolved to stations via **borough inference** (from station lat/lon) + **normalized street/park token matching** against overlapping event windows. |

---

## Key Engineering & Modeling Decisions

### 1. Immutable Bronze & SHA-256 Deduplication
* Every raw API response is persisted untouched as `JSONB` in `bronze.raw_api_snapshots` with an ingestion timestamp and payload hash, guaranteeing full replayability if downstream parsing rules evolve.

### 2. Fail-Safe Silver Validation & Quarantine Pattern
* Incoming records are validated against strict **Pydantic `BaseModel`** schemas and PostgreSQL `CHECK` constraints (e.g., NYC bounding-box coordinates, non-negative bike/dock counts).
* Any malformed or schema-drifted record is routed to `silver.silver_quarantine` with its raw JSON payload and error message rather than crashing the daily pipeline.
* **Performance Optimization:** Refactored row-by-row `INSERT` loops into batched `psycopg` `executemany` upserts (`ON CONFLICT DO NOTHING / DO UPDATE`), cutting pipeline execution time from **12+ minutes to ~12 seconds**.

### 3. Kimball Star Schema & SCD Type 2 Integrity (Gold)
* **Strict Fact Grain:** `gold.fact_station_hourly_status` enforces a grain of **one row per station per UTC hour** via `UNIQUE (station_sk, hour_bucket)`, distinguishing **semi-additive** inventory counts (`num_bikes_available`, `num_docks_available`) from **non-additive** weather metrics (`temperature_2m`, `wind_speed_10m`).
* **Database-Enforced SCD Type 2:** `gold.dim_station` tracks changes to `station_name`, `station_capacity`, `is_renting`, `is_returning`, and `ebike_fleet_share_tier` using a **partial unique index** (`WHERE is_current = TRUE`) so a station can never have two active versions simultaneously.
* **Accurate Backfill Timestamps & Point-in-Time Joins:** `valid_from` and `valid_to` are stamped using the snapshot's actual `snapshot_hour_utc` (not `NOW()`), and fact loads resolve `station_sk` via an `AS OF` interval join (`hour_bucket >= valid_from AND (hour_bucket < valid_to OR valid_to IS NULL)`).
* **Preventing Dimension Bloat:** Fast-changing hourly `nearby_event_count` values live in the fact table rather than `dim_station`, avoiding unnecessary hourly SCD Type 2 row proliferation.
* **Query Performance:** Explicit B-tree indexes on fact foreign keys (`station_sk`, `date_key`, `hour_bucket`) support fast BI aggregation.

### 4. Prescriptive Analytics & Decision Layer
* **Monte Carlo Rebalancing Simulation:** Uses historical Gold hourly availability, weather sensitivity (temperature/precipitation), and event-overlap patterns to simulate station **stockout** (0 bikes) and **overflow** (0 docks) probabilities over forward horizons.
* **Sensitivity Analysis & Route Prioritization:** Evaluates how marginal truck rebalancing interventions reduce expected lost-ride minutes across high-risk Manhattan and Brooklyn corridors.
* **Executive BI Dashboard:** Connects to the Gold Star Schema (`dim_date`, `dim_station`, `fact_station_hourly_status`) to visualize fleet utilization, e-bike tier shifts, weather elasticity, and top rebalancing targets.

---

## Repository Structure

```text
urban-bike-analytics/
├── .github/
│   └── workflows/
│       └── ingest.yml              # Daily cron (08:00 UTC) + manual trigger
├── sql/
│   ├── 01_bronze_ddl.sql           # Bronze raw_api_snapshots schema & RLS
│   ├── 02_silver_ddl.sql           # Silver validated tables & silver_quarantine
│   └── 03_gold_ddl.sql             # Gold dim_date, SCD2 dim_station & fact table
├── src/
│   ├── ingest_bronze.py            # Fetches GBFS, Open-Meteo & NYC Events -> Bronze
│   ├── transform_silver.py         # Pydantic validation, quarantine & batch upsert
│   └── transform_gold.py           # SCD Type 2 merge, event matching & fact load
├── requirements.txt                # psycopg, pydantic, requests
└── README.md
```

---

## Setup & Execution

1. **Provision PostgreSQL (Supabase):**
   Run the DDL scripts in order in the Supabase SQL Editor:
   * `sql/01_bronze_ddl.sql`
   * `sql/02_silver_ddl.sql`
   * `sql/03_gold_ddl.sql`

2. **Configure Secrets:**
   Add `DATABASE_URL` (PostgreSQL connection string) to **GitHub → Settings → Secrets and variables → Actions**.

3. **Run Locally or via GitHub Actions:**
   ```bash
   pip install -r requirements.txt
   export DATABASE_URL="postgresql://..."
   python src/ingest_bronze.py
   python src/transform_silver.py
   python src/transform_gold.py
   ```
   Or trigger **Daily Bronze Ingestion → Run workflow** in the GitHub Actions tab.
