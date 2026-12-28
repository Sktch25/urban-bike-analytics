import os
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import Optional

import psycopg


def classify_ebike_tier(num_bikes: int, num_ebikes: int) -> str:
    if num_bikes <= 0:
        return "UNKNOWN"
    if num_ebikes <= 0:
        return "NONE"
    share = num_ebikes / num_bikes
    if share < 0.25:
        return "LOW"
    if share < 0.60:
        return "MEDIUM"
    return "HIGH"


def infer_borough(lat: float, lon: float) -> str:
    """Approximate NYC borough from station coordinates for event matching."""
    if lat >= 40.790 and lon >= -73.935:
        return "BRONX"
    if lat < 40.650 and lon < -74.050:
        return "STATEN ISLAND"
    if lon >= -73.885 and lat >= 40.680:
        return "QUEENS"
    if lat < 40.700 and lon >= -74.040:
        return "BROOKLYN"
    return "MANHATTAN"


def extract_station_tokens(station_name: str) -> list[str]:
    """Split a Citi Bike station name (e.g. 'Broadway & W 42 St') into normalized street/park tokens."""
    parts = re.split(r"\s*(?:&|/|@|-)\s*", station_name.lower())
    tokens = []
    for part in parts:
        cleaned = re.sub(r"[^a-z0-9\s]", " ", part).strip()
        cleaned = re.sub(r"\s+", " ", cleaned)
        if len(cleaned) >= 4:
            tokens.append(cleaned)
    return tokens


def ensure_dim_date(cur: psycopg.Cursor, dt: datetime) -> int:
    d = dt.astimezone(timezone.utc).date()
    date_key = int(d.strftime("%Y%m%d"))
    cur.execute(
        """
        INSERT INTO gold.dim_date (
            date_key, full_date, year, quarter, month, month_name,
            day_of_month, day_of_week, day_name, is_weekend
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (date_key) DO NOTHING;
        """,
        (
            date_key,
            d,
            d.year,
            (d.month - 1) // 3 + 1,
            d.month,
            d.strftime("%B"),
            d.day,
            d.isoweekday(),
            d.strftime("%A"),
            d.isoweekday() in (6, 7),
        ),
    )
    return date_key


def sync_dim_station_for_hour(
    cur: psycopg.Cursor,
    hour_bucket: datetime,
    station_rows: list[dict],
) -> tuple[int, int]:
    """
    Apply SCD Type 2 updates to gold.dim_station using the snapshot's actual timestamp.
    Returns (inserted_count, closed_count).
    """
    cur.execute(
        """
        SELECT surrogate_key, business_key, station_name, station_capacity,
               is_renting, is_returning, ebike_fleet_share_tier, valid_from
        FROM gold.dim_station
        WHERE is_current = TRUE;
        """
    )
    current_map = {
        row[1]: {
            "surrogate_key": row[0],
            "station_name": row[2],
            "station_capacity": row[3],
            "is_renting": row[4],
            "is_returning": row[5],
            "ebike_fleet_share_tier": row[6],
            "valid_from": row[7],
        }
        for row in cur.fetchall()
    }

    to_close: list[tuple] = []
    to_insert: list[tuple] = []

    for st in station_rows:
        bid = st["station_id"]
        eff_ts = st["effective_ts"]
        new_attrs = (
            st["station_name"],
            st["capacity"],
            st["is_renting"],
            st["is_returning"],
            st["ebike_tier"],
        )

        existing = current_map.get(bid)
        if existing is None:
            to_insert.append((
                bid,
                st["station_name"],
                st["lat"],
                st["lon"],
                st["region_id"],
                st["capacity"],
                st["is_renting"],
                st["is_returning"],
                st["ebike_tier"],
                eff_ts,
                None,
                True,
            ))
            continue

        old_attrs = (
            existing["station_name"],
            existing["station_capacity"],
            existing["is_renting"],
            existing["is_returning"],
            existing["ebike_fleet_share_tier"],
        )

        # Only create a new SCD Type 2 version when attributes changed and timestamp advances
        if new_attrs != old_attrs and eff_ts > existing["valid_from"]:
            to_close.append((eff_ts, existing["surrogate_key"]))
            to_insert.append((
                bid,
                st["station_name"],
                st["lat"],
                st["lon"],
                st["region_id"],
                st["capacity"],
                st["is_renting"],
                st["is_returning"],
                st["ebike_tier"],
                eff_ts,
                None,
                True,
            ))

    if to_close:
        cur.executemany(
            """
            UPDATE gold.dim_station
            SET valid_to = %s, is_current = FALSE
            WHERE surrogate_key = %s;
            """,
            to_close,
        )

    if to_insert:
        cur.executemany(
            """
            INSERT INTO gold.dim_station (
                business_key, station_name, lat, lon, region_id,
                station_capacity, is_renting, is_returning,
                ebike_fleet_share_tier, valid_from, valid_to, is_current
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
            """,
            to_insert,
        )

    return len(to_insert), len(to_close)


def count_nearby_events(
    station_borough: str,
    station_tokens: list[str],
    active_events: list[tuple[str, str]],
) -> int:
    """Match NYC Permitted Events by borough + street/park token overlap."""
    if not station_tokens or not active_events:
        return 0
    matches = 0
    for ev_borough, ev_text in active_events:
        if ev_borough and ev_borough != station_borough:
            continue
        if any(tok in ev_text for tok in station_tokens):
            matches += 1
    return matches


def process_hour(cur: psycopg.Cursor, hour_bucket: datetime) -> tuple[int, int, int]:
    """Build SCD Type 2 station versions and upsert hourly fact rows for one UTC hour."""
    date_key = ensure_dim_date(cur, hour_bucket)

    # Pull station status + latest station_information snapshot at or before this hour
    cur.execute(
        """
        SELECT
            s.station_id,
            s.num_bikes_available,
            s.num_ebikes_available,
            s.num_docks_available,
            s.is_renting,
            s.is_returning,
            COALESCE(info_before.name, info_any.name, s.station_id) AS station_name,
            COALESCE(info_before.lat, info_any.lat, 40.7128)        AS lat,
            COALESCE(info_before.lon, info_any.lon, -74.0060)       AS lon,
            COALESCE(info_before.region_id, info_any.region_id)     AS region_id,
            COALESCE(info_before.capacity, info_any.capacity,
                     s.num_bikes_available + s.num_docks_available) AS capacity,
            COALESCE(info_before.snapshot_at, %s)                   AS info_ts
        FROM silver.station_status s
        LEFT JOIN LATERAL (
            SELECT name, lat, lon, region_id, capacity, snapshot_at
            FROM silver.station_information i
            WHERE i.station_id = s.station_id
              AND i.snapshot_at <= %s + INTERVAL '1 hour'
            ORDER BY i.snapshot_at DESC
            LIMIT 1
        ) info_before ON TRUE
        LEFT JOIN LATERAL (
            SELECT name, lat, lon, region_id, capacity
            FROM silver.station_information i
            WHERE i.station_id = s.station_id
            ORDER BY i.snapshot_at ASC
            LIMIT 1
        ) info_any ON info_before.name IS NULL
        WHERE s.snapshot_hour_utc = %s;
        """,
        (hour_bucket, hour_bucket, hour_bucket),
    )
    raw_stations = cur.fetchall()
    if not raw_stations:
        return 0, 0, 0

    station_rows = []
    for r in raw_stations:
        (
            station_id,
            num_bikes,
            num_ebikes,
            num_docks,
            is_renting,
            is_returning,
            station_name,
            lat,
            lon,
            region_id,
            capacity,
            info_ts,
        ) = r
        station_rows.append({
            "station_id": station_id,
            "num_bikes": num_bikes,
            "num_ebikes": num_ebikes,
            "num_docks": num_docks,
            "is_renting": is_renting,
            "is_returning": is_returning,
            "station_name": station_name,
            "lat": lat,
            "lon": lon,
            "region_id": region_id,
            "capacity": capacity,
            "ebike_tier": classify_ebike_tier(num_bikes, num_ebikes),
            "effective_ts": hour_bucket,
        })

    inserted_dim, closed_dim = sync_dim_station_for_hour(cur, hour_bucket, station_rows)

    # Fetch weather for this hour (nullable if missing)
    cur.execute(
        """
        SELECT temperature_2m, precipitation, wind_speed_10m
        FROM silver.weather_hourly
        WHERE forecast_hour_utc = %s
        LIMIT 1;
        """,
        (hour_bucket,),
    )
    weather = cur.fetchone()
    temp_2m, precip, wind_10m = weather if weather else (None, None, None)

    # Fetch active NYC Permitted Events overlapping this UTC hour
    hour_end = hour_bucket + timedelta(hours=1)
    cur.execute(
        """
        SELECT
            UPPER(COALESCE(event_borough, '')),
            LOWER(COALESCE(event_location, '') || ' ' || COALESCE(event_name, ''))
        FROM silver.permitted_events
        WHERE start_date_time <= %s
          AND end_date_time >= %s;
        """,
        (hour_end, hour_bucket),
    )
    active_events = cur.fetchall()

    # Point-in-time (AS OF) lookup for station_sk
    cur.execute(
        """
        SELECT business_key, surrogate_key
        FROM gold.dim_station
        WHERE valid_from <= %s
          AND (valid_to > %s OR valid_to IS NULL);
        """,
        (hour_bucket, hour_bucket),
    )
    pit_sk_map = dict(cur.fetchall())

    fact_rows = []
    for st in station_rows:
        station_sk: Optional[int] = pit_sk_map.get(st["station_id"])
        if station_sk is None:
            continue

        borough = infer_borough(st["lat"], st["lon"])
        tokens = extract_station_tokens(st["station_name"])
        event_count = count_nearby_events(borough, tokens, active_events)

        fact_rows.append((
            station_sk,
            date_key,
            hour_bucket,
            st["num_bikes"],
            st["num_ebikes"],
            st["num_docks"],
            None,  # num_docks_disabled (optional GBFS field, NULL when not captured)
            temp_2m,
            precip,
            wind_10m,
            event_count,
        ))

    if fact_rows:
        cur.executemany(
            """
            INSERT INTO gold.fact_station_hourly_status (
                station_sk, date_key, hour_bucket,
                num_bikes_available, num_ebikes_available, num_docks_available,
                num_docks_disabled, temperature_2m, precipitation, wind_speed_10m,
                nearby_event_count
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (station_sk, hour_bucket) DO UPDATE SET
                num_bikes_available  = EXCLUDED.num_bikes_available,
                num_ebikes_available = EXCLUDED.num_ebikes_available,
                num_docks_available  = EXCLUDED.num_docks_available,
                num_docks_disabled   = EXCLUDED.num_docks_disabled,
                temperature_2m       = EXCLUDED.temperature_2m,
                precipitation        = EXCLUDED.precipitation,
                wind_speed_10m       = EXCLUDED.wind_speed_10m,
                nearby_event_count   = EXCLUDED.nearby_event_count;
            """,
            fact_rows,
        )

    return inserted_dim, closed_dim, len(fact_rows)


def main() -> None:
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        print("ERROR: DATABASE_URL environment variable is not set.", file=sys.stderr)
        sys.exit(1)

    total_dim_inserted = 0
    total_dim_closed = 0
    total_facts = 0

    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            # Find UTC hours in Silver that are not yet in Gold (plus always refresh the latest hour)
            cur.execute(
                """
                SELECT DISTINCT s.snapshot_hour_utc
                FROM silver.station_status s
                LEFT JOIN (
                    SELECT DISTINCT hour_bucket
                    FROM gold.fact_station_hourly_status
                ) g ON s.snapshot_hour_utc = g.hour_bucket
                WHERE g.hour_bucket IS NULL
                ORDER BY s.snapshot_hour_utc ASC;
                """
            )
            pending_hours = [row[0] for row in cur.fetchall()]

            for hour_bucket in pending_hours:
                ins, cls, fct = process_hour(cur, hour_bucket)
                conn.commit()
                total_dim_inserted += ins
                total_dim_closed += cls
                total_facts += fct
                print(
                    f"Processed Gold hour {hour_bucket.isoformat()}: "
                    f"{ins} dim inserted, {cls} dim closed, {fct} fact rows upserted."
                )

    print(
        f"Gold transform complete. Hours processed: {len(pending_hours)}, "
        f"dim_station inserted: {total_dim_inserted}, closed: {total_dim_closed}, "
        f"fact rows upserted: {total_facts}."
    )


if __name__ == "__main__":
    main()
