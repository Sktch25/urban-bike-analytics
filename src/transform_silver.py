import json
import os
import sys
from datetime import datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo

import psycopg
from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator

NYC_TZ = ZoneInfo("America/New_York")


class StationInfoModel(BaseModel):
    station_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    short_name: Optional[str] = None
    lat: float = Field(ge=40.4, le=41.0)
    lon: float = Field(ge=-74.3, le=-73.6)
    capacity: int = Field(ge=0)
    region_id: Optional[str] = None


class StationStatusModel(BaseModel):
    station_id: str = Field(min_length=1)
    num_bikes_available: int = Field(ge=0)
    num_ebikes_available: int = Field(default=0, ge=0)
    num_docks_available: int = Field(ge=0)
    is_installed: bool
    is_renting: bool
    is_returning: bool
    last_reported: Optional[int] = None

    @field_validator("is_installed", "is_renting", "is_returning", mode="before")
    @classmethod
    def coerce_gbfs_bool(cls, v: object) -> bool:
        if isinstance(v, bool):
            return v
        if isinstance(v, int) and v in (0, 1):
            return bool(v)
        raise ValueError(f"Expected boolean or 0/1 integer, got {v!r}")


class WeatherHourlyModel(BaseModel):
    forecast_hour_utc: datetime
    temperature_2m: Optional[float] = None
    apparent_temperature: Optional[float] = None
    precipitation_probability: Optional[int] = Field(default=None, ge=0, le=100)
    precipitation: Optional[float] = Field(default=None, ge=0.0)
    rain: Optional[float] = Field(default=None, ge=0.0)
    wind_speed_10m: Optional[float] = Field(default=None, ge=0.0)
    weather_code: Optional[int] = None


class PermittedEventModel(BaseModel):
    event_id: str = Field(min_length=1)
    event_name: str = Field(min_length=1)
    start_date_time: datetime
    end_date_time: datetime
    event_agency: Optional[str] = None
    event_type: Optional[str] = None
    event_borough: Optional[str] = None
    event_location: Optional[str] = None
    street_closure_type: Optional[str] = None

    @field_validator("start_date_time", "end_date_time", mode="before")
    @classmethod
    def parse_nyc_timestamp(cls, v: object) -> datetime:
        if isinstance(v, datetime):
            dt = v
        elif isinstance(v, str):
            dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
        else:
            raise ValueError(f"Invalid timestamp: {v!r}")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=NYC_TZ)
        return dt.astimezone(timezone.utc)

    @model_validator(mode="after")
    def check_end_after_start(self) -> "PermittedEventModel":
        if self.end_date_time < self.start_date_time:
            raise ValueError("end_date_time must be >= start_date_time")
        return self


def snap_to_utc_hour(dt: datetime) -> datetime:
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.replace(minute=0, second=0, microsecond=0)


def quarantine_record(
    cur: psycopg.Cursor,
    snapshot_id: int,
    source_system: str,
    endpoint_name: str,
    raw_record: dict | list,
    error_message: str,
) -> None:
    cur.execute(
        """
        INSERT INTO silver.silver_quarantine (
            bronze_snapshot_id, source_system, endpoint_name, raw_record, error_message
        )
        VALUES (%s, %s, %s, %s::jsonb, %s);
        """,
        (snapshot_id, source_system, endpoint_name, json.dumps(raw_record), error_message),
    )


def process_station_information(
    cur: psycopg.Cursor, snapshot_id: int, ingested_at: datetime, payload: dict
) -> tuple[int, int]:
    stations = payload.get("data", {}).get("stations", [])
    valid_count = 0
    quarantined_count = 0

    for row in stations:
        try:
            m = StationInfoModel.model_validate(row)
            cur.execute(
                """
                INSERT INTO silver.station_information (
                    bronze_snapshot_id, station_id, name, short_name,
                    lat, lon, capacity, region_id, snapshot_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (station_id, snapshot_at) DO NOTHING;
                """,
                (
                    snapshot_id,
                    m.station_id,
                    m.name,
                    m.short_name,
                    m.lat,
                    m.lon,
                    m.capacity,
                    m.region_id,
                    ingested_at,
                ),
            )
            valid_count += 1
        except ValidationError as exc:
            quarantine_record(
                cur, snapshot_id, "citibike_gbfs", "station_information", row, str(exc)
            )
            quarantined_count += 1

    return valid_count, quarantined_count


def process_station_status(
    cur: psycopg.Cursor, snapshot_id: int, ingested_at: datetime, payload: dict
) -> tuple[int, int]:
    stations = payload.get("data", {}).get("stations", [])
    snapshot_hour = snap_to_utc_hour(ingested_at)
    valid_count = 0
    quarantined_count = 0

    for row in stations:
        try:
            m = StationStatusModel.model_validate(row)
            last_reported_at = (
                datetime.fromtimestamp(m.last_reported, tz=timezone.utc)
                if m.last_reported
                else None
            )
            cur.execute(
                """
                INSERT INTO silver.station_status (
                    bronze_snapshot_id, station_id, num_bikes_available,
                    num_ebikes_available, num_docks_available, is_installed,
                    is_renting, is_returning, last_reported_at, snapshot_hour_utc
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (station_id, snapshot_hour_utc) DO NOTHING;
                """,
                (
                    snapshot_id,
                    m.station_id,
                    m.num_bikes_available,
                    m.num_ebikes_available,
                    m.num_docks_available,
                    m.is_installed,
                    m.is_renting,
                    m.is_returning,
                    last_reported_at,
                    snapshot_hour,
                ),
            )
            valid_count += 1
        except ValidationError as exc:
            quarantine_record(
                cur, snapshot_id, "citibike_gbfs", "station_status", row, str(exc)
            )
            quarantined_count += 1

    return valid_count, quarantined_count


def process_weather_hourly(
    cur: psycopg.Cursor, snapshot_id: int, ingested_at: datetime, payload: dict
) -> tuple[int, int]:
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    valid_count = 0
    quarantined_count = 0

    for idx, time_str in enumerate(times):
        raw_row = {
            "time": time_str,
            "temperature_2m": hourly.get("temperature_2m", [None])[idx],
            "apparent_temperature": hourly.get("apparent_temperature", [None])[idx],
            "precipitation_probability": hourly.get("precipitation_probability", [None])[idx],
            "precipitation": hourly.get("precipitation", [None])[idx],
            "rain": hourly.get("rain", [None])[idx],
            "wind_speed_10m": hourly.get("wind_speed_10m", [None])[idx],
            "weather_code": hourly.get("weather_code", [None])[idx],
        }
        try:
            local_dt = datetime.fromisoformat(time_str).replace(tzinfo=NYC_TZ)
            forecast_hour_utc = local_dt.astimezone(timezone.utc)
            m = WeatherHourlyModel(
                forecast_hour_utc=forecast_hour_utc,
                temperature_2m=raw_row["temperature_2m"],
                apparent_temperature=raw_row["apparent_temperature"],
                precipitation_probability=raw_row["precipitation_probability"],
                precipitation=raw_row["precipitation"],
                rain=raw_row["rain"],
                wind_speed_10m=raw_row["wind_speed_10m"],
                weather_code=raw_row["weather_code"],
            )
            cur.execute(
                """
                INSERT INTO silver.weather_hourly (
                    bronze_snapshot_id, forecast_hour_utc, temperature_2m,
                    apparent_temperature, precipitation_probability,
                    precipitation, rain, wind_speed_10m, weather_code, ingested_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (forecast_hour_utc) DO UPDATE SET
                    bronze_snapshot_id = EXCLUDED.bronze_snapshot_id,
                    temperature_2m = EXCLUDED.temperature_2m,
                    apparent_temperature = EXCLUDED.apparent_temperature,
                    precipitation_probability = EXCLUDED.precipitation_probability,
                    precipitation = EXCLUDED.precipitation,
                    rain = EXCLUDED.rain,
                    wind_speed_10m = EXCLUDED.wind_speed_10m,
                    weather_code = EXCLUDED.weather_code,
                    ingested_at = EXCLUDED.ingested_at;
                """,
                (
                    snapshot_id,
                    m.forecast_hour_utc,
                    m.temperature_2m,
                    m.apparent_temperature,
                    m.precipitation_probability,
                    m.precipitation,
                    m.rain,
                    m.wind_speed_10m,
                    m.weather_code,
                    ingested_at,
                ),
            )
            valid_count += 1
        except (ValidationError, ValueError) as exc:
            quarantine_record(
                cur, snapshot_id, "open_meteo", "hourly_forecast_nyc", raw_row, str(exc)
            )
            quarantined_count += 1

    return valid_count, quarantined_count


def process_permitted_events(
    cur: psycopg.Cursor, snapshot_id: int, payload: list
) -> tuple[int, int]:
    valid_count = 0
    quarantined_count = 0

    for row in payload:
        try:
            m = PermittedEventModel.model_validate(row)
            cur.execute(
                """
                INSERT INTO silver.permitted_events (
                    bronze_snapshot_id, event_id, event_name, start_date_time,
                    end_date_time, event_agency, event_type, event_borough,
                    event_location, street_closure_type
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id, start_date_time) DO NOTHING;
                """,
                (
                    snapshot_id,
                    m.event_id,
                    m.event_name,
                    m.start_date_time,
                    m.end_date_time,
                    m.event_agency,
                    m.event_type,
                    m.event_borough,
                    m.event_location,
                    m.street_closure_type,
                ),
            )
            valid_count += 1
        except ValidationError as exc:
            quarantine_record(
                cur, snapshot_id, "nyc_open_data", "permitted_events", row, str(exc)
            )
            quarantined_count += 1

    return valid_count, quarantined_count


def main() -> None:
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        print("ERROR: DATABASE_URL environment variable is not set.", file=sys.stderr)
        sys.exit(1)

    total_valid = 0
    total_quarantined = 0
    snapshots_processed = 0

    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT b.id, b.source_system, b.endpoint_name, b.ingested_at, b.raw_payload
                FROM bronze.raw_api_snapshots b
                LEFT JOIN silver.processed_snapshots p
                    ON b.id = p.bronze_snapshot_id
                WHERE p.bronze_snapshot_id IS NULL
                ORDER BY b.ingested_at ASC, b.id ASC;
                """
            )
            pending = cur.fetchall()

            for snapshot_id, source_system, endpoint_name, ingested_at, raw_payload in pending:
                if endpoint_name == "station_information":
                    v, q = process_station_information(cur, snapshot_id, ingested_at, raw_payload)
                elif endpoint_name == "station_status":
                    v, q = process_station_status(cur, snapshot_id, ingested_at, raw_payload)
                elif endpoint_name == "hourly_forecast_nyc":
                    v, q = process_weather_hourly(cur, snapshot_id, ingested_at, raw_payload)
                elif endpoint_name == "permitted_events":
                    v, q = process_permitted_events(cur, snapshot_id, raw_payload)
                else:
                    v, q = 0, 0

                cur.execute(
                    "INSERT INTO silver.processed_snapshots (bronze_snapshot_id) VALUES (%s) ON CONFLICT DO NOTHING;",
                    (snapshot_id,),
                )
                conn.commit()

                total_valid += v
                total_quarantined += q
                snapshots_processed += 1
                print(
                    f"Processed snapshot {snapshot_id} ({source_system}/{endpoint_name}): "
                    f"{v} valid, {q} quarantined."
                )

    print(
        f"Silver transform complete. Snapshots processed: {snapshots_processed}, "
        f"valid rows: {total_valid}, quarantined rows: {total_quarantined}."
    )


if __name__ == "__main__":
    main()
