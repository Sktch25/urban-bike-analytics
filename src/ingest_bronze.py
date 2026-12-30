import hashlib
import json
import os
import sys
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import psycopg

GBFS_DISCOVERY_URL = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
NYC_EVENTS_URL = "https://data.cityofnewyork.us/resource/tvpp-9vvx.json"


def compute_hash(payload: dict | list) -> str:
    serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def get_http_session() -> requests.Session:
    retry = Retry(
        total=4,
        backoff_factor=5,  # waits 5s, 10s, 20s, 40s (or respects Retry-After)
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch_gbfs_feeds() -> list[tuple[str, str, dict]]:
    resp = requests.get(GBFS_DISCOVERY_URL, timeout=30)
    resp.raise_for_status()
    feeds = resp.json()["data"]["en"]["feeds"]
    feed_urls = {f["name"]: f["url"] for f in feeds}
    results = []
    for name in ("station_information", "station_status"):
        r = requests.get(feed_urls[name], timeout=30)
        r.raise_for_status()
        results.append(("citibike_gbfs", name, r.json()))
    return results


def fetch_open_meteo(session: requests.Session) -> tuple[str, str, dict]:
    params = {
        "latitude": 40.7128,
        "longitude": -74.0060,
        "hourly": ",".join([
            "temperature_2m",
            "apparent_temperature",
            "precipitation_probability",
            "precipitation",
            "rain",
            "wind_speed_10m",
            "weather_code",
        ]),
        "timezone": "America/New_York",
    }
    resp = session.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    return ("open_meteo", "hourly_forecast_nyc", resp.json())


def fetch_nyc_events() -> tuple[str, str, list]:
    params = {"$limit": 1000, "$order": "start_date_time DESC"}
    resp = requests.get(NYC_EVENTS_URL, params=params, timeout=30)
    resp.raise_for_status()
    return ("nyc_open_data", "permitted_events", resp.json())


def main() -> None:
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        print("ERROR: DATABASE_URL environment variable is not set.", file=sys.stderr)
        sys.exit(1)

    session = get_http_session()
    snapshots = []
    snapshots.extend(fetch_gbfs_feeds())

    try:
        snapshots.append(fetch_open_meteo(session))
    except requests.RequestException as e:
        print(f"WARNING: Open-Meteo skipped due to request error: {e}", file=sys.stderr)

    snapshots.append(fetch_nyc_events())

    insert_sql = """
        INSERT INTO bronze.raw_api_snapshots (source_system, endpoint_name, payload_hash, raw_payload)
        VALUES (%s, %s, %s, %s::jsonb)
        ON CONFLICT (payload_hash) DO NOTHING;
    """

    inserted_count = 0
    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            for source_system, endpoint_name, payload in snapshots:
                payload_hash = compute_hash(payload)
                cur.execute(
                    insert_sql,
                    (source_system, endpoint_name, payload_hash, json.dumps(payload)),
                )
                inserted_count += cur.rowcount
        conn.commit()

    print(f"Ingestion complete. Fetched {len(snapshots)} feeds; inserted {inserted_count} new snapshots.")


if __name__ == "__main__":
    main()