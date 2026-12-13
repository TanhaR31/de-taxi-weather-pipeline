"""Step 1: download both sources and save them, unchanged, in the raw layer."""
import logging
import tempfile
import time
from pathlib import Path

import requests

import config
import storage

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest")

MAX_RETRIES = 3


def fetch(url, params=None, stream=False):
    """GET with retries on network errors and 5xx. Stops at once on 4xx."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, stream=stream, timeout=120)
            if resp.status_code < 400:
                return resp
            if resp.status_code < 500:
                resp.raise_for_status()  # 4xx: our request is wrong, do not retry
            log.warning("Server error %s (attempt %d/%d)", resp.status_code, attempt, MAX_RETRIES)
        except (requests.ConnectionError, requests.Timeout) as exc:
            log.warning("Network error: %s (attempt %d/%d)", exc, attempt, MAX_RETRIES)
        time.sleep(2 * attempt)
    raise RuntimeError(f"Download failed after {MAX_RETRIES} attempts: {url}")


def ingest_taxi():
    log.info("Downloading taxi data...")
    resp = fetch(config.TAXI_URL, stream=True)
    with tempfile.TemporaryDirectory() as tmp:
        tmp_file = Path(tmp) / "taxi.parquet"
        with open(tmp_file, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
        size_mb = tmp_file.stat().st_size / 1e6
        dest = storage.save_raw(tmp_file, "taxi/yellow_tripdata_2024-01.parquet")
    log.info("Taxi data saved: %s (%.1f MB)", dest, size_mb)


def ingest_weather():
    params = {
        "latitude": config.LATITUDE,
        "longitude": config.LONGITUDE,
        "start_date": config.START_DATE,
        "end_date": config.END_DATE,
        "daily": "temperature_2m_mean,precipitation_sum",
        "timezone": config.TIMEZONE,
    }
    log.info("Downloading weather data...")
    resp = fetch(config.WEATHER_URL, params=params)
    with tempfile.TemporaryDirectory() as tmp:
        tmp_file = Path(tmp) / "weather.json"
        tmp_file.write_bytes(resp.content)  # saved exactly as received
        dest = storage.save_raw(tmp_file, f"weather/open_meteo_{config.START_DATE}_{config.END_DATE}.json")
    log.info("Weather data saved: %s", dest)


def main():
    ingest_taxi()
    ingest_weather()
    log.info("INGEST OK")


if __name__ == "__main__":
    main()