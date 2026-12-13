"""Step 1: download both sources into the raw layer, unchanged."""
import logging
import time

import requests

import config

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
    target = config.RAW_DIR / "taxi" / "yellow_tripdata_2024-01.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    log.info("Downloading taxi data...")
    resp = fetch(config.TAXI_URL, stream=True)
    tmp = target.with_suffix(".tmp")
    with open(tmp, "wb") as f:
        for chunk in resp.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
    tmp.replace(target)  # same name every run -> rerun overwrites, never duplicates
    log.info("Taxi data saved: %s (%.1f MB)", target, target.stat().st_size / 1e6)


def ingest_weather():
    target = config.RAW_DIR / "weather" / f"open_meteo_{config.START_DATE}_{config.END_DATE}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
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
    target.write_bytes(resp.content)  # saved exactly as received
    log.info("Weather data saved: %s", target)


def main():
    ingest_taxi()
    ingest_weather()
    log.info("INGEST OK")


if __name__ == "__main__":
    main()