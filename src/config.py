"""Central settings for the pipeline."""
import os
from pathlib import Path

# Period to process
START_DATE = "2024-01-01"
END_DATE = "2024-01-31"

# Source 1: NYC TLC yellow taxi trips (Parquet)
TAXI_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"

# Source 2: Open-Meteo historical weather (JSON), one point for NYC
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
LATITUDE = 40.7128
LONGITUDE = -74.0060
TIMEZONE = "America/New_York"  # taxi timestamps are NYC local time

# Storage layout (local for now)
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
RAW_DIR = DATA_DIR / "raw"
STAGED_DIR = DATA_DIR / "staged"
CURATED_DIR = DATA_DIR / "curated"

# Data quality thresholds
MAX_TRIP_DISTANCE_MILES = 100
TEMP_MIN_C = -50
TEMP_MAX_C = 50

RAINY_THRESHOLD_MM = 1.0  # a day counts as rainy at or above this precipitations
CANDIDATE_DIR = DATA_DIR / "candidate"  # curated result before it passes validation
MAX_REJECT_SHARE = 0.05  # warn if more than 5% of taxi rows are rejected in staging