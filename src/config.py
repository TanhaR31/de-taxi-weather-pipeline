"""Central settings for the pipeline."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()  # reads a local .env file if present (never committed)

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

# Data quality thresholds
MAX_TRIP_DISTANCE_MILES = 100
TEMP_MIN_C = -50
TEMP_MAX_C = 50
MAX_REJECT_SHARE = 0.05       # warn if more than 5% of taxi rows are rejected in staging
RAINY_THRESHOLD_MM = 1.0      # a day counts as rainy at or above this precipitation

# Storage: a local folder by default, Azure Data Lake Storage Gen2 when AZURE_STORAGE_ACCOUNT is set
AZURE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT")
AZURE_KEY = os.getenv("AZURE_STORAGE_KEY")
AZURE_CONTAINER = os.getenv("AZURE_STORAGE_CONTAINER", "taxi-weather")
USE_AZURE = bool(AZURE_ACCOUNT)
LOCAL_DATA_DIR = Path(os.getenv("DATA_DIR", "data")).resolve()


class Loc(str):
    """A storage location (local folder or abfss:// URI). The '/' operator joins path parts."""

    def __truediv__(self, other):
        return Loc(f"{self}/{other}")


if USE_AZURE:
    BASE = Loc(f"abfss://{AZURE_CONTAINER}@{AZURE_ACCOUNT}.dfs.core.windows.net")
else:
    BASE = Loc(LOCAL_DATA_DIR.as_posix())

RAW_DIR = BASE / "raw"
STAGED_DIR = BASE / "staged"
CANDIDATE_DIR = BASE / "candidate"   # curated result before it passes validation
CURATED_DIR = BASE / "curated"