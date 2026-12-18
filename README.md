# NYC Taxi Demand and Weather: Data Engineering Pipeline

Semester project for *Introduction to Data Engineering* (ELTE, autumn 2026).

## Goal

**Analytical question:** how do daily yellow taxi trip volumes in New York City vary with the weather?

The pipeline ingests a month of NYC taxi trips and the matching daily weather, cleans and validates both, and publishes one curated table with one row per day: trip count, average trip distance, temperature and precipitation. That table can be queried with Spark SQL to compare rainy and dry days.

## Data sources

| | Source 1: NYC TLC Yellow Taxi Trip Records | Source 2: Open-Meteo Historical Weather API |
|---|---|---|
| Format | Parquet file, one per month | JSON from a REST API |
| Period used | January 2024 (`yellow_tripdata_2024-01.parquet`, about 3 million trips, 50 MB) | 2024-01-01 to 2024-01-31, daily values |
| Fields used | `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `trip_distance` (plus passenger count and fare columns, kept in staging) | `temperature_2m_mean` (°C), `precipitation_sum` (mm) |
| Location | All yellow taxi trips in NYC | One point for the city (40.7128, -74.0060), local time zone `America/New_York` |
| Updates | Published monthly, with a delay of a few months | Archive updated daily, with a delay of a few days |

**How they are combined:** taxi trips are aggregated per pickup day, and joined to the weather on the calendar date. Both use New York local time: the taxi timestamps are local, and the weather API is asked for days in `America/New_York`.

**Limitations and privacy**
- One weather point stands in for the whole city. That's a city-level approximation, not the weather at each pickup location.
- A month of data gives 31 days, enough to show the method but too few for strong statistical conclusions.
- The taxi data contains no personal information. Locations are given as taxi zones, not addresses, and this project doesn't use them.

## Architecture

```mermaid
flowchart TB
    subgraph RAW["1 · Ingestion → raw layer"]
        direction LR
        T[NYC TLC taxi<br/>Parquet] --> I[ingest]
        W[Open-Meteo<br/>weather JSON] --> I
        I --> R[(raw/)]
    end
    subgraph STAGED["2 · Processing → staged layer"]
        direction LR
        S[stage +<br/>reject rules] --> ST[(staged/<br/>staged/rejected/)]
        ST --> V1{staged<br/>checks}
    end
    subgraph CURATED["3 · Processing → curated layer"]
        direction LR
        A[aggregate<br/>+ join by date] --> CA[(candidate/)]
        CA --> V2{curated<br/>checks}
        V2 -- pass --> P[publish] --> CU[(curated/)]
        V2 -- fail --> X[stop:<br/>curated unchanged]
        CU --> Q[Spark SQL<br/>query.py]
    end
    RAW --> STAGED --> CURATED
```

Cylinders are folders in the Azure Data Lake Storage Gen2 container `taxi-weather`. Boxes and diamonds are steps run by Python and PySpark (local mode) on one Azure VM, started with `python src/run_pipeline.py`.

| Layer | Location | Contents |
|---|---|---|
| Raw | `raw/taxi/`, `raw/weather/` | Source files exactly as downloaded |
| Staged | `staged/taxi_trips/`, `staged/weather_daily/` | Typed, filtered rows as Parquet. Rows that fail a rule go to `staged/rejected/…` with a `reject_reason` column |
| Curated | `candidate/daily_taxi_weather/` → `curated/daily_taxi_weather/` | Daily joined table as Parquet. It's written to `candidate/` first and copied to `curated/` only if all checks pass |

**Main technologies:** Python 3, PySpark 3.5.1 (local mode), Parquet, Azure Data Lake Storage Gen2 (accessed by Spark through `abfss://`), Azure Blob SDK for uploading raw files, Spark SQL, pytest.

**Why this design:** a single VM running Spark in local mode is enough for about 3 million rows and keeps costs and setup low. Using ADLS Gen2 lets Spark read and write the storage account directly. Writing to `candidate/` and publishing only after validation means a failed run never changes the curated table.

## Pipeline steps

`src/run_pipeline.py` runs the steps in order and stops at the first failure:

1. **ingest:** downloads the taxi Parquet and the weather JSON (with retries on network and server errors) and stores them unchanged in `raw/`.
2. **stage taxi:** keeps the needed columns, adds `pickup_date`, and rejects trips with missing fields, a pickup outside the period, a dropoff before pickup, or a distance ≤ 0 or > 100 miles.
3. **stage weather:** turns the API's parallel arrays into one row per day and rejects days with a missing date or value, negative precipitation, or a temperature outside −50…50 °C.
4. **validate staged:** checks the staged data (see the quality checks in [docs/data_product.md](docs/data_product.md)).
5. **build curated:** counts trips and averages their distance per day, left-joins the weather by date, adds `is_rainy`, and writes to `candidate/`.
6. **validate curated:** checks the candidate table. Any ERROR check that fails stops the pipeline here.
7. **publish:** copies the candidate to `curated/`, overwriting the previous version.

Every write uses overwrite mode, so running the pipeline again with the same input gives the same result with no duplicates.

## Azure resources

All resources were created manually in the Azure portal, in one resource group.

| Resource | Name in my setup | Settings |
|---|---|---|
| Resource group | `rg-taxi-weather-pipeline` | Region: Poland Central |
| Storage account | `sttaxiweathery1g091` | StorageV2, **Hierarchical namespace: Enabled** (ADLS Gen2) |
| Container | `taxi-weather` | Private. Must exist before the first run |
| Virtual machine | `vm-taxi-weather` | Ubuntu Server 24.04 LTS, Standard_B2as_v2 (2 vCPU, 8 GiB), SSH key login, inbound port 22 |

## Configuration

Settings are read from environment variables or a local `.env` file. Copy `.env.example` to `.env` and fill it in:

| Variable | Meaning |
|---|---|
| `AZURE_STORAGE_ACCOUNT` | Storage account name. **If empty, the pipeline uses the local `data/` folder instead of Azure.** |
| `AZURE_STORAGE_KEY` | Access key of the storage account (Storage account → Security + networking → Access keys) |
| `AZURE_STORAGE_CONTAINER` | Container name, default `taxi-weather` |
| `DATA_DIR` | Optional: local data folder when Azure isn't used, default `data` |

`.env` is listed in `.gitignore` and must never be committed.

The processing period and quality thresholds are set in `src/config.py` (`START_DATE`, `END_DATE`, `MAX_TRIP_DISTANCE_MILES`, `MAX_REJECT_SHARE`, `RAINY_THRESHOLD_MM`, and others). The period must stay within one calendar month, because the taxi data is published as one file per month.

## Setup on the VM

```bash
# 1. connect (from your own computer)
ssh -i path/to/your_key.pem azureuser@<VM public IP>

# 2. install Java (needed by Spark), Python tools and git
sudo apt update && sudo apt install -y openjdk-17-jre-headless python3-venv python3-pip git

# 3. get the code and install the Python packages
git clone https://github.com/<your-user>/de-taxi-weather-pipeline.git
cd de-taxi-weather-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 4. configure storage access
cp .env.example .env
nano .env        # fill in account name, key and container
```

The first Spark run with Azure enabled downloads the `hadoop-azure` connector from Maven, which takes about a minute. Later runs use the cached copy.

## Running the pipeline

All commands are run from the repository root with the virtual environment active.

```bash
python src/run_pipeline.py                  # full run: download sources, then process
python src/run_pipeline.py --skip-ingest    # process the raw files already in storage (good for a live demo)
python src/query.py                         # run sql/example_query.sql against the curated table
python src/query.py "SELECT * FROM daily_taxi_weather ORDER BY date LIMIT 5"
pytest -q                                   # unit tests (always run locally, never against Azure)
python src/run_pipeline.py --skip-ingest --keep-ui   # keep Spark open at the end to inspect the Spark UI on port 4040
```

A successful run ends with `PIPELINE SUCCEEDED`. Each step logs `START` and `DONE` with its duration, every quality check logs `CHECK PASS` or `CHECK FAIL`, and the staging steps log how many rows were rejected and why.

**Demonstrating a failed check:**

```bash
python src/run_pipeline.py --skip-ingest --simulate-bad-day 2024-01-15
```

This gives 2024-01-15 a precipitation of −1.0 in memory (the raw file is not changed). Staging rejects that day, the curated check `every taxi day has weather` fails, and the run ends with `PIPELINE FAILED - the curated table was not updated` and exit code 1. The published table keeps its previous contents.

## Running locally (without Azure)

Leave `AZURE_STORAGE_ACCOUNT` empty (or rename `.env`), and all layers are written under `data/` instead. The same commands as above work.

**Requirements:** Java 17 and Python 3.11 or 3.12. The project was tested with Python 3.11 on Windows and 3.12 on the Ubuntu VM. Python 3.13 did not work with PySpark 3.5 on Windows.

**Extra steps on Windows.** Spark needs Hadoop's Windows helper files to read and write local files:

1. Install Java 17 (for example Eclipse Temurin) and make sure `JAVA_HOME` is set. `java -version` should print version 17.
2. Download `winutils.exe` and `hadoop.dll` for Hadoop 3.3.x and put them in `C:\hadoop\bin`. PySpark 3.5.1 uses Hadoop 3.3.4, and the 3.3.5 build of these files works with it.
3. Set the environment variables, then open a new terminal:
   ```powershell
   [Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
   $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
   [Environment]::SetEnvironmentVariable("Path", "$userPath;C:\hadoop\bin", "User")
   ```
4. Install the **Microsoft Visual C++ 2010 SP1 Redistributable (x64)**, which `hadoop.dll` depends on. The newer 2015–2022 redistributable is not enough.
5. Create the virtual environment with Python 3.11 and activate it in every new terminal:
   ```powershell
   py -3.11 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

## Stopping and deleting the cloud resources

- **When not working:** stop the VM in the portal (VM → **Stop**). Its status becomes *Stopped (deallocated)*, and compute charges stop. The disk and the static public IP are still billed, a few dollars a month in total.
- **When the project is finished:** delete the whole resource group, which removes the VM, disk, network resources and storage account together:
  ```bash
  az group delete --name rg-taxi-weather-pipeline
  ```
  Or in the portal: Resource groups → `rg-taxi-weather-pipeline` → **Delete resource group**.

## Repository layout

```
src/
  config.py        settings: period, source URLs, thresholds, storage paths
  common.py        logging and Spark session (adds the Azure connector when configured)
  ingest.py        step 1: download sources into raw/
  storage.py       saves raw files to Azure or the local folder
  transform.py     PySpark staging, aggregation, join and publish
  validate.py      data quality checks
  run_pipeline.py  runs all steps in order
  query.py         Spark SQL against the curated table
sql/example_query.sql
tests/test_pipeline.py   unit tests for reject rules and check reporting
docs/data_product.md     description of the curated dataset
```

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| VM creation ends in *Failed* with "Allocation failed … insufficient capacity" | Azure had no free capacity for that size in the chosen zone. Delete the failed VM, then create it again with **Availability options: No infrastructure redundancy required**, or choose another size or region. |
| Spark can't read or write `abfss://` paths | The storage account needs **Hierarchical namespace enabled** (ADLS Gen2), and the container must already exist. |
| Errors about authentication against the storage account | The key in `.env` is wrong or was rotated. Copy the current key from Access keys. |
| Windows: `UnsatisfiedLinkError … NativeIO$Windows.access0` when Spark reads or writes files | `winutils.exe` and `hadoop.dll` are missing, `HADOOP_HOME` isn't set, or `hadoop.dll` can't load because the Visual C++ 2010 SP1 Redistributable (x64) is missing. See *Running locally*. |
| `ModuleNotFoundError: No module named 'pyspark'` | The virtual environment isn't active in this terminal. Run `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (Linux). |
| Tests hang on Windows with repeated `BlockManagerMasterEndpoint` errors | Restarting Spark inside one process can hang on Windows. The tests therefore use one Spark session for the whole file and ignore the Azure settings. |
| `ERROR: The process "…" not found` after Spark finishes on Windows | Harmless. Spark tries to end its Java process, which has already exited. |