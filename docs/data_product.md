# Data Product: `daily_taxi_weather`

## Description

One row per calendar day, combining NYC yellow taxi activity with the weather on that day. It answers the question *how do daily taxi trip volumes vary with weather conditions?*, for example by comparing rainy and dry days.

- **Location:** `curated/daily_taxi_weather/` in the `taxi-weather` container (Parquet), or `data/curated/daily_taxi_weather/` when running locally
- **Grain:** one row per date (New York local time)
- **Current content:** 2024-01-01 to 2024-01-31, 31 rows, built from 2,904,120 valid taxi trips
- **Produced by:** `src/run_pipeline.py`. It is published only after every curated quality check passes.

## Schema

| Column | Type | Meaning |
|---|---|---|
| `date` | date | Calendar day in New York local time. Unique key. |
| `trip_count` | long | Number of valid yellow taxi trips that **started** on this day |
| `avg_trip_distance_miles` | double | Average recorded trip distance of those trips, in miles, rounded to 2 decimals |
| `temperature_c` | double | Daily mean air temperature at 2 m, in °C (Open-Meteo `temperature_2m_mean`) |
| `precipitation_mm` | double | Total precipitation for the day, in mm (Open-Meteo `precipitation_sum`) |
| `is_rainy` | boolean | `true` if `precipitation_mm` ≥ 1.0 (threshold `RAINY_THRESHOLD_MM` in `src/config.py`) |

**Notes**
- A trip belongs to the day of its pickup time, even if it ends after midnight.
- "Valid" means the trip passed the staging rules below. Rejected trips (about 2% in January 2024, almost all with a distance of 0) are not counted, but they're kept in `staged/rejected/taxi_trips/` with a `reject_reason`.
- Weather is taken at one point in Manhattan and applied to the whole city.

## Update frequency

The table is rebuilt in batch for one month at a time, by running the pipeline with `START_DATE` and `END_DATE` set in `src/config.py`. Each run overwrites the table, so rerunning a month never creates duplicates. There's no automatic schedule. A monthly run would fit the sources: the taxi data is published once a month, and the weather archive is complete a few days after each date.

## Quality checks

**Staging rules.** Rows that fail one of these rules are moved to `staged/rejected/` with the reason:

| Data | Rule | Reject reason |
|---|---|---|
| Taxi | Pickup time, dropoff time and distance are present | `missing_required_field` |
| Taxi | Pickup date is inside the processing period | `pickup_outside_period` |
| Taxi | Dropoff is not before pickup | `dropoff_before_pickup` |
| Taxi | Distance > 0 | `non_positive_distance` |
| Taxi | Distance ≤ 100 miles | `distance_too_large` |
| Weather | Date is present | `missing_date` |
| Weather | Temperature and precipitation are present | `missing_value` |
| Weather | Precipitation ≥ 0 | `negative_precipitation` |
| Weather | Temperature between −50 and 50 °C | `temperature_out_of_range` |

**Checks on the staged data:**

| Check | Severity |
|---|---|
| Staged taxi data is not empty | ERROR |
| No nulls in required taxi fields | ERROR |
| All taxi distances in (0, 100] | ERROR |
| Share of rejected taxi rows ≤ 5% | WARNING |
| Weather dates are unique | ERROR |
| Precipitation ≥ 0 | ERROR |

**Checks on the curated candidate, before publishing:**

| Check | Severity |
|---|---|
| Exactly one row for every day of the period | ERROR |
| Dates are unique | ERROR |
| No nulls in any column. Every taxi day found matching weather in the join. | ERROR |
| `trip_count` > 0 | ERROR |
| `precipitation_mm` ≥ 0 | ERROR |
| Sum of `trip_count` equals the number of staged taxi trips (nothing lost or duplicated in the aggregation) | ERROR |

A failed ERROR check stops the pipeline and leaves the published table unchanged. A failed WARNING is only logged. To see a failure, run `python src/run_pipeline.py --skip-ingest --simulate-bad-day 2024-01-15`.

## Example queries

Run with `python src/query.py "<SQL>"`. The table is registered as `daily_taxi_weather`.

**Rainy versus dry days** (`sql/example_query.sql`):

```sql
SELECT
  is_rainy,
  COUNT(*) AS days,
  ROUND(AVG(trip_count)) AS avg_daily_trips,
  ROUND(AVG(avg_trip_distance_miles), 2) AS avg_trip_distance_miles,
  ROUND(AVG(temperature_c), 1) AS avg_temperature_c
FROM daily_taxi_weather
GROUP BY is_rainy
ORDER BY is_rainy
```

Result for January 2024:

| is_rainy | days | avg_daily_trips | avg_trip_distance_miles | avg_temperature_c |
|---|---|---|---|---|
| false | 17 | 93439 | 3.38 | -0.1 |
| true | 14 | 93976 | 3.27 | 2.9 |

In January 2024, rainy days had almost the same number of trips as dry days, with slightly shorter average trips.

**Wettest days:**

```sql
SELECT date, trip_count, precipitation_mm, temperature_c
FROM daily_taxi_weather
ORDER BY precipitation_mm DESC
LIMIT 3
```
