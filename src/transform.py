"""PySpark transformations. Step 2 of the pipeline: raw -> staged."""
from pyspark.sql import functions as F

import config
from common import get_logger, get_spark

log = get_logger("transform")


def p(path):
    return str(path)


def write_split(df, name):
    """Rows without a reject_reason go to staged/, the rest to staged/rejected/."""
    good = df.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    bad = df.filter(F.col("reject_reason").isNotNull())
    # overwrite -> rerunning gives the same result, never duplicates
    good.write.mode("overwrite").parquet(p(config.STAGED_DIR / name))
    bad.write.mode("overwrite").parquet(p(config.STAGED_DIR / "rejected" / name))
    n_total, n_bad = df.count(), bad.count()
    log.info("STAGED %s: %d rows kept, %d rejected", name, n_total - n_bad, n_bad)
    if n_bad:
        for row in bad.groupBy("reject_reason").count().collect():
            log.warning("  rejected %s: %d rows (%s)", name, row["count"], row["reject_reason"])


def taxi_reject_reason():
    """Reject rule for taxi rows. First matching rule wins; NULL means the row is valid."""
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    dist = F.col("trip_distance")
    start = F.lit(config.START_DATE).cast("date")
    end_excl = F.date_add(F.lit(config.END_DATE).cast("date"), 1)
    return (
        F.when(pickup.isNull() | dropoff.isNull() | dist.isNull(), "missing_required_field")
        .when((F.to_date(pickup) < start) | (F.to_date(pickup) >= end_excl), "pickup_outside_period")
        .when(dropoff < pickup, "dropoff_before_pickup")
        .when(dist <= 0, "non_positive_distance")
        .when(dist > config.MAX_TRIP_DISTANCE_MILES, "distance_too_large")
    )


def stage_taxi(spark):
    raw = spark.read.parquet(p(config.RAW_DIR / config.TAXI_RAW_NAME))
    df = raw.select(
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "fare_amount", "total_amount",
    )
    df = (
        df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("reject_reason", taxi_reject_reason())
        .cache()
    )
    write_split(df, "taxi_trips")


def weather_reject_reason():
    return (
        F.when(F.col("date").isNull(), "missing_date")
        .when(F.col("temperature_c").isNull() | F.col("precipitation_mm").isNull(), "missing_value")
        .when(F.col("precipitation_mm") < 0, "negative_precipitation")
        .when(~F.col("temperature_c").between(config.TEMP_MIN_C, config.TEMP_MAX_C), "temperature_out_of_range")
    )


def stage_weather(spark, simulate_bad_day=None):
    """simulate_bad_day: a date string such as "2024-01-15". For demonstrating the quality checks only:
    that day's precipitation is replaced with -1.0 in memory (the raw file is not changed)."""
    raw = spark.read.option("multiLine", True).json(p(config.RAW_DIR / config.WEATHER_RAW_NAME))
    d = raw.select("daily.*")
    # the JSON holds parallel arrays; explode with position to get one row per day
    rows = d.select(
        F.posexplode("time").alias("i", "date_str"),
        "temperature_2m_mean", "precipitation_sum",
    ).select(
        F.to_date("date_str").alias("date"),
        # "+ 0.0" turns -0.0 (from rounding a small negative value) into 0.0
        (F.col("temperature_2m_mean")[F.col("i")].cast("double") + F.lit(0.0)).alias("temperature_c"),
        F.col("precipitation_sum")[F.col("i")].cast("double").alias("precipitation_mm"),
    )
    if simulate_bad_day:
        log.warning("SIMULATION: setting precipitation on %s to -1.0 to demonstrate the quality checks", simulate_bad_day)
        rows = rows.withColumn(
            "precipitation_mm",
            F.when(F.col("date") == F.lit(simulate_bad_day).cast("date"), F.lit(-1.0)).otherwise(F.col("precipitation_mm")),
        )
    write_split(rows.withColumn("reject_reason", weather_reject_reason()).cache(), "weather_daily")


def build_curated(spark):
    """Aggregate taxi trips per day and join the daily weather."""
    taxi = spark.read.parquet(p(config.STAGED_DIR / "taxi_trips"))
    weather = spark.read.parquet(p(config.STAGED_DIR / "weather_daily")).withColumnRenamed("date", "weather_date")

    daily = taxi.groupBy("pickup_date").agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("trip_distance"), 2).alias("avg_trip_distance_miles"),
    )

    # LEFT join: a taxi day without weather stays visible (with NULLs) so validation can catch it
    curated = (
        daily.join(weather, daily["pickup_date"] == weather["weather_date"], "left")
        .select(
            F.col("pickup_date").alias("date"),
            "trip_count",
            "avg_trip_distance_miles",
            "temperature_c",
            "precipitation_mm",
            (F.col("precipitation_mm") >= config.RAINY_THRESHOLD_MM).alias("is_rainy"),
        )
        .orderBy("date")
    )

    curated.write.mode("overwrite").parquet(p(config.CANDIDATE_DIR / "daily_taxi_weather"))
    n = curated.count()
    no_weather = curated.filter(F.col("precipitation_mm").isNull()).count()
    log.info("CURATED CANDIDATE: %d days written, %d without weather", n, no_weather)
    curated.show(5, truncate=False)


def publish_curated(spark):
    """Copy the validated candidate into the curated layer (overwrite = safe to rerun)."""
    df = spark.read.parquet(p(config.CANDIDATE_DIR / "daily_taxi_weather"))
    target = config.CURATED_DIR / "daily_taxi_weather"
    df.write.mode("overwrite").parquet(p(target))
    log.info("PUBLISHED %d rows to %s", df.count(), target)