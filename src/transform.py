"""PySpark transformations. Step 2 of the pipeline: raw -> staged."""
from pyspark.sql import functions as F

import config
from common import get_logger, get_spark

log = get_logger("transform")


def p(path):
    return path.resolve().as_posix()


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


def stage_taxi(spark):
    raw = spark.read.parquet(p(config.RAW_DIR / "taxi"))
    df = raw.select(
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "fare_amount", "total_amount",
    )
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    dist = F.col("trip_distance")
    start = F.lit(config.START_DATE).cast("date")
    end_excl = F.date_add(F.lit(config.END_DATE).cast("date"), 1)

    # first matching rule wins
    reason = (
        F.when(pickup.isNull() | dropoff.isNull() | dist.isNull(), "missing_required_field")
        .when((F.to_date(pickup) < start) | (F.to_date(pickup) >= end_excl), "pickup_outside_period")
        .when(dropoff < pickup, "dropoff_before_pickup")
        .when(dist <= 0, "non_positive_distance")
        .when(dist > config.MAX_TRIP_DISTANCE_MILES, "distance_too_large")
    )
    df = df.withColumn("pickup_date", F.to_date(pickup)).withColumn("reject_reason", reason).cache()
    write_split(df, "taxi_trips")


def stage_weather(spark):
    raw = spark.read.option("multiLine", True).json(p(config.RAW_DIR / "weather"))
    d = raw.select("daily.*")
    # the JSON holds parallel arrays; explode with position to get one row per day
    rows = d.select(
        F.posexplode("time").alias("i", "date_str"),
        "temperature_2m_mean", "precipitation_sum",
    ).select(
        F.to_date("date_str").alias("date"),
        F.col("temperature_2m_mean").getItem(F.col("i")).cast("double").alias("temperature_c"),
        F.col("precipitation_sum").getItem(F.col("i")).cast("double").alias("precipitation_mm"),
    )
    reason = (
        F.when(F.col("date").isNull(), "missing_date")
        .when(F.col("temperature_c").isNull() | F.col("precipitation_mm").isNull(), "missing_value")
        .when(F.col("precipitation_mm") < 0, "negative_precipitation")
        .when(~F.col("temperature_c").between(config.TEMP_MIN_C, config.TEMP_MAX_C), "temperature_out_of_range")
    )
    write_split(rows.withColumn("reject_reason", reason).cache(), "weather_daily")


def main():
    spark = get_spark("stage")
    stage_taxi(spark)
    stage_weather(spark)
    log.info("STAGE OK")
    spark.stop()


if __name__ == "__main__":
    main()