"""Data quality checks. A failed ERROR check stops the pipeline; WARNING only logs."""
from datetime import date

from pyspark.sql import functions as F

import config
from common import get_logger

log = get_logger("validate")


class ValidationError(Exception):
    pass


def p(path):
    return path.resolve().as_posix()


def check(name, severity, ok, detail=""):
    return {"name": name, "severity": severity, "ok": bool(ok), "detail": detail}


def report(stage, results):
    errors = 0
    for r in results:
        msg = f"{r['name']} {r['detail']}".strip()
        if r["ok"]:
            log.info("CHECK PASS [%s] %s", r["severity"], msg)
        elif r["severity"] == "WARNING":
            log.warning("CHECK FAIL [WARNING] %s", msg)
        else:
            log.error("CHECK FAIL [ERROR] %s", msg)
            errors += 1
    if errors:
        raise ValidationError(f"{stage}: {errors} ERROR check(s) failed")
    log.info("VALIDATION OK: %s", stage)


def validate_staged(spark):
    taxi = spark.read.parquet(p(config.STAGED_DIR / "taxi_trips"))
    rejected = spark.read.parquet(p(config.STAGED_DIR / "rejected" / "taxi_trips"))
    weather = spark.read.parquet(p(config.STAGED_DIR / "weather_daily"))

    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    dist = F.col("trip_distance")
    t = taxi.agg(
        F.count("*").alias("n"),
        F.sum(F.when(pickup.isNull() | dropoff.isNull() | dist.isNull(), 1).otherwise(0)).alias("nulls"),
        F.sum(F.when((dist <= 0) | (dist > config.MAX_TRIP_DISTANCE_MILES), 1).otherwise(0)).alias("bad_distance"),
    ).first()
    n_rejected = rejected.count()
    total = t["n"] + n_rejected
    share = n_rejected / total if total else 1.0
    w = weather.agg(
        F.count("*").alias("n"),
        F.countDistinct("date").alias("distinct_dates"),
        F.sum(F.when(F.col("precipitation_mm") < 0, 1).otherwise(0)).alias("neg_precip"),
    ).first()

    nulls, bad_distance, neg_precip = t["nulls"] or 0, t["bad_distance"] or 0, w["neg_precip"] or 0
    report("staged", [
        check("staged taxi is not empty", "ERROR", t["n"] > 0, f"({t['n']} rows)"),
        check("staged taxi required fields not null", "ERROR", nulls == 0, f"({nulls} violations)"),
        check(f"staged taxi trip_distance in (0, {config.MAX_TRIP_DISTANCE_MILES}]", "ERROR",
              bad_distance == 0, f"({bad_distance} violations)"),
        check("rejected taxi share below limit", "WARNING", share <= config.MAX_REJECT_SHARE,
              f"({share:.1%} rejected, limit {config.MAX_REJECT_SHARE:.0%})"),
        check("staged weather dates unique", "ERROR", w["n"] == w["distinct_dates"],
              f"({w['n']} rows, {w['distinct_dates']} distinct dates)"),
        check("staged weather precipitation >= 0", "ERROR", neg_precip == 0, f"({neg_precip} violations)"),
    ])


def validate_curated(spark):
    c = spark.read.parquet(p(config.CANDIDATE_DIR / "daily_taxi_weather"))
    staged_rows = spark.read.parquet(p(config.STAGED_DIR / "taxi_trips")).count()
    expected_days = (date.fromisoformat(config.END_DATE) - date.fromisoformat(config.START_DATE)).days + 1

    required = ["date", "trip_count", "avg_trip_distance_miles", "temperature_c", "precipitation_mm"]
    any_null = F.lit(False)
    for col in required:
        any_null = any_null | F.col(col).isNull()

    s = c.agg(
        F.count("*").alias("n"),
        F.countDistinct("date").alias("distinct_dates"),
        F.sum(F.when(any_null, 1).otherwise(0)).alias("nulls"),
        F.sum(F.when(F.col("trip_count") <= 0, 1).otherwise(0)).alias("bad_count"),
        F.sum(F.when(F.col("precipitation_mm") < 0, 1).otherwise(0)).alias("neg_precip"),
        F.sum("trip_count").alias("total_trips"),
    ).first()

    nulls, bad_count, neg_precip = s["nulls"] or 0, s["bad_count"] or 0, s["neg_precip"] or 0
    report("curated", [
        check("curated covers every day of the period", "ERROR", s["n"] == expected_days,
              f"({s['n']} of {expected_days} days)"),
        check("curated dates unique", "ERROR", s["n"] == s["distinct_dates"],
              f"({s['n']} rows, {s['distinct_dates']} distinct dates)"),
        check("every taxi day has weather (join check, no NULLs)", "ERROR", nulls == 0,
              f"({nulls} rows with NULLs)"),
        check("trip_count > 0", "ERROR", bad_count == 0, f"({bad_count} violations)"),
        check("precipitation_mm >= 0", "ERROR", neg_precip == 0, f"({neg_precip} violations)"),
        check("sum of daily trip_count equals staged trips", "ERROR", s["total_trips"] == staged_rows,
              f"({s['total_trips']} vs {staged_rows})"),
    ])