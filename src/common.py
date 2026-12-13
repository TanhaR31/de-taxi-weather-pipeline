"""Shared helpers: logging and the Spark session."""
import logging
import os
import sys

from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def get_logger(name):
    return logging.getLogger(name)


def get_spark(app_name="taxi-weather"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # silences the 'python3' warning
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark