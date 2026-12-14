"""Shared helpers: logging and the Spark session."""
import logging
import os
import sys

from pyspark.sql import SparkSession

import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# the Azure SDK logs every HTTP request and response at INFO level; this keeps only its warnings and errors
logging.getLogger("azure").setLevel(logging.WARNING)


def get_logger(name):
    return logging.getLogger(name)


def get_spark(app_name="taxi-weather"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # silences the 'python3' warning
    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
    )
    if config.USE_AZURE:
        # lets Spark read and write abfss:// paths (downloaded on first run)
        builder = builder.config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4").config(
            f"spark.hadoop.fs.azure.account.key.{config.AZURE_ACCOUNT}.dfs.core.windows.net",
            config.AZURE_KEY,
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark