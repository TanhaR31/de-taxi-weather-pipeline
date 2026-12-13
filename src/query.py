"""Run Spark SQL against the published curated table.

Usage (from the repository root):
    python src/query.py                                   # runs sql/example_query.sql
    python src/query.py "SELECT * FROM daily_taxi_weather LIMIT 5"
"""
import sys
from pathlib import Path

import config
from common import get_spark


def main():
    spark = get_spark("query")
    path = str(config.CURATED_DIR / "daily_taxi_weather")
    spark.read.parquet(path).createOrReplaceTempView("daily_taxi_weather")

    if len(sys.argv) > 1:
        sql = sys.argv[1]
    else:
        sql = (Path(__file__).resolve().parent.parent / "sql" / "example_query.sql").read_text()

    spark.sql(sql).show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()