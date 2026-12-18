"""Runs the whole pipeline in order. Stops at the first failure.

Usage:
    python src/run_pipeline.py                 # download + process
    python src/run_pipeline.py --skip-ingest   # reuse the raw files already in the raw layer
    python src/run_pipeline.py --skip-ingest --simulate-bad-day 2024-01-15
                                               # demo: corrupt one weather day -> checks fail, nothing is published
    python src/run_pipeline.py --skip-ingest --keep-ui
                                               # keep Spark running at the end to look at the Spark UI (port 4040)
"""
import argparse
import sys
import time

import ingest
import transform
import validate
from common import get_logger, get_spark

log = get_logger("pipeline")


def step(name, fn):
    start = time.time()
    log.info("START %s", name)
    try:
        fn()
    except Exception as exc:
        log.error("FAILED %s: %s", name, exc)
        raise
    log.info("DONE %s (%.1fs)", name, time.time() - start)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-ingest", action="store_true", help="do not download, use existing raw files")
    parser.add_argument("--simulate-bad-day", metavar="YYYY-MM-DD",
                        help="demo only: give this day a negative precipitation value to show the checks failing")
    parser.add_argument("--keep-ui", action="store_true",
                        help="keep Spark running at the end so the Spark UI (http://localhost:4040) can be inspected")
    args = parser.parse_args()

    spark = None
    try:
        if args.skip_ingest:
            log.info("SKIP ingest (using existing raw files)")
        else:
            step("ingest", ingest.main)
        spark = get_spark("pipeline")
        step("stage taxi", lambda: transform.stage_taxi(spark))
        step("stage weather", lambda: transform.stage_weather(spark, args.simulate_bad_day))
        step("validate staged", lambda: validate.validate_staged(spark))
        step("build curated", lambda: transform.build_curated(spark))
        step("validate curated", lambda: validate.validate_curated(spark))
        step("publish", lambda: transform.publish_curated(spark))
    except Exception:
        log.exception("PIPELINE FAILED - the curated table was not updated")
        sys.exit(1)
    finally:
        if spark is not None:
            if args.keep_ui:
                input("Spark UI is open at http://localhost:4040 - press Enter to stop Spark... ")
            spark.stop()
    log.info("PIPELINE SUCCEEDED")


if __name__ == "__main__":
    main()