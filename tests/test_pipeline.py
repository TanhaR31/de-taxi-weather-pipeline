"""Unit tests for the staging rules and the validation logic, using hand-made rows."""
import os
import unittest
from datetime import date, datetime

# Tests always run on local Spark, never against Azure, even if .env sets an account.
# (must happen before config is imported; load_dotenv does not override existing variables)
os.environ["AZURE_STORAGE_ACCOUNT"] = ""

import transform
import validate
from common import get_spark

TAXI_SCHEMA = "tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, trip_distance double"
WEATHER_SCHEMA = "date date, temperature_c double, precipitation_mm double"


SPARK = None


def setUpModule():
    # one Spark session for the whole file: stopping and restarting Spark in the
    # same process can hang (seen on Windows), and starting it once is faster anyway
    global SPARK
    SPARK = get_spark("tests")


def tearDownModule():
    SPARK.stop()


class SparkTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SPARK


class TaxiRulesTest(SparkTestCase):
    def reasons(self, rows):
        df = self.spark.createDataFrame(rows, TAXI_SCHEMA)
        return [r["reason"] for r in df.withColumn("reason", transform.taxi_reject_reason()).collect()]

    def test_valid_trip_is_kept(self):
        rows = [(datetime(2024, 1, 15, 10, 0), datetime(2024, 1, 15, 10, 20), 2.5)]
        self.assertEqual(self.reasons(rows), [None])

    def test_boundaries_are_valid(self):
        rows = [
            (datetime(2024, 1, 31, 23, 59), datetime(2024, 2, 1, 0, 10), 100.0),  # last minute, max distance
            (datetime(2024, 1, 1, 0, 0), datetime(2024, 1, 1, 0, 5), 0.1),         # first minute
        ]
        self.assertEqual(self.reasons(rows), [None, None])

    def test_pickup_outside_period(self):
        rows = [
            (datetime(2024, 2, 1, 0, 1), datetime(2024, 2, 1, 0, 10), 1.0),
            (datetime(2002, 12, 31, 22, 59), datetime(2002, 12, 31, 23, 10), 1.0),
        ]
        self.assertEqual(self.reasons(rows), ["pickup_outside_period"] * 2)

    def test_dropoff_before_pickup(self):
        rows = [(datetime(2024, 1, 15, 10, 20), datetime(2024, 1, 15, 10, 0), 2.0)]
        self.assertEqual(self.reasons(rows), ["dropoff_before_pickup"])

    def test_non_positive_distance(self):
        rows = [(datetime(2024, 1, 15, 10, 0), datetime(2024, 1, 15, 10, 5), 0.0)]
        self.assertEqual(self.reasons(rows), ["non_positive_distance"])

    def test_distance_too_large(self):
        rows = [(datetime(2024, 1, 15, 10, 0), datetime(2024, 1, 15, 11, 0), 150.0)]
        self.assertEqual(self.reasons(rows), ["distance_too_large"])

    def test_missing_required_field(self):
        rows = [(datetime(2024, 1, 15, 10, 0), datetime(2024, 1, 15, 10, 5), None)]
        self.assertEqual(self.reasons(rows), ["missing_required_field"])


class WeatherRulesTest(SparkTestCase):
    def reasons(self, rows):
        df = self.spark.createDataFrame(rows, WEATHER_SCHEMA)
        return [r["reason"] for r in df.withColumn("reason", transform.weather_reject_reason()).collect()]

    def test_valid_day_is_kept(self):
        self.assertEqual(self.reasons([(date(2024, 1, 1), 3.4, 0.0)]), [None])

    def test_rejected_days(self):
        rows = [
            (None, 3.0, 0.0),                # missing date
            (date(2024, 1, 2), None, 0.0),   # missing temperature
            (date(2024, 1, 3), 3.0, -1.0),   # negative precipitation
            (date(2024, 1, 4), 80.0, 0.0),   # impossible temperature
        ]
        self.assertEqual(
            self.reasons(rows),
            ["missing_date", "missing_value", "negative_precipitation", "temperature_out_of_range"],
        )


class ReportTest(unittest.TestCase):
    def test_failed_error_check_raises(self):
        with self.assertRaises(validate.ValidationError):
            validate.report("demo", [validate.check("a", "ERROR", False)])

    def test_failed_warning_does_not_raise(self):
        validate.report("demo", [validate.check("a", "WARNING", False)])

    def test_all_passing_does_not_raise(self):
        validate.report("demo", [validate.check("a", "ERROR", True)])


if __name__ == "__main__":
    unittest.main()