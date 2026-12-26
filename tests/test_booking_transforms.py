import unittest

from pyspark.sql import SparkSession

from transformations.booking_transforms import (
    build_gold_analytics,
    normalize_bookings,
)


class BookingTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName(
            "hotel-ota-transform-tests"
        ).getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def sample_bookings(self):
        return self.spark.createDataFrame(
            [
                (
                    " B00001 ",
                    "H001",
                    "city view inn",
                    "Jaipurr",
                    "Booking.com ",
                    "2026-01-24",
                    "2026-02-16",
                    "2026-02-25",
                    "standard",
                    None,
                    None,
                    3300,
                    3000,
                    0,
                    23,
                    2,
                    7,
                    None,
                    "Completed",
                    "2026-02-16",
                    29700,
                    None,
                ),
                (
                    "B00002",
                    "H001",
                    "City View Inn",
                    "Jaipur",
                    "Direct",
                    "2026-01-24",
                    "2026-02-16",
                    "2026-02-25",
                    "Standard",
                    "India",
                    2,
                    3300,
                    3000,
                    0,
                    23,
                    2,
                    7,
                    0,
                    "Cancelled",
                    None,
                    0,
                    None,
                ),
            ],
            [
                "booking_id",
                "hotel_id",
                "hotel_name",
                "city",
                "ota_name",
                "booking_date",
                "check_in_date",
                "check_out_date",
                "room_type",
                "guest_country",
                "number_of_guests",
                "room_rate_per_night",
                "direct_rate_per_night",
                "discount_amount",
                "lead_time_days",
                "weekend_nights",
                "weekday_nights",
                "previous_cancellations",
                "booking_status",
                "cancellation_date",
                "booking_revenue",
                "_rescued_data",
            ],
        )

    def test_silver_standardizes_and_deduplicates(self):
        source = self.sample_bookings()
        cleaned = normalize_bookings(source.unionByName(source))
        rows = {row.booking_id: row for row in cleaned.collect()}

        self.assertEqual(cleaned.count(), 2)
        self.assertEqual(len(rows), 2)
        first = rows["B00001"]
        self.assertEqual(first.city, "Jaipur")
        self.assertEqual(first.ota_name, "Booking.com")
        self.assertEqual(first.guest_country, "Unknown")
        self.assertEqual(first.number_of_guests, 1)
        self.assertNotIn("cancellation_date", cleaned.columns)
        self.assertNotIn("_rescued_data", cleaned.columns)

    def test_gold_adds_expected_metrics_and_flags(self):
        cleaned = normalize_bookings(self.sample_bookings())
        gold = build_gold_analytics(cleaned)
        rows = {row.booking_id: row for row in gold.collect()}

        self.assertEqual(len(gold.columns), 41)
        completed = rows["B00001"]
        self.assertEqual(completed.total_nights, 9)
        self.assertEqual(float(completed.total_room_cost), 29700.0)
        self.assertEqual(float(completed.revenue_per_guest), 29700.0)
        self.assertFalse(completed.is_direct_booking)
        self.assertEqual(completed.cancellation_flag, 0)

        cancelled = rows["B00002"]
        self.assertTrue(cancelled.is_direct_booking)
        self.assertEqual(cancelled.cancellation_flag, 1)
        self.assertFalse(cancelled.is_completed_booking)


if __name__ == "__main__":
    unittest.main()
