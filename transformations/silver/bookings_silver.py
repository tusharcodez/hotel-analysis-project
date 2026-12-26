from pyspark import pipelines as dp

from transformations.booking_transforms import normalize_bookings


@dp.materialized_view(
    name="silver.bookings_silver",
    comment="Clean, standardized, deduplicated hotel booking records.",
)
@dp.expect(
    "valid_booking_id",
    "booking_id IS NOT NULL AND TRIM(booking_id) <> ''",
)
@dp.expect("valid_booking_date", "booking_date IS NOT NULL")
@dp.expect(
    "valid_booking_status",
    "booking_status IN ('Completed', 'Cancelled', 'No-show')",
)
@dp.expect(
    "nightly_rate_in_range",
    "room_rate_per_night >= 0 AND room_rate_per_night <= 75000",
)
@dp.expect(
    "revenue_consistent_with_status",
    "booking_revenue >= 0 AND ("
    "booking_status IN ('Cancelled', 'No-show') OR "
    "ABS(booking_revenue - (room_rate_per_night * "
    "(weekend_nights + weekday_nights) - discount_amount)) <= 0.01"
    ")",
)
def bookings_silver():
    return normalize_bookings(
        spark.read.table("hotel_ota_project.bronze_v2.bookings_bronze")
    )
