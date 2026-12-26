from pyspark import pipelines as dp

from transformations.booking_transforms import build_gold_analytics


@dp.materialized_view(
    name="gold.gold_hotel_booking_analytics",
    comment="Single source of truth for hotel booking BI and SQL analytics.",
    cluster_by=["hotel_id", "ota_name"],
)
@dp.expect(
    "gold_booking_id_present",
    "booking_id IS NOT NULL AND TRIM(booking_id) <> ''",
)
@dp.expect("gold_booking_date_valid", "booking_date IS NOT NULL")
@dp.expect(
    "gold_status_valid",
    "booking_status_category IN ('Completed', 'Cancelled', 'No-show')",
)
@dp.expect("gold_revenue_nonnegative", "booking_revenue >= 0")
@dp.expect("gold_nights_nonnegative", "total_nights >= 0")
@dp.expect(
    "gold_cancellation_flag_consistent",
    "(cancellation_flag = 1 AND booking_status_category IN ('Cancelled', 'No-show')) "
    "OR (cancellation_flag = 0 AND booking_status_category = 'Completed')",
)
def gold_hotel_booking_analytics():
    return build_gold_analytics(
        spark.read.table("hotel_ota_project.silver.bookings_silver")
    )
