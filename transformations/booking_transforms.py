"""Reusable PySpark transformations for the Hotel OTA pipeline."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


def normalize_bookings(bookings: DataFrame) -> DataFrame:
    """Clean and standardize the source booking records for the Silver layer."""
    text_columns = (
        "booking_id",
        "hotel_id",
        "hotel_name",
        "city",
        "ota_name",
        "room_type",
        "guest_country",
        "booking_status",
    )
    result = bookings
    for name in text_columns:
        result = result.withColumn(
            name,
            F.initcap(F.trim(F.col(name).cast("string"))),
        )

    result = (
        result.withColumn(
            "ota_name",
            F.when(
                F.lower(F.trim(F.col("ota_name"))).isin(
                    "booking.com", "bookingcom", "booking"
                ),
                F.lit("Booking.com"),
            )
            .when(
                F.lower(F.trim(F.col("ota_name"))).isin(
                    "makemytrip", "make my trip", "mmt"
                ),
                F.lit("MakeMyTrip"),
            )
            .when(
                F.lower(F.trim(F.col("ota_name"))).isin("expedia", "expedia.com"),
                F.lit("Expedia"),
            )
            .when(
                F.lower(F.trim(F.col("ota_name"))).isin("agoda", "agoda.com"),
                F.lit("Agoda"),
            )
            .when(
                F.lower(F.trim(F.col("ota_name"))).isin(
                    "direct", "hotel website", "website"
                ),
                F.lit("Direct"),
            )
            .otherwise(F.lit("Unknown")),
        )
        .withColumn(
            "city",
            F.when(
                F.lower(F.trim(F.col("city"))).isin("jaipurr", "jaipur"),
                F.lit("Jaipur"),
            ).otherwise(F.coalesce(F.col("city"), F.lit("Unknown"))),
        )
        .withColumn(
            "city",
            F.when(F.trim(F.col("city")) == "", F.lit("Unknown")).otherwise(
                F.col("city")
            ),
        )
        .withColumn(
            "guest_country",
            F.when(
                F.col("guest_country").isNull() | (F.trim("guest_country") == ""),
                F.lit("Unknown"),
            ).otherwise(F.col("guest_country")),
        )
        .withColumn(
            "booking_status",
            F.when(
                F.lower(F.trim(F.col("booking_status"))).isin(
                    "no show", "no-show", "noshow"
                ),
                F.lit("No-show"),
            )
            .when(F.lower(F.trim(F.col("booking_status"))) == "completed", "Completed")
            .when(F.lower(F.trim(F.col("booking_status"))) == "cancelled", "Cancelled")
            .otherwise(F.initcap(F.trim(F.col("booking_status")))),
        )
    )

    for name in ("booking_date", "check_in_date", "check_out_date"):
        result = result.withColumn(name, F.to_date(F.col(name)))

    result = result.withColumn(
        "booking_revenue",
        F.coalesce(
            F.col("booking_revenue").cast(DecimalType(10, 2)),
            F.lit(0).cast("decimal(10,2)"),
        ),
    )
    for name in ("room_rate_per_night", "direct_rate_per_night", "discount_amount"):
        result = result.withColumn(
            name,
            F.coalesce(
                F.col(name).cast(DecimalType(10, 2)),
                F.lit(0).cast("decimal(10,2)"),
            ),
        )

    result = result.withColumn(
        "number_of_guests",
        F.coalesce(F.col("number_of_guests").cast("int"), F.lit(1)),
    )
    for name in (
        "lead_time_days",
        "weekend_nights",
        "weekday_nights",
        "previous_cancellations",
    ):
        result = result.withColumn(name, F.coalesce(F.col(name).cast("int"), F.lit(0)))

    return (
        result.drop("cancellation_date", "_rescued_data")
        .dropDuplicates(["booking_id"])
    )


def build_gold_analytics(bookings: DataFrame) -> DataFrame:
    """Add business metrics and BI-friendly flags to standardized bookings."""
    nights = (
        F.coalesce(F.col("weekend_nights"), F.lit(0))
        + F.coalesce(F.col("weekday_nights"), F.lit(0))
    )
    revenue = F.col("booking_revenue").cast(DecimalType(18, 2))
    room_rate = F.col("room_rate_per_night").cast(DecimalType(18, 2))
    direct_rate = F.col("direct_rate_per_night").cast(DecimalType(18, 2))
    discount = F.col("discount_amount").cast(DecimalType(18, 2))
    completed = F.col("booking_status") == "Completed"

    result = (
        bookings.withColumn("total_nights", nights)
        .withColumn("total_room_cost", (room_rate * nights).cast(DecimalType(18, 2)))
        .withColumn(
            "total_direct_cost", (direct_rate * nights).cast(DecimalType(18, 2))
        )
        .withColumn(
            "price_difference", (room_rate - direct_rate).cast(DecimalType(18, 2))
        )
        .withColumn(
            "discount_percentage",
            F.when(
                room_rate * nights > 0,
                (discount * F.lit(100) / (room_rate * nights)).cast("double"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "savings_vs_direct",
            (direct_rate * nights - revenue).cast(DecimalType(18, 2)),
        )
        .withColumn(
            "effective_daily_rate",
            F.when(
                nights > 0,
                ((room_rate * nights - discount) / nights).cast(DecimalType(18, 2)),
            ),
        )
        .withColumn(
            "revenue_per_night",
            F.when(nights > 0, (revenue / nights).cast(DecimalType(18, 2))),
        )
        .withColumn(
            "revenue_per_guest",
            F.when(
                F.col("number_of_guests") > 0,
                (revenue / F.col("number_of_guests")).cast(DecimalType(18, 2)),
            ),
        )
        .withColumn("booking_month", F.month("booking_date"))
        .withColumn("booking_year", F.year("booking_date"))
        .withColumn("booking_quarter", F.quarter("booking_date"))
        .withColumn("booking_day_of_week", F.dayofweek("booking_date"))
        .withColumn(
            "booking_category",
            F.when(F.col("lead_time_days") <= 3, "Last-minute")
            .when(F.col("lead_time_days") <= 14, "Short-notice")
            .when(F.col("lead_time_days") <= 60, "Standard")
            .otherwise("Early-bird"),
        )
        .withColumn(
            "cancellation_flag",
            F.when(
                F.col("booking_status").isin("Cancelled", "No-show"), 1
            ).otherwise(0),
        )
        .withColumn("booking_status_category", F.col("booking_status"))
        .withColumn("is_direct_booking", F.col("ota_name") == "Direct")
        .withColumn("is_completed_booking", completed)
        .withColumn(
            "is_ota_booking",
            ~F.col("ota_name").isin("Direct", "Unknown"),
        )
        .withColumn(
            "is_weekend_checkin",
            F.dayofweek("check_in_date").isin(1, 7),
        )
        .withColumn("is_rate_outlier", F.col("room_rate_per_night") > 12000)
    )
    return result
