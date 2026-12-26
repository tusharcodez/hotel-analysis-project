from pyspark import pipelines as dp


SOURCE_PATH = "/Volumes/hotel_ota_project/analysis/raw_files/"


@dp.table(
    name="bronze_v2.bookings_bronze",
    comment="Raw hotel booking CSV ingested incrementally with Auto Loader.",
)
@dp.expect(
    "valid_booking_id",
    "booking_id IS NOT NULL AND TRIM(booking_id) <> ''",
)
def bookings_bronze():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("header", "true")
        .option("nullValue", "")
        .option("pathGlobFilter", "*.csv")
        .option("rescuedDataColumn", "_rescued_data")
        .load(SOURCE_PATH)
    )
