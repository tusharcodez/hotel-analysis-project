-- Databricks notebook source

SHOW SCHEMAS IN hotel_ota_project;

-- COMMAND ----------

drop schema if exists gold CASCADE;

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS hotel_ota_project;
CREATE SCHEMA IF NOT EXISTS hotel_ota_project.analysis;     
CREATE VOLUME IF NOT EXISTS hotel_ota_project.analysis.raw_files;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC file_path = "/Volumes/hotel_ota_project/analysis/raw_files/Hotel dataset.csv"
-- MAGIC
-- MAGIC raw_df = (
-- MAGIC     spark.read
-- MAGIC     .option("header", True)
-- MAGIC     .option("inferSchema", True)
-- MAGIC     .option("nullValue", "")
-- MAGIC     .csv(file_path)
-- MAGIC )
-- MAGIC
-- MAGIC print("Rows:", raw_df.count())
-- MAGIC display(raw_df.limit(10))

-- COMMAND ----------

-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC null_counts = raw_df.select([
-- MAGIC     F.sum(F.col(c).isNull().cast("int")).alias(c) for c in raw_df.columns
-- MAGIC ])
-- MAGIC
-- MAGIC null_summary = null_counts.toPandas().T.reset_index()
-- MAGIC null_summary.columns = ["column", "null_count"]
-- MAGIC null_summary["null_pct"] = (
-- MAGIC     (null_summary["null_count"] / raw_df.count() * 100).round(2)
-- MAGIC )
-- MAGIC
-- MAGIC print("Rows:", raw_df.count())
-- MAGIC display(null_summary)

-- COMMAND ----------

-- MAGIC %python
-- MAGIC df.columns

-- COMMAND ----------

-- DBTITLE 1,Total Revenue by OTA
-- Total revenue by OTA (excludes the 24 'Unknown'-OTA rows)
SELECT ota_name,
       COUNT(*) AS bookings,
       SUM(booking_revenue) AS total_revenue,
       ROUND(SUM(booking_revenue) * 100.0 / SUM(SUM(booking_revenue)) OVER (), 2) AS revenue_share_pct
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE ota_name <> 'Unknown'
GROUP BY ota_name
ORDER BY total_revenue DESC

-- COMMAND ----------


-- Revenue: weekend vs weekday stays
-- A stay is classified by the day-of-week of its check-in date
-- (1 = Sunday, 7 = Saturday in Spark SQL)
WITH classified AS (
  SELECT *,
    CASE WHEN DAYOFWEEK(check_in_date) IN (1, 7) THEN 'Weekend' ELSE 'Weekday' END AS stay_type
  FROM hotel_ota_project.gold.gold_hotel_booking_analytics
  WHERE check_in_date IS NOT NULL
)
SELECT stay_type,
       COUNT(*) AS bookings,
       SUM(booking_revenue) AS total_revenue,
       ROUND(AVG(booking_revenue), 2) AS avg_revenue_per_booking,
       ROUND(SUM(booking_revenue) * 100.0 / SUM(SUM(booking_revenue)) OVER (), 2) AS revenue_share_pct
FROM classified
GROUP BY stay_type
ORDER BY total_revenue DESC

-- COMMAND ----------

-- DBTITLE 1,OTA vs Direct Rate — Overall
-- Average OTA room rate vs the direct hotel rate (OTA-booked stays only)
-- room_rate_per_night = nightly rate actually paid; direct_rate_per_night = hotel's own rate
SELECT
  COUNT(*) AS ota_bookings,
  ROUND(AVG(room_rate_per_night), 2) AS avg_ota_room_rate,
  ROUND(AVG(direct_rate_per_night), 2) AS avg_direct_hotel_rate,
  ROUND(AVG(room_rate_per_night) - AVG(direct_rate_per_night), 2) AS avg_rate_gap,
  ROUND(SUM(CASE WHEN room_rate_per_night < direct_rate_per_night THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS pct_bookings_below_direct_rate
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE ota_name <> 'Direct' AND ota_name <> 'Unknown'

-- COMMAND ----------

-- DBTITLE 1,OTA vs Direct Rate — by Channel
-- Paid rate vs hotel direct rate, by booking channel (incl. direct bookings)
SELECT ota_name,
       COUNT(*) AS bookings,
       ROUND(AVG(room_rate_per_night), 2) AS avg_paid_rate,
       ROUND(AVG(direct_rate_per_night), 2) AS avg_direct_rate,
       ROUND(AVG(room_rate_per_night) - AVG(direct_rate_per_night), 2) AS avg_rate_gap,
       ROUND(SUM(CASE WHEN room_rate_per_night < direct_rate_per_night THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS pct_below_direct_rate
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE ota_name <> 'Unknown'
GROUP BY ota_name
ORDER BY avg_paid_rate DESC

-- COMMAND ----------

-- DBTITLE 1,Top 10 hotels by revenue and bookings
-- Top 10 hotels by total revenue and by bookings (ranked on both metrics)
WITH hotel_agg AS (
  SELECT hotel_name, city,
         COUNT(*) AS bookings,
         SUM(booking_revenue) AS total_revenue
  FROM hotel_ota_project.gold.gold_hotel_booking_analytics
  GROUP BY hotel_name, city
),
ranked AS (
  SELECT *,
         DENSE_RANK() OVER (ORDER BY total_revenue DESC) AS rev_rank,
         DENSE_RANK() OVER (ORDER BY bookings DESC) AS bk_rank
  FROM hotel_agg
)
SELECT hotel_name, city, bookings, ROUND(total_revenue, 0) AS total_revenue, rev_rank, bk_rank
FROM ranked
WHERE rev_rank <= 10 OR bk_rank <= 10
ORDER BY total_revenue DESC

-- COMMAND ----------

-- DBTITLE 1,City revenue and average room rate
-- City performance: total revenue, average room rate (with and without the 3 flagged 75,000-rate outliers)
SELECT city,
       COUNT(*) AS bookings,
       ROUND(SUM(booking_revenue), 0) AS total_revenue,
       ROUND(AVG(booking_revenue), 0) AS avg_revenue_per_booking,
       ROUND(AVG(room_rate_per_night), 0) AS avg_room_rate,
       ROUND(AVG(CASE WHEN room_rate_per_night <= 12000 THEN room_rate_per_night END), 0) AS avg_room_rate_no_outliers
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE city <> 'Unknown'
GROUP BY city
ORDER BY total_revenue DESC

-- COMMAND ----------

-- DBTITLE 1,Hotels with highest cancellation rates
-- Hotels with the highest cancellation rates (Cancelled + No-show, as share of the hotel's bookings)
-- Excludes the 27 'Unknown'-city rows so tiny NULL-city fragments don't distort the ranking
SELECT hotel_name, city,
       COUNT(*) AS bookings,
       ROUND(AVG(cancellation_flag) * 100, 2) AS cancellation_rate_pct
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE city <> 'Unknown'
GROUP BY hotel_name, city
ORDER BY cancellation_rate_pct DESC
LIMIT 10

-- COMMAND ----------

-- DBTITLE 1,Room type popularity by city
-- Room-type popularity by city (bookings per city x room type)
SELECT city, room_type,
       COUNT(*) AS bookings,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY city), 1) AS pct_of_city_bookings
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE city <> 'Unknown'
GROUP BY city, room_type
ORDER BY city, bookings DESC

-- COMMAND ----------

-- DBTITLE 1,Booking status distribution
-- Booking status distribution
SELECT booking_status,
       COUNT(*) AS bookings,
       ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_bookings
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
GROUP BY booking_status
ORDER BY bookings DESC

-- COMMAND ----------

-- DBTITLE 1,Cancellation rate by OTA
-- Cancellation rate by OTA (Cancelled + No-show), excludes 'Unknown' OTA rows
SELECT ota_name,
       COUNT(*) AS bookings,
       ROUND(AVG(cancellation_flag) * 100, 2) AS cancellation_rate_pct
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
WHERE ota_name <> 'Unknown'
GROUP BY ota_name
ORDER BY cancellation_rate_pct DESC

-- COMMAND ----------

-- DBTITLE 1,Cancellation rate by lead time
-- Cancellation rate by lead-time bucket (gold's booking_category: Last-minute<=3d, Short-notice<=14d, Standard<=60d, Early-bird>60d)
SELECT booking_category,
       COUNT(*) AS bookings,
       ROUND(AVG(lead_time_days), 1) AS avg_lead_time_days,
       ROUND(AVG(cancellation_flag) * 100, 2) AS cancellation_rate_pct
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
GROUP BY booking_category
ORDER BY avg_lead_time_days

-- COMMAND ----------

-- DBTITLE 1,Cancellation by previous cancellations
-- Current cancellation rate by guest's previous-cancellation count
SELECT previous_cancellations,
       COUNT(*) AS bookings,
       ROUND(AVG(cancellation_flag) * 100, 2) AS cancellation_rate_pct
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
GROUP BY previous_cancellations
ORDER BY previous_cancellations

-- COMMAND ----------

-- DBTITLE 1,Cancellation rate by stay mix
-- Cancellation rate by stay mix: weekend-heavy (weekend_nights > weekday_nights), weekday-heavy, balanced
SELECT CASE WHEN weekend_nights > weekday_nights THEN 'Weekend-heavy'
            WHEN weekday_nights > weekend_nights THEN 'Weekday-heavy'
            ELSE 'Balanced' END AS stay_mix,
       COUNT(*) AS bookings,
       ROUND(AVG(cancellation_flag) * 100, 2) AS cancellation_rate_pct
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
GROUP BY stay_mix
ORDER BY bookings DESC

-- COMMAND ----------

-- DBTITLE 1,Cancellation correlation checks
-- Correlation checks: lead time and previous cancellations vs current cancellation
SELECT (SELECT ROUND(CORR(lead_time_days, cancellation_flag), 4)
        FROM hotel_ota_project.gold.gold_hotel_booking_analytics) AS corr_leadtime_vs_cancel,
       (SELECT ROUND(CORR(previous_cancellations, cancellation_flag), 4)
        FROM hotel_ota_project.gold.gold_hotel_booking_analytics) AS corr_prevcancel_vs_cancel

-- COMMAND ----------

-- DBTITLE 1,Hotel OTA Performance: Channels, Hotels, and Cancellation Behavior
-- MAGIC %md
-- MAGIC # Hotel OTA Performance: Channels, Hotels, and Cancellation Behavior
-- MAGIC
-- MAGIC ## Executive summary
-- MAGIC
-- MAGIC Across *10,000 bookings worth $192.4M*, spanning 10 hotels in 10 Indian cities and five booking channels, the single most consistent pattern is what doesn't vary: **16.67% of bookings end cancelled or no-show, and that rate is essentially flat across every dimension we sliced — channel, lead time, guest cancellation history, and weekend vs weekday stays.** The only meaningful variation is by hotel: Royal Orchid (Bengaluru) cancels at 20.4% while Palm Grove (Kochi) sits at 14.3%. Cancellation management is therefore a property-level issue, not a channel-policy one.
-- MAGIC
-- MAGIC The other headline findings:
-- MAGIC
-- MAGIC - **Volume, not price, separates channels.** Every channel's revenue share is within about 0.7 points of its booking share, and nightly rates span only $4,170–$4,329 across channels. Booking.com leads with 31.1% of revenue because it brings 30.7% of bookings — not because it books higher-value stays.
-- MAGIC - **OTA bookings price slightly above direct rates, but it's mixed.** OTA-channel bookings average $4,269/night versus $4,201 for the same hotels' direct rates (+1.6%), yet 45.1% of OTA bookings still come in below the direct rate.
-- MAGIC - **Hotels and cities are near-uniform.** City revenue spans only $17.5M–$20.4M; City View Inn (Delhi) tops both revenue ($20.4M) and bookings (1,051).
-- MAGIC - **Weekend and weekday stays monetize almost identically** — average booking values of $19,395 vs $19,184.
-- MAGIC
-- MAGIC ## Cancellations: flat everywhere except by hotel
-- MAGIC
-- MAGIC The status mix is 83.33% Completed, 13.66% Cancelled, and 3.01% No-show — 1,667 of 10,000 bookings fail to complete, worth noting since failed bookings carry $0 revenue.&#32;:citation[notebook_cell.dc285996-68d5-4456-a391-88132d9e8786]
-- MAGIC
-- MAGIC We tested cancellation rate against four possible drivers, and none of them moves it:
-- MAGIC
-- MAGIC - **Channel:** Expedia is highest at 17.15% and Agoda lowest at 16.22% — a spread of under one point across all five channels.&#32;:citation[notebook_cell.6db7c0f8-4f38-4556-8454-47e18c8b43bd]
-- MAGIC - **Lead time:** rates run 15.15%–16.89% across lead-time buckets (last-minute through early-bird), with an overall correlation of −0.0025 — statistically nothing. Longer lead times do not create cancellation risk.&#32;:citation[notebook_cell.388e0c4b-cb94-46cf-9ba2-7cf2db397b95] :citation[notebook_cell.e49678c1-37b2-473b-9cef-0aca913442df]
-- MAGIC - **Guest history:** a guest's prior cancellations show no monotonic relationship with their current booking (correlation 0.0004); the apparent 21.2% rate for guests with four prior cancellations rests on just 33 bookings.&#32;:citation[notebook_cell.d406c73a-8956-499e-bed6-d2f6e89e484b] :citation[notebook_cell.e49678c1-37b2-473b-9cef-0aca913442df]
-- MAGIC - **Stay pattern:** weekday-heavy, weekend-heavy, and balanced stays all cancel at 16.5%–16.9%.&#32;:citation[notebook_cell.ffa7f487-c43e-49a7-9eb8-b6eea9b93f0e]
-- MAGIC
-- MAGIC Hotels are the one real signal. Royal Orchid (Bengaluru) cancels at 20.37% — well above the pack — and is also the lowest-revenue hotel in the portfolio at $17.7M. At the other end, Palm Grove (Kochi) cancels at just 14.26%.
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/35069b92-87ae-4f7b-8500-306b56cb1051/visualization/d49a7938-cc09-4b49-864e-354aca3e6475
-- MAGIC :::
-- MAGIC
-- MAGIC *Every other hotel clusters in the 15%–18% band; Royal Orchid's 20.4% is the clear outlier. (Bengaluru's cancellation figure includes Cancelled and No-show.)*&#32;:citation[notebook_cell.35069b92-87ae-4f7b-8500-306b56cb1051]
-- MAGIC
-- MAGIC ## Channels: volume, not price
-- MAGIC
-- MAGIC Booking.com and MakeMyTrip together deliver 58.5% of revenue. The full ranking:&#32;:citation[notebook_cell.9537ce3f-4876-4fdc-bece-5920fe03de4a]
-- MAGIC
-- MAGIC | Channel | Bookings | Total revenue | Revenue share |
-- MAGIC | --- | --- | --- | --- |
-- MAGIC | Booking.com | 3,061 | $59.6M | 31.06% |
-- MAGIC | MakeMyTrip | 2,783 | $52.6M | 27.41% |
-- MAGIC | Agoda | 1,572 | $31.6M | 16.45% |
-- MAGIC | Direct | 1,353 | $25.9M | 13.48% |
-- MAGIC | Expedia | 1,207 | $22.3M | 11.60% |
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/9537ce3f-4876-4fdc-bece-5920fe03de4a/visualization/a78c8e75-48b0-4d47-bdee-82ed310597f8
-- MAGIC :::
-- MAGIC
-- MAGIC Each channel's revenue share tracks its booking share almost exactly (Booking.com: 31.06% of revenue on 30.68% of bookings; Expedia: 11.60% on 12.10%), and the channels' average nightly rates span only $4,170–$4,329. Channel share is won on booking volume, not on booking value.&#32;:citation[notebook_cell.9537ce3f-4876-4fdc-bece-5920fe03de4a] :citation[notebook_cell.b833997d-a7f4-4765-a623-9c3e29af0e56]
-- MAGIC
-- MAGIC ## OTA rates vs hotel direct rates
-- MAGIC
-- MAGIC OTA-channel bookings (8,623 bookings excluding direct and unknown channels) average $4,269.36 per night against an average direct rate of $4,201.08 for the same stays — a premium of $68.28, or 1.6%. The picture is genuinely mixed, though: 45.1% of OTA bookings still price below the hotel's direct rate.&#32;:citation[notebook_cell.38ce1569-65c4-4e15-9b12-bd764df0fda1]
-- MAGIC
-- MAGIC By channel, Booking.com carries the largest average premium (+$133.03/night) and MakeMyTrip the smallest (+$23.79). Notably, even direct bookings average $78.94 above the listed direct rate, suggesting the listed rate is a floor rather than the typical transaction price.&#32;:citation[notebook_cell.b833997d-a7f4-4765-a623-9c3e29af0e56]
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/b833997d-a7f4-4765-a623-9c3e29af0e56/visualization/2d6fbfa7-3439-4799-be16-82f841c93d27
-- MAGIC :::
-- MAGIC
-- MAGIC *Average paid rate minus average direct rate, by channel.*&#32;:citation[notebook_cell.b833997d-a7f4-4765-a623-9c3e29af0e56]
-- MAGIC
-- MAGIC ## Hotels and cities
-- MAGIC
-- MAGIC The portfolio is strikingly uniform: 10 hotels, one per city, each with roughly 940–1,050 bookings and $17.5M–$20.4M in revenue. City View Inn (Delhi) leads on both revenue ($20.4M) and bookings (1,051); Delhi is the top revenue city.&#32;:citation[notebook_cell.fb8c4417-ba61-4d18-b099-7a28549c2357]
-- MAGIC
-- MAGIC :::{embed}
-- MAGIC notebook-output/v1/cell/3bb8868c-7d7d-4633-806a-6477ce62ccaf/visualization/4818ada4-2b59-452e-bdfb-bde4f82cf6a9
-- MAGIC :::
-- MAGIC
-- MAGIC *City revenue is tightly clustered: only Bengaluru and Jaipur fall meaningfully below the rest.*&#32;:citation[notebook_cell.3bb8868c-7d7d-4633-806a-6477ce62ccaf]
-- MAGIC
-- MAGIC Two city-level nuances worth knowing:&#32;:citation[notebook_cell.3bb8868c-7d7d-4633-806a-6477ce62ccaf]
-- MAGIC
-- MAGIC - **Room rates:** Mumbai shows the highest raw average rate ($4,393/night), but that is inflated by three flagged outlier bookings at $75,000/night; excluding them, Kochi leads at $4,355.
-- MAGIC - **Bengaluru is the soft spot:** lowest city revenue ($17.7M) and home to the highest-cancelling hotel (Royal Orchid, 20.4%) — a double flag worth investigating together.
-- MAGIC
-- MAGIC Room types follow a stable pattern: Standard is the most-booked type in 9 of 10 cities (roughly 37%–42% of bookings), with Deluxe always second (32%–38%). Manali is the one exception, where Deluxe edges Standard (37.7% vs 36.3%). Kochi books the most premium mix, with the highest Suite share at 17.7%.&#32;:citation[notebook_cell.54297b61-e08a-4694-ab39-9a0e64c62cf5]
-- MAGIC
-- MAGIC ## Weekend vs weekday stays
-- MAGIC
-- MAGIC Weekday check-ins dominate volume: 7,165 bookings and $137.5M (71.4% of revenue), versus 2,835 bookings and $55.0M for weekend check-ins. But the two monetize almost identically — $19,184 average booking value on weekdays vs $19,395 on weekends, a 1.1% difference. The weekend gap is a volume gap, not a pricing one.&#32;:citation[notebook_cell.e433f87d-9686-4bcb-bece-0cf256b81e12]
-- MAGIC
-- MAGIC ## Scope and limitations
-- MAGIC
-- MAGIC - Figures come from the gold analytics table of 10,000 bookings; cancelled and no-show bookings carry $0 booking\_revenue, so all revenue figures represent realized revenue.
-- MAGIC - The 24 'Unknown'-OTA and 27 'Unknown'-city bookings are excluded from channel and city rankings.
-- MAGIC - Three flagged outlier bookings at $75,000/night (in Mumbai and Udaipur) inflate raw average-rate figures; rate comparisons excluding them are noted where relevant.
-- MAGIC - Weekend/weekday classification is based on check-in day.
-- MAGIC
-- MAGIC ## Recommended actions
-- MAGIC
-- MAGIC - **Treat cancellation as a property problem.** Start with Royal Orchid (Bengaluru), whose 20.4% rate sits 4 points above the portfolio median — combined with its lowest-in-portfolio revenue, it is the clearest single improvement opportunity.
-- MAGIC - **Watch channel concentration.** Booking.com and MakeMyTrip carry 58.5% of revenue; the direct channel is only 13.5%.
-- MAGIC - **Don't re-engineer cancellation policy around lead time, guest history, or stay type** — the data shows none of them predict cancellation.
