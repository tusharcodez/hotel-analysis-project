# 🏨 Hotel OTA Booking Analytics

> **Turning 10,000 hotel reservations into decision-ready insights.**
>
> An end-to-end Databricks data engineering project using **Lakeflow Spark Declarative Pipelines**, **Unity Catalog**, **PySpark**, **SQL**, and **AI/BI Dashboards**.

<p align="center">
  <strong>Bronze → Silver → Gold</strong><br />
  Reliable ingestion · Trusted data · Business-ready analytics
</p>

## 📊 At a glance

| **10,000** bookings | **$192.4M** booking value | **10** hotels | **10** Indian cities | **5** booking channels |
|:---:|:---:|:---:|:---:|:---:|

## 📚 Contents

- [Why this project](#-why-this-project)
- [Key findings](#-key-findings)
- [Architecture](#️-architecture)
- [Data engineering](#️-data-engineering)
- [Analytics](#-analytics--business-intelligence)
- [Data quality](#-data-quality--analytical-considerations)
- [Reproduce the project](#-reproduce-the-project)
- [Technology stack](#️-technology-stack)

## 💡 Why this project

Hotel teams receive reservations from OTAs such as Booking.com, MakeMyTrip, Agoda, and Expedia alongside direct bookings. Without a unified view, it is difficult to compare channel economics, spot cancellation risks, assess pricing, or understand which properties drive results.

This project builds a centralized analytics platform that ingests raw reservation data, standardizes it through a **Medallion Architecture**, and publishes a consolidated Gold table for business intelligence and SQL analysis.

**Business questions explored:**

- Which channels, hotels, and cities contribute the most booking value?
- Where are cancellation and no-show rates highest?
- How do OTA room rates compare with direct rates?
- Do discounts, booking lead times, or stay patterns affect revenue?
- Are weekend bookings more valuable than weekday bookings?

## 📈 Key findings

### Cancellations vary most by property

- **16.67%** of bookings ended in cancellation or no-show: **13.66% cancelled** and **3.01% no-show**.
- Rates are relatively stable across channels, lead times, guest history, and stay patterns.
- **Royal Orchid, Bengaluru** had the highest cancellation rate (**20.4%**); **Palm Grove, Kochi** had the lowest (**14.3%**).

**Business implication:** Focus cancellation interventions at the property level instead of applying one channel-wide policy.

### Channel revenue broadly follows booking share

- **Booking.com** generated **$59.6M**, or **31.1%** of total revenue from **30.7%** of bookings.
- Average nightly rates across the five channels range from **$4,170 to $4,329**.

**Business implication:** Evaluate channels using commissions, acquisition costs, and net revenue—not booking volume alone.

### OTA prices are slightly higher, but not consistently

- Average OTA nightly rate: **$4,269**; direct: **$4,201**—an OTA premium of about **1.6%**.
- **45.1%** of OTA bookings are priced below the corresponding direct rate.
- Booking.com has the largest average premium at approximately **$133 per night**.

**Business implication:** Measure price and commission together, and tailor pricing decisions to each property.

### Revenue is balanced across cities; one property leads

- City revenue ranges from **$17.5M to $20.4M**.
- **City View Inn, Delhi** leads with **$20.4M** in revenue and **1,051 bookings**.

### Weekend and weekday booking values are similar

- Weekend average booking value: approximately **$19.4K**.
- Weekday average booking value: approximately **$19.2K**.

**Business implication:** Look beyond broad weekend promotions and investigate property-specific and seasonal opportunities.

## 🏗️ Architecture

```mermaid
flowchart TD
    A[Hotel dataset CSV<br/>10,000 records · 21 columns] --> B[Unity Catalog Volume<br/>/Volumes/hotel_ota_project/analysis/raw_files/]
    B --> C[Bronze · bookings_bronze<br/>Auto Loader · streaming table · rescued data]
    C --> D[Silver · bookings_silver<br/>Cleaning · standardization · deduplication · expectations]
    D --> E[Gold · gold_hotel_booking_analytics<br/>Business metrics · segments · BI flags]
    E --> F[AI/BI Dashboard]
    E --> G[SQL Analytics Notebook]
```

| Layer | Databricks object | Purpose |
|---|---|---|
| **Bronze** | `hotel_ota_project.bronze_v2.bookings_bronze` | Incremental raw CSV ingestion with Auto Loader; preserves source values and captures rescued data. |
| **Silver** | `hotel_ota_project.silver.bookings_silver` | Cleaned, standardized, deduplicated booking records with data quality expectations. |
| **Gold** | `hotel_ota_project.gold.gold_hotel_booking_analytics` | Consolidated analytics table with derived business metrics and BI-ready flags. |

The Gold layer contains **10,000 rows and 41 columns**, and is clustered by `(hotel_id, ota_name)`. It is the shared source for the dashboard and exploratory SQL analysis.

## ⚙️ Data engineering

### 🥉 Bronze — ingest and preserve

Implemented with **Databricks Auto Loader** and a streaming table. It reads header-based CSV files from the Unity Catalog Volume, infers source types, retains the original values, captures unexpected input in `_rescued_data`, and applies a booking ID expectation.

### 🥈 Silver — clean and standardize

Implemented as a materialized view. Transformations include:

- Trim and standardize text; map OTA variants to canonical channel names.
- Correct city spelling such as `Jaipurr` → `Jaipur`.
- Replace missing city and country with `Unknown`; default missing guest counts to `1`.
- Default missing rates, discounts, and previous cancellation counts to `0`; cast pricing fields to `DECIMAL(10,2)`.
- Deduplicate on `booking_id` and remove technical fields such as `_rescued_data` and `cancellation_date`.
- Apply five **WARN-level** expectations for booking ID, booking date, status, nightly rate, and revenue consistency.

### 🥇 Gold — publish business metrics

Implemented as a consolidated materialized view with six **WARN-level** expectations. Derived fields cover:

| Category | Example metrics |
|---|---|
| **Financial & pricing** | `total_nights`, `total_room_cost`, `total_direct_cost`, `price_difference`, `discount_percentage`, `savings_vs_direct`, `effective_daily_rate`, `revenue_per_night`, `revenue_per_guest` |
| **Booking & customer** | `booking_month`, `booking_year`, `booking_quarter`, `booking_day_of_week`, `booking_category`, `booking_status_category` |
| **BI flags** | `cancellation_flag`, `is_direct_booking`, `is_completed_booking`, plus filtering and segmentation flags |

## 🔎 Data quality & analytical considerations

Data quality is handled in the pipeline: inconsistent OTA names and city spelling are standardized; missing values receive documented defaults; duplicates are removed; malformed records are retained in rescued data; and unusual rates are flagged rather than silently changed.

Three bookings have nightly rates of **75,000**, compared with a typical rate near **4,200**; two also have direct rates of **68,000**. These records are preserved for investigation. Rate-sensitive metrics are recalculated with and without the outliers in the exploratory notebook so analysts can assess their effect without losing source data.

## 📊 Analytics & business intelligence

The Gold table powers two downstream components:

1. **AI/BI Dashboard — Hotel Booking Analytics — Gold Layer:** booking and revenue KPIs, channel contribution, hotel and city performance, cancellations and no-shows, OTA/direct pricing, weekend/weekday comparisons, and booking segments.
2. **Exploratory SQL Analytics Notebook:** channel revenue, hotel cancellation rankings, pricing comparisons, city and property rankings, booking behavior, outlier sensitivity, and weekend/weekday analysis.

Both use the same Gold source to avoid duplicating transformation logic.

## 🚀 Reproduce the project

### Prerequisites

- Databricks workspace with Unity Catalog enabled.
- Serverless compute availability and permissions to create catalogs, schemas, volumes, and pipelines.
- Source file: `Hotel dataset.csv`.

### 1. Create the Unity Catalog resources

Create catalog `hotel_ota_project`, schema `analysis`, and volume `raw_files`. Upload the source file to:

```text
/Volumes/hotel_ota_project/analysis/raw_files/
```

### 2. Configure and run the Lakeflow pipeline

Create a **Lakeflow Spark Declarative Pipeline** with source path `transformations/**` and publishing target `hotel_ota_project`, then run a full pipeline update.

The pipeline publishes:

| Layer | Schema | Table |
|---|---|---|
| Bronze | `bronze_v2` | `bookings_bronze` |
| Silver | `silver` | `bookings_silver` |
| Gold | `gold` | `gold_hotel_booking_analytics` |

### 3. Validate the Gold table

```sql
SELECT COUNT(*)
FROM hotel_ota_project.gold.gold_hotel_booking_analytics;

SELECT *
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
LIMIT 10;

SELECT booking_id, COUNT(*)
FROM hotel_ota_project.gold.gold_hotel_booking_analytics
GROUP BY booking_id
HAVING COUNT(*) > 1;
```

Connect the Gold table to the AI/BI Dashboard and SQL analytics notebook.

## 🛠️ Technology stack

| Technology | Role |
|---|---|
| Databricks | Data engineering and analytics platform |
| Lakeflow Spark Declarative Pipelines | Declarative pipeline orchestration |
| Auto Loader | Incremental file ingestion |
| Unity Catalog | Governance and data management |
| Delta Lake | Reliable storage |
| PySpark & SQL | Transformations and analysis |
| Materialized views | Optimized Silver and Gold layers |
| AI/BI Dashboards | Business intelligence |

## 💼 Business value

The project turns fragmented booking data into a governed, reusable analytics foundation. It helps teams benchmark properties, understand channel economics, focus cancellation management where it matters, and make pricing decisions with outlier sensitivity in view.

> **Takeaway:** OTA revenue largely follows booking volume, but a higher average OTA rate does not guarantee better profitability. Property-level cancellation performance, commissions, and reservation-level pricing differences deserve closer attention.

---

**Project focus:** Data Engineering · Business Analytics · Hospitality · Modern Data Architecture
