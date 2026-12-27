# 🏨 Hotel OTA Booking Analytics

> **From raw reservations to decision-ready hospitality insights.**
>
> An end-to-end Databricks project built with Lakeflow Spark Declarative Pipelines, Auto Loader, Unity Catalog, PySpark, SQL, and AI/BI Dashboards.

<p align="center">
  <strong>Bronze → Silver → Gold</strong><br />
  Reliable ingestion · Trusted data · Business-ready analytics
</p>

| **10,000** bookings | **₹192.4M** realized revenue | **10** hotels | **10** Indian cities | **5** channels |
|:---:|:---:|:---:|:---:|:---:|

## Contents

- [Project overview](#-project-overview)
- [Highlights](#-business-highlights)
- [Architecture](#️-architecture)
- [Repository layout](#-repository-layout)
- [Deploy the pipeline](#-deploy-the-pipeline)
- [Analytics and dashboard](#-analytics-and-dashboard)
- [Data quality](#-data-quality)
- [Technology](#️-technology)

## 💡 Project overview

Hotel teams combine bookings from OTAs such as Booking.com, MakeMyTrip, Agoda, and Expedia with direct reservations. The raw feeds make it hard to compare channel economics, find property-level cancellation risks, or make pricing decisions consistently.

This project ingests the hotel reservation CSV into a governed Databricks lakehouse, cleans and standardizes the data, and publishes a reusable Gold analytics table for dashboards and SQL exploration.

**Questions answered:** Which channels and properties drive revenue? Where are cancellations highest? Do OTA rates beat direct rates? How do booking timing, stay patterns, and discounts relate to revenue?

## 📈 Business highlights

| Finding | What it means |
|---|---|
| **16.67%** of bookings were cancelled or no-show: 13.66% cancelled and 3.01% no-show. | Cancellation rates are broadly stable across channels, lead time, guest history, and stay pattern; property-level variation is stronger. |
| **Royal Orchid, Bengaluru** had the highest cancellation rate (**20.37%**); **Palm Grove, Kochi** had the lowest (**14.26%**). | Prioritize property-level investigation and use lower-cancellation properties as benchmarks. |
| **Booking.com** contributed **₹59.6M** (31.1% of revenue) from 30.7% of bookings. | Channel revenue broadly follows booking volume; compare commissions and acquisition costs to understand net contribution. |
| OTA nightly rates averaged **₹4,269** vs **₹4,201** for direct rates (+1.6%), but **45.1%** of OTA bookings were below the corresponding direct rate. | The small average premium is not consistent across bookings; consider commission and property-specific pricing. |
| **City View Inn, Delhi** led with **₹20.4M** in revenue and **1,051 bookings**. | City revenue is relatively balanced, ranging from about ₹17.5M to ₹20.4M. |
| Weekend and weekday average booking values were about **₹19.4K** and **₹19.2K**. | The weekend difference is small; prioritize property-specific and seasonal opportunities over broad weekend-only promotions. |

Revenue is reported in **Indian rupees (₹)**, matching the Databricks dashboard. Cancelled and no-show bookings carry zero booking revenue, so revenue represents realized revenue.

## 🏗️ Architecture

```mermaid
flowchart LR
    A[Hotel dataset.csv<br/>10,000 rows · 21 columns] --> B[Unity Catalog Volume<br/>analysis/raw_files]
    B --> C[Bronze<br/>Auto Loader · streaming table<br/>rescued data]
    C --> D[Silver<br/>cleaning · standardization<br/>deduplication · expectations]
    D --> E[Gold<br/>business metrics · BI flags<br/>materialized view]
    E --> F[AI/BI Dashboard]
    E --> G[SQL Analytics Notebook]
```

| Layer | Unity Catalog object | Implementation |
|---|---|---|
| **Bronze** | `hotel_ota_project.bronze_v2.bookings_bronze` | Auto Loader streaming table; source values retained and malformed or unexpected values captured in `_rescued_data`. |
| **Silver** | `hotel_ota_project.silver.bookings_silver` | Materialized view for standardization, null handling, deduplication, and five WARN-level expectations. |
| **Gold** | `hotel_ota_project.gold.gold_hotel_booking_analytics` | Materialized view with derived metrics, segments, BI flags, and six WARN-level expectations. |

The Gold table contains **10,000 rows and 41 columns** and is clustered by `(hotel_id, ota_name)`. It is the shared analytics source, avoiding duplicated business logic between the dashboard and notebook.

## 📁 Repository layout

```text
.
├── transformations/
│   ├── bronze/bookings_bronze.py
│   ├── silver/bookings_silver.py
│   ├── gold/gold_hotel_booking_analytics.py
│   └── booking_transforms.py
├── notebooks/
│   └── hotel_ota_exploratory_analysis.ipynb
├── tests/
│   └── test_booking_transforms.py
├── assets/
│   └── gold-table-sample.png
├── reports/
│   ├── ota-dashboard.pdf
│   └── hotel_ota_performance.html
└── README.md
```

### Gold table sample

![Gold analytics table in Databricks Catalog Explorer](assets/gold-table-sample.png)

## 🚀 Deploy the pipeline

### Prerequisites

- A Databricks workspace with Unity Catalog enabled.
- Permission to create a catalog, schemas, volume, and Lakeflow pipeline.
- Serverless compute availability (or a supported pipeline compute configuration).
- The source file `Hotel dataset.csv` (not included; upload your authorized copy).

### 1. Create the source volume

Create catalog `hotel_ota_project`, schema `analysis`, and volume `raw_files`, then upload the CSV to:

```text
/Volumes/hotel_ota_project/analysis/raw_files/
```

### 2. Configure Lakeflow Spark Declarative Pipelines

<h2>ETL Pipeline</h2>

<img src="https://github.com/tusharcodez/hotel-analysis-project/blob/main/assets/SAMPLE%20IMG%202.png
" alt="ETL Pipeluine Flow" width="100%">


Select the Python sources under `transformations/**` and set the publishing catalog to `hotel_ota_project`. Include the `transformations` package root so the Silver and Gold modules can import the shared booking transformations. The code publishes tables into the `bronze_v2`, `silver`, and `gold` schemas.

### 3. Run and validate

Run a full pipeline update. The pipeline graph should show the Bronze → Silver → Gold dependency chain, with 10K output records in Silver and Gold. WARN-level expectations report quality observations without dropping the source bookings.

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

Expected Gold output: **10,000 bookings**, with no duplicate `booking_id` values.

Run the focused transformation tests from the repository root in a Python environment with PySpark available:

```bash
python -m unittest discover -s tests
```

## 📊 Analytics and dashboard

The repository includes the cleaned exploratory SQL notebook and the dashboard/report artifacts:

- [Live Hotel Analysis Report](https://tusharcodez.github.io/hotel-analysis-project/): interactive hotel portfolio report covering channel revenue, pricing, cancellations, hotel performance, geography, and stay patterns.
- [Exploratory analytics notebook](https://github.com/tusharcodez/hotel-analysis-project/tree/main/notebooks): channel revenue, booking value, OTA/direct pricing, property and city rankings, cancellation analysis, stay patterns, and outlier sensitivity.
- [OTA Dashboard](https://github.com/tusharcodez/hotel-analysis-project/blob/main/assets/DASHBOARD%20(2).png): dashboard export showing headline revenue, bookings, cancellations, city/channel trends, and the hotel leaderboard.

To build the dashboard in Databricks, connect it to `hotel_ota_project.gold.gold_hotel_booking_analytics`. The export is supplied as a reference; dashboard configuration is workspace-specific.

## 🔎 Data quality

**Silver standardization** trims and title-cases labels, maps OTA variants to canonical names, corrects `Jaipurr` to `Jaipur`, assigns `Unknown` to missing city/country/channel values, defaults missing guest counts to 1 and missing rates/discounts/counts to 0, casts prices to `DECIMAL(10,2)`, removes duplicate booking IDs, and drops technical fields such as `_rescued_data` and `cancellation_date`.

Data quality expectations validate booking IDs, dates, status, rate ranges, revenue consistency, and Gold-layer metric integrity. All expectations use warning semantics so questionable records remain available for investigation.

Three bookings have nightly rates of **₹75,000** versus a typical rate near **₹4,200**; two also have direct rates of **₹68,000**. These records are retained, flagged, and considered in rate-sensitive analysis instead of being silently modified or deleted.

## 🛠️ Technology

| Technology | Use |
|---|---|
| Databricks Lakeflow Spark Declarative Pipelines | Declarative pipeline orchestration |
| Auto Loader | Incremental CSV ingestion |
| Unity Catalog | Governance, schemas, and source volume |
| Delta Lake | Reliable table storage |
| PySpark and SQL | Data cleaning, metrics, and analysis |
| Materialized views | Reusable Silver and Gold transformations |
| AI/BI Dashboards | Self-service business intelligence |

---

**Project focus:** Data Engineering · Hospitality Analytics · Business Intelligence · Modern Data Architecture
