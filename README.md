# ✈️ US Flight On-Time Performance Analysis

> An end-to-end Big Data pipeline that ingests raw BTS flight CSVs, processes them through a **Bronze → Silver → Gold** medallion architecture on **Databricks + S3**, and loads aggregated KPIs into **Snowflake** for reporting.

---

## 📋 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture Diagram](#-architecture-diagram)
- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [Phase Breakdown](#-phase-breakdown)
  - [Phase 0 — Data Ingestion (Download + S3 Upload)](#phase-0--data-ingestion-download--s3-upload)
  - [Phase 1 — Bronze Layer (Raw → Delta)](#phase-1--bronze-layer-raw--delta)
  - [Phase 2 — Silver Layer (Clean + Enrich)](#phase-2--silver-layer-clean--enrich)
  - [Phase 3 — Gold Layer (Aggregations + KPIs)](#phase-3--gold-layer-aggregations--kpis)
  - [Phase 4 — Snowflake Setup (Load + Query)](#phase-4--snowflake-setup-load--query)
- [Gold Tables Reference](#-gold-tables-reference)
- [Cost Summary](#-cost-summary)
- [Setup & How to Run](#-setup--how-to-run)

---

## 🗂 Project Overview

This project analyzes **US domestic flight performance** data sourced from the Bureau of Transportation Statistics (BTS). The pipeline covers years **2021 and 2022** (~6 months of data, millions of rows) and produces 4 Gold-layer aggregation tables used for airline KPI reporting, delay analysis, route performance, and airport departure metrics.

**Data Source:** [BTS On-Time Reporting](https://transtats.bts.gov/PREZIP/)

---

## 🏗 Architecture Diagram

```
BTS Website
    │
    ▼
Phase 0: Download ZIP → Extract CSV → Upload to S3
    │
    ▼
S3 Raw Layer  (s3://mahi-project/year=YYYY/month=MM/)
    │
    ▼
Phase 1: Bronze Layer  (Databricks — Delta Lake)
    │   • Schema enforcement
    │   • 36-column selection
    │   • DQ flags (nulls, delay range, domestic, same origin-dest)
    │   • Partition by year/month
    ▼
s3://mahi-project/bronze/
    │
    ▼
Phase 2: Silver Layer  (Databricks — PySpark Transformations)
    │   • Deduplication (row_number window)
    │   • Time conversion (HHMM → minutes)
    │   • Boolean flags (is_cancelled, is_diverted, etc.)
    │   • Delay bucketing
    │   • Feature engineering (flight_year/month/quarter)
    │   • UDFs: char extraction, Haversine distance
    │   • Cancellation code mapping
    ▼
s3://mahi-project/silver/flight_data
    │
    ▼
Phase 3: Gold Layer  (Databricks — Aggregations)
    │   • monthly_airline_kpi
    │   • gold_route_kpi
    │   • gold_airport_departure_kpi
    │   • delay_cause_table
    ▼
s3://mahi-project/gold/
    │
    ▼
Phase 4: Snowflake  (External Stage + Snowpipe)
    │   • Parquet ingestion via S3 integration
    │   • AUTO_INGEST Snowpipes
    │   • Time Travel (10-day retention)
    ▼
Reporting / BI Dashboards
```

---

## 🛠 Tech Stack

| Tool | Purpose |
|---|---|
| **Python 3** | Data download, S3 upload scripts |
| **Apache Spark / PySpark** | Large-scale data processing on Databricks |
| **Delta Lake** | ACID-compliant storage format |
| **AWS S3** | Data lake storage (raw, bronze, silver, gold layers) |
| **AWS IAM** | Role-based access for Snowflake-S3 integration |
| **Databricks** | Managed Spark cluster & notebooks |
| **Snowflake** | Cloud data warehouse for final analytics |
| **Snowpipe** | Auto-ingest of Parquet files from S3 |

---

## 📁 Project Structure

```
airport-flight-analysis/
│
├── code/
│   ├── phase0_download_data.py        # Download BTS ZIPs & extract CSVs
│   └── phase0_upload_s3.py            # Upload CSVs to S3 with partitioning
│
├── notebooks/
│   ├── phase1_bronze_layer.py         # Databricks: raw CSV → Bronze Delta
│   ├── phase2_silver_layer.py         # Databricks: deduplicate, transform, enrich
│   ├── phase3_gold_snowflake.py       # Databricks: build 4 Gold aggregations
│   └── phase4_snowflake_setup.sql     # Snowflake DDL: DB, schema, stages, pipes
│
└── README.md
```

---

## 🔄 Phase Breakdown

---

### Phase 0 — Data Ingestion (Download + S3 Upload)

> **Days 1–3 | Files:** `phase0_download_data.py`, `phase0_upload_s3.py`

**Goal:** Pull raw flight data from the BTS website and land it in S3 with a clean partition structure.

#### Step 1 — Download

```python
# Downloads ZIP files for each year/month from BTS, extracts the CSV
download_one_month(year=2021, month=1, save_folder="./downloaded_files")
```

- Iterates over years `[2021, 2022]` and months `1–3`
- Downloads each monthly ZIP file via `requests` with streaming (1 MB chunks)
- Extracts the inner CSV and removes the ZIP to save disk space
- Performs a quick **row count check** — warns if file has fewer than 400,000 rows
- Skips already-downloaded files to avoid re-downloading

#### Step 2 — Upload to S3

```python
# Uploads with partition path: year=2021/month=01/filename.csv
upload_file_s3(local_file, year=2021, month=1)
```

- Reads all CSVs from `./downloaded_files/`
- Parses `year` and `month` from the filename
- Uploads each file to `s3://mahi-project/year={Y}/month={MM}/`

---

### Phase 1 — Bronze Layer (Raw → Delta)

> **Day 4 | Notebook:** `phase1_bronze_layer.py`

**Goal:** Read raw CSVs from S3, enforce schema, add data quality flags, and write to Delta Lake.

#### Key Steps

**1. Schema Definition**
- Defines a strict 110-column PySpark `StructType` schema
- Intentional type mismatch on `Flight_Number_Reporting_Airline` (IntegerType instead of StringType) — for DQ demonstration

**2. Data Load**
```python
df_full = spark.read.format("csv") \
    .schema(schema) \
    .load(["s3://mahi-project/year=2021/*", "s3://mahi-project/year=2022/*"])
```

**3. Column Selection**
- Narrows down from 110 columns to 36 key columns including `_corrupt_record`

**4. Null Analysis**
- Counts null % for key columns: `Distance`, `DepDelay`, `Reporting_Airline`, `Origin`, `Cancelled`, `Dest`
- Creates `*_null` flag columns for `FlightDate`, `Reporting_Airline`, `Origin`, `Dest`

**5. Data Quality Flags**

| Flag Column | Logic |
|---|---|
| `dep_delay_flag` | 1 if DepDelay outside [-120, 1440] range |
| `same_origin_destination` | 1 if Origin == Dest |
| `is_domestic_flag` | 1 if Distance outside [1, 10000] miles |

**6. Write to Bronze**
```python
df_final.write.format("delta").partitionBy("year", "month") \
    .save("s3://mahi-project/bronze/")
```
- Registers as `flight_analytics.bronze_flights` in Databricks metastore

---

### Phase 2 — Silver Layer (Clean + Enrich)

> **Days 5–8 | Notebook:** `phase2_silver_layer.py`

**Goal:** Deduplicate, clean, and enrich the Bronze data into a reliable analytical dataset.

#### Day 5 — DQ Filtering
- Reads Bronze Delta table
- Adds `flightnull` and `originnull` indicator columns
- Combines into `total_nulls` and flags rows with `data_clean = 1`
- Filters to keep only clean rows, drops helper columns

#### Day 6 — Deduplication & Feature Engineering
- **Deduplication** using `row_number()` window partitioned by `FlightDate + Airline + FlightNum + Origin + Dest`
- **Time conversion** — custom function `hours_to_minute()` converts HHMM integers to minutes
- **Boolean flags:**
  - `is_cancelled`, `is_diverted`
  - `is_departure_delay`, `is_arrival_delayed`
- **Delay bucketing** — `arrival_delay_category_bucket`:
  - `cancelled` → `early` → `on time` → `minor delay` → `major delay` → `severe delay`
- **Date features** — extracts `flight_year`, `flight_month`, `flight_quarter`, `day_of_week`
- **Standardization** — uppercases `airline_code`, `origin_code`, `destination_code`
- **Cancellation mapping:**
  ```python
  {"A": "carrier", "B": "weather", "C": "national_security", "D": "security_concern"}
  ```
- Writes to `s3://mahi-project/silver/flight_data` (Delta format)

#### Day 7 — Joins & Window Functions Demo
- Demonstrates `normal_join` vs `broadcast_join` with airport reference data
- Shows multiple window partitioning strategies for deduplication
- Adds `load_timestamp` using `current_timestamp()`

#### Day 8 — UDFs & Geospatial Enrichment
- **Custom UDF** `extract_chars` — pulls characters at positions 0, 3, 6 from flight number
- **Double join** with airport reference table to get origin & destination coordinates
- **Haversine UDF** — calculates great-circle distance (km) between two lat/lon points
- Writes enriched data to `s3://mahi-project/gold/flight_final` (Delta, partitioned by year/month)
- Sets `delta.dataSkippingNumIndexedCols = 5` for query optimization

---

### Phase 3 — Gold Layer (Aggregations + KPIs)

> **Days 9–10 | Notebook:** `phase3_gold_snowflake.py`

**Goal:** Build 4 business-ready aggregation tables from Silver data.

#### Table 1: `monthly_airline_kpi` (Day 9)

Grouped by `flight_year`, `flight_month`, `airline_code`, `Reporting_Airline`

| KPI Column | Description |
|---|---|
| `total_flights` | Total flight count |
| `delayed_flights` | Flights with ArrDelay > 0 |
| `cancelled_flights` | Cancelled flight count |
| `median_delay` | Median arrival delay (percentile_approx) |
| `on_time_flights` | Not cancelled + not delayed |
| `pct_cancelled` | % of flights cancelled |
| `avg_carrier_delay` | Average carrier-caused delay |
| `avg_weather_delay` | Average weather delay |
| `avg_security_delay` | Average security delay |
| `on_time_percentage` | on_time / total * 100 |
| `monthly_rank` | Rank by avg arrival delay within each month |

#### Table 2: `gold_route_kpi` (Day 10)

Grouped by `flight_year`, `route` (`Origin-Dest`), `origin_code`, `destination_code`

| KPI Column | Description |
|---|---|
| `total_flights` | Flights on this route |
| `avg_arrival_delay` | Average arrival delay |
| `avg_distance` | Average route distance |
| `total_delayed_flights` | Flights with delay > 0 |
| `on_time_flights` | Not cancelled + delay ≤ 0 |
| `total_airlines` | Distinct airlines on route |
| `on_time_airline_percentage` | On-time % |

#### Table 3: `gold_airport_departure_kpi`

Joined with airport reference data; grouped by year, month, origin airport

| KPI Column | Description |
|---|---|
| `total_departures` | Total departing flights |
| `total_cancelled_departures` | Cancelled flights |
| `avg_departure_delay` | Average dep delay |
| `on_time_departures` | Not cancelled + DepDelay ≤ 0 |
| `avg_air_time` | Average air time |
| `on_time_percentage` | On-time % |
| `year_month` | Combined YYYY-M string |

#### Table 4: `delay_cause_table`

Grouped by `flight_year`, `flight_month`, `airline_code` (only delayed, non-cancelled flights)

| KPI Column | Description |
|---|---|
| `total_minute_delay` | Total delay minutes |
| `total_weather_delay_minute` | Weather-caused delay |
| `total_security_delay` | Security-caused delay |
| `total_nas_delay` | NAS (Air Traffic)-caused delay |
| `total_late_aircraft_delay` | Late aircraft delay |
| `weather_delay_pct` | Weather share of total delay % |
| `security_delay_pct` | Security share % |
| `nas_delay_pct` | NAS share % |
| `late_aircraft_delay_pct` | Late aircraft share % |

---

### Phase 4 — Snowflake Setup (Load + Query)

> **Day 11 | File:** `phase4_snowflake_setup.sql`

**Goal:** Create Snowflake infrastructure and ingest Gold Parquet files via Snowpipe.

#### Setup Steps

```sql
-- 1. Create database & schema
CREATE DATABASE FLIGHT_ANALYSIS;
CREATE SCHEMA STAGING;

-- 2. S3 Storage Integration
CREATE OR REPLACE STORAGE INTEGRATION s3_flight_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = S3
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::189993504348:role/mahi'
  STORAGE_ALLOWED_LOCATIONS = ('s3://mahi-project/gold/');

-- 3. Parquet file format
CREATE OR REPLACE FILE FORMAT parquet_format TYPE = PARQUET;

-- 4. External stage pointing to Gold S3
CREATE OR REPLACE STAGE gold_stage_s3
  URL = 's3://mahi-project/gold/'
  STORAGE_INTEGRATION = s3_flight_integration
  FILE_FORMAT = parquet_format;
```

#### Snowpipe Auto-Ingest

All 4 Gold tables have corresponding **AUTO_INGEST Snowpipes** that automatically load new Parquet files as they arrive in S3:

```sql
CREATE OR REPLACE PIPE gold_airline_pipe AUTO_INGEST = TRUE AS
  COPY INTO monthly_airline_kpi FROM @gold_stage_s3/airline/ ...;
```

**Pipes created:**
- `gold_airline_pipe` → `monthly_airline_kpi`
- `gold_route_pipe` → `gold_route_kpi`
- `gold_airport_pipe` → `gold_airport_departure_kpi`
- `gold_delay_cause_pipe` → `delay_cause_table`

#### Time Travel

All Gold tables are configured with 10-day data retention:
```sql
ALTER TABLE monthly_airline_kpi SET DATA_RETENTION_TIME_IN_DAYS = 10;
```

---

## 📊 Gold Tables Reference

| Table | Granularity | Primary Use Case |
|---|---|---|
| `monthly_airline_kpi` | Year × Month × Airline | Airline performance ranking |
| `gold_route_kpi` | Year × Route | Best/worst routes analysis |
| `gold_airport_departure_kpi` | Year × Month × Airport | Airport operational metrics |
| `delay_cause_table` | Year × Month × Airline | Delay root cause analysis |

---

## 💰 Cost Summary

| Platform | Tier | Estimated Cost | Free Limit |
|---|---|---|---|
| Amazon S3 | Free tier | $0–$2/month | 5 GB storage |
| Databricks | Community Edition | $0 | Free cluster |
| Snowflake | Trial | $0 | 30-day / $400 credits |
| BTS Data | Public | $0 | Unlimited |

---

## ⚙️ Setup & How to Run

### Prerequisites

```bash
pip install boto3 requests pyspark
```

### Step 1 — Configure AWS credentials

```bash
aws configure
# Enter: Access Key, Secret Key, region: ap-south-1
```

### Step 2 — Download BTS Data

```bash
python code/phase0_download_data.py
# Downloads to ./downloaded_files/
```

### Step 3 — Upload to S3

```bash
python code/phase0_upload_s3.py
# Uploads all CSVs from ./downloaded_files/ to s3://mahi-project/
```

### Step 4 — Run Databricks Notebooks (in order)

```
1. notebooks/phase1_bronze_layer.py    → Creates bronze/ Delta table
2. notebooks/phase2_silver_layer.py    → Creates silver/flight_data Delta table
3. notebooks/phase3_gold_snowflake.py  → Creates 4 Gold Delta tables
```

### Step 5 — Snowflake Setup

Run `notebooks/phase4_snowflake_setup.sql` in your Snowflake worksheet:
- Creates DB, schema, integration, stage, tables, and pipes
- Run `SHOW PIPES;` and `SELECT SYSTEM$PIPE_STATUS('gold_airline_pipe');` to verify

---

## 👨‍💻 Author

Built as part of the **Big Data – Batch 2** course at **[RegEx]* Software Services**, Jaipur.

---

> 💡 **Note:** All data is publicly available from the US Department of Transportation. This project is for educational purposes.
