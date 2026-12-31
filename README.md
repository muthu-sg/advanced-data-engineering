# Advanced-Data-Engineering

An end-to-end **E-Commerce Data Engineering** portfolio project built with **Python, Apache Spark (PySpark), Databricks, Delta Lake, Unity Catalog, SQL, and GitHub**. The repository demonstrates modern lakehouse engineering patterns across the **Medallion Architecture (Bronze → Silver → Gold)**, progressing from batch ingestion and Auto Loader to Structured Streaming, Delta `MERGE`, Change Data Feed (CDF), Change Data Capture (CDC), and Slowly Changing Dimensions (SCD Type 1 and Type 2).

> **Portfolio Status:** All 19 Databricks notebooks, 4 extracted SQL scripts, 2 Python data generators, 1 local environment verification script, a masked sample CSV dataset, and 4 normalized raw JSON datasets are present in the repository. Orchestration, CI/CD, and automated `pytest` suites are **planned** and not yet implemented (see [Future Development Roadmap](#future-development-roadmap)).

---

## Table of Contents

- [Project Overview](#project-overview)
- [Business Problem & Project Objectives](#business-problem--project-objectives)
- [Implemented Features](#implemented-features)
- [Technology Stack](#technology-stack)
- [End-to-End Architecture](#end-to-end-architecture)
- [Medallion Layer Explanations (Bronze, Silver, Gold)](#medallion-layer-explanations-bronze-silver-gold)
- [Repository Folder Structure](#repository-folder-structure)
- [Databricks Notebook Inventory (19 Notebooks)](#databricks-notebook-inventory-19-notebooks)
- [Python Data Generation Modules & Utilities](#python-data-generation-modules--utilities)
- [Reusable SQL Scripts (4 Scripts)](#reusable-sql-scripts-4-scripts)
- [Sample Dataset Description & Schema](#sample-dataset-description--schema)
- [Data Quality Validation](#data-quality-validation)
- [Customer Data Masking](#customer-data-masking)
- [Databricks Environment & Table Inventory](#databricks-environment--table-inventory)
- [Core Pipeline Patterns](#core-pipeline-patterns)
  - [Batch Ingestion](#batch-ingestion)
  - [Auto Loader & Schema Evolution](#auto-loader--schema-evolution)
  - [Incremental Processing Using Delta MERGE](#incremental-processing-using-delta-merge)
  - [Structured Streaming](#structured-streaming)
  - [Change Data Feed (CDF)](#change-data-feed-cdf)
  - [SCD Type 1 & SCD Type 2](#scd-type-1--scd-type-2)
  - [Incremental CDC with SCD Type 2](#incremental-cdc-with-scd-type-2)
  - [Checkpoint Management & Audit Logging](#checkpoint-management--audit-logging)
  - [Reliability & Recovery Testing](#reliability--recovery-testing)
- [Verified Project Results](#verified-project-results)
- [Installation & Execution Instructions](#installation--execution-instructions)
- [Current Limitations](#current-limitations)
- [Future Development Roadmap](#future-development-roadmap)

---

## Project Overview

E-commerce platforms continuously receive order transactions, product updates, and changing customer attributes (such as city relocations). Handling those workloads reliably requires separating raw ingestion from validated business tables, preventing duplicate records, evolving schemas safely, and tracking historical dimension changes for accurate analytics.

This project implements those patterns in a **Databricks Unity Catalog** lakehouse (`workspace.ecommerce`) using Delta Lake and PySpark. It walks incrementally through:

1. Synthetic e-commerce data generation (CSV for Databricks order pipelines and normalized JSON entities for local/multi-table development).
2. Batch Medallion pipeline (Bronze, Silver, Gold).
3. Incremental file ingestion with **Auto Loader** and schema evolution.
4. Delta **`MERGE`** upsert demonstrations for Silver and Gold tables.
5. **Structured Streaming** with `foreachBatch`, composite SHA-256 deduplication keys, and `trigger(availableNow=True)`.
6. **Delta Change Data Feed (CDF)** for reading versioned row-level changes.
7. **SCD Type 1** (overwrite) and **SCD Type 2** (historical versioning) customer dimensions, culminating in an **incremental CDC + SCD Type 2** workflow with checkpointing, audit logging, and simulated failure/retry validation.

---

## Business Problem & Project Objectives

### Business Problem
An e-commerce analytics team needs accurate revenue reporting across products, cities, and payment methods while retaining customer location history over time. Naive batch overwrites introduce three common problems:
- **Reprocessing inefficiency** when new CSV files arrive incrementally.
- **Duplicate or colliding records** across separately generated order files (e.g., overlapping `order_id` values).
- **Loss of historical context** when customer attributes change (overwriting a customer's city erases where prior orders originated).

### Project Objectives
- Establish a clean **Bronze → Silver → Gold** lakehouse architecture in Unity Catalog.
- Validate ingested records for nulls, duplicates, numeric validity, and financial consistency (`quantity × price = total_amount`).
- Progress from batch ingestion to **Auto Loader**, **Structured Streaming**, and **Delta CDF**.
- Preserve historical customer attribute changes using **SCD Type 2** driven by **CDC**.
- Add **version-based checkpointing** and **audit logging** to track processed ranges, failures, and retries.
- Maintain a clean GitHub portfolio repository with masked sample data and excluded unmasked source CSVs.

---

## Implemented Features

- **Synthetic Data Generation:** Two Python generators using `Faker("en_IN")` — a 10-column CSV order generator (`src/generate_orders.py`) and a modular 4-entity JSON generator (`src/ingestion/generate_data.py`) with deterministic seeding, `Decimal` currency rounding, logging, and built-in validation.
- **Medallion Architecture:** Complete Bronze, Silver, and Gold Delta tables across batch, Auto Loader, streaming, and CDF tracks.
- **Auto Loader Ingestion:** Incremental CSV ingestion from a Unity Catalog Volume using `cloudFiles` with schema inference, `schemaLocation`, `addNewColumns` schema evolution, and `availableNow` triggering.
- **Structured Streaming to Silver:** Streaming reads from Bronze into Silver using `foreachBatch`, `MERGE`, composite SHA-256 `order_key` (`_source_file | order_id`), and streaming checkpoints.
- **Delta Change Data Feed (CDF):** Enabled on `silver_streaming_orders` and `customer_source_cdc` to query versioned row-level changes (`insert`, `update_postimage`, etc.).
- **Slowly Changing Dimensions:** Side-by-side implementations of **SCD Type 1** (in-place overwrite) and **SCD Type 2** (historical row expiration and new current record insertion), including reusable Python functions.
- **Incremental CDC + SCD Type 2:** Version-range CDF reading, duplicate/NULL validation, changed-customer detection, history expiration, new-row insertion, version-based checkpointing, audit table lifecycle (`STARTED`, `FAILED`, `RETRYING`, `SUCCESS`), maintenance-only version handling, and simulated failure/retry testing.
- **Reusable SQL Scripts:** Four extracted SQL scripts under `sql/` for analytics, table inspection, volume creation, and pipeline validation *(not yet independently execution-tested)*.
- **Masked Sample Dataset:** 1,000-row masked sample CSV committed under `data/sample/ecommerce_orders.csv`, while `/data/ecommerce_orders.csv` is excluded via `.gitignore`.

---

## Technology Stack

| Category | Technologies |
| :--- | :--- |
| **Languages** | Python, SQL |
| **Data Processing** | Apache Spark, PySpark, Structured Streaming |
| **Lakehouse Platform** | Databricks (Free Edition), Unity Catalog, Delta Lake |
| **Ingestion & CDC Patterns** | Databricks Auto Loader (`cloudFiles`), Delta `MERGE`, Change Data Feed (CDF), Change Data Capture (CDC) |
| **Data Modeling** | Medallion Architecture (Bronze / Silver / Gold), Slowly Changing Dimensions (SCD Type 1 & Type 2) |
| **Data Generation & Local Libraries** | `Faker`, `pandas`, `numpy`, `pyspark`, `python-dotenv`, `requests`, `pytest` |
| **Version Control & Tooling** | Git, GitHub, Antigravity IDE |

---

## End-to-End Architecture

```mermaid
flowchart LR
    subgraph Sources["Data Generation & Raw Files"]
        GEN["Python Generators (Faker en_IN)"]
        VOL["UC Volume: /Volumes/workspace/ecommerce/raw_orders/"]
        CSV["Local Sample CSV (data/sample/) & Raw JSON (data/raw/)"]
    end

    subgraph Bronze["Bronze Layer (Raw Delta)"]
        B1["bronze_orders (Batch)"]
        B2["bronze_autoloader_orders (Auto Loader + Schema Evolution)"]
    end

    subgraph Silver["Silver Layer (Cleaned & Deduplicated)"]
        S1["silver_orders (Batch)"]
        S2["silver_autoloader_orders (Overwrite / MERGE Demo)"]
        S3["silver_streaming_orders (Structured Streaming + order_key + CDF)"]
    end

    subgraph Gold["Gold Layer (Analytics & Aggregations)"]
        G1["Batch Gold: product, city, payment sales"]
        G2["Auto Loader Gold: product, city, payment sales"]
        G3["Incremental Gold Demo: gold_incremental_product_sales"]
        G4["Streaming Gold (Full Refresh): product, city, payment sales"]
        G5["CDF Gold (Incremental MERGE): gold_cdf_product_sales"]
    end

    subgraph SCD["Customer Dimensions, CDC & Governance"]
        D1["dim_customers (SCD Type 1)"]
        CSRC["customer_source_cdc (CDF Enabled)"]
        D2["dim_customers_scd2 (SCD Type 2)"]
        CP["Checkpoints: cdf_processing_checkpoint / scd2_cdc_checkpoint"]
        AUD["Audit Log: scd2_processing_audit"]
    end

    GEN --> VOL
    GEN --> CSV
    CSV --> B1
    VOL --> B2
    B1 --> S1 --> G1
    B2 --> S2 --> G2
    S2 --> G3
    B2 --> S3 --> G4
    S3 -->|"CDF + Checkpoint"| G5
    CSRC -->|"Incremental CDF"| D2
    CP -.->|"Version Tracking"| D2
    D2 -.->|"Batch Status"| AUD
```

---

## Medallion Layer Explanations (Bronze, Silver, Gold)

| Layer | Purpose | Key Transformations in This Project | Write Patterns Used |
| :--- | :--- | :--- | :--- |
| **Bronze** | Land raw source data with minimal changes plus ingestion metadata for traceability. | Reads CSV orders; adds `_ingestion_timestamp`, `_source` (batch) or `_source_file` (Auto Loader); enables `addNewColumns` schema evolution in Auto Loader. | Batch `overwrite` (`bronze_orders`); Auto Loader streaming `append` with `availableNow` (`bronze_autoloader_orders`). |
| **Silver** | Clean, deduplicate, and enforce business rules so downstream analytics read trustworthy records. | Drops duplicate `order_id`s, removes nulls on key columns, filters `quantity > 0`, `price > 0`, `total_amount > 0`, trims strings (`customer_name`, `city`, `product`), and adds SHA-256 composite `order_key` in the streaming track. | Batch `overwrite`, Delta `MERGE` demonstration (`08_incremental_silver.ipynb`), and Structured Streaming `foreachBatch` `MERGE` (`10_streaming_silver.ipynb`). |
| **Gold** | Serve business-ready aggregations and dimensional views for reporting. | Aggregates orders by `product`, `city`, and `payment_method` (`total_orders`, `total_quantity_sold`, `total_revenue`, averages where implemented). | Full refresh `overwrite` (`04`, `07`, `11`), Delta `MERGE` demonstration (`09`), and CDF-driven incremental `MERGE` (`13`). |

---

## Repository Folder Structure

Actual repository layout (excluding `.git/` and local `.venv/`):

```text
Advanced-Data-Engineering/
│
├── 01_environment_setup.ipynb       # Databricks order generation & basic DQ checks
├── 02_bronze_ingestion.ipynb        # Batch CSV ingestion into Bronze Delta table
├── 03_silver_transformation.ipynb   # Cleaning, deduplication & validation to Silver
├── 04_gold_analytics.ipynb          # Product, city & payment Gold aggregations
├── 05_autoloader_ingestion.ipynb    # Auto Loader ingestion with schema evolution
├── 06_silver_autoloader.ipynb       # Batch cleaning from Auto Loader Bronze to Silver
├── 07_gold_autoloader.ipynb         # Gold aggregations from Auto Loader Silver
├── 08_incremental_silver.ipynb      # Delta MERGE upsert demonstration (Silver)
├── 09_incremental_gold.ipynb        # Delta MERGE aggregation demonstration (Gold)
├── 10_streaming_silver.ipynb        # Structured Streaming Bronze→Silver + order_key
├── 11_gold_streaming.ipynb          # Gold aggregations from streaming Silver (overwrite)
├── 12_enable_cdf.ipynb              # Enable & inspect Delta Change Data Feed
├── 13_gold_cdf.ipynb                # CDF + checkpoint incremental Gold MERGE
├── 14_scd_type1.ipynb               # SCD Type 1 customer dimension
├── 15_scd_type2.ipynb               # SCD Type 2 customer history dimension
├── 16_scd2_automation.ipynb         # Reusable apply_scd2() Python function
├── 17_scd2_with_cdc.ipynb           # CDC-to-SCD Type 2 integration using CDF
├── 18_incremental_cdc_scd2.ipynb    # Incremental CDC + SCD2, checkpoints, audit & recovery
├── generate_new_orders.ipynb        # Generates incremental order CSVs into UC Volume
│
├── sql/
│   ├── 01_business_analytics.sql    # Queries on batch Gold sales tables
│   ├── 02_table_validation.sql      # Table listing & Gold product sales check
│   ├── 03_volume_setup.sql          # Unity Catalog volume creation & description
│   └── 04_pipeline_validation.sql   # Queries on Auto Loader & streaming Gold tables
│
├── src/
│   ├── generate_orders.py           # 10-column order CSV generator (Faker en_IN)
│   ├── ingestion/
│   │   └── generate_data.py         # Normalized 4-entity JSON generator (data/raw/)
│   ├── transformation/              # Reserved (currently empty)
│   └── utilities/                   # Reserved (currently empty)
│
├── data/
│   ├── sample/
│   │   └── ecommerce_orders.csv     # Masked 1,000-row sample CSV (committed)
│   ├── raw/
│   │   ├── customers.json           # 100 generated customer records
│   │   ├── products.json            # 30 generated product records
│   │   ├── orders.json              # 500 generated order records
│   │   └── payments.json            # 500 generated payment records
│   └── processed/                   # Reserved (currently empty)
│
├── config/                          # Reserved (currently empty)
├── notebooks/                       # Reserved (currently empty; notebooks are in root)
├── tests/                           # Reserved for future pytest suites (currently empty)
│
├── verify_env.py                    # Local Python package import verification script
├── requirements.txt                 # Local Python dependency list
├── .gitignore                       # Ignores venvs, caches, logs & /data/ecommerce_orders.csv
└── README.md                        # Project documentation
```

*(Note: All 19 notebooks currently live in the repository root rather than `notebooks/`. Empty local directories such as `notebooks/`, `src/transformation/`, `src/utilities/`, `config/`, `tests/`, and `data/processed/` may not appear on GitHub because Git does not track empty directories.)*

---

## Databricks Notebook Inventory (19 Notebooks)

| # | Notebook | Code Cells | Layer / Pattern | Purpose & Primary Tables |
| :---: | :--- | :---: | :--- | :--- |
| 1 | `01_environment_setup.ipynb` | 5 | Setup / Exploration | Generates 1,000 synthetic orders (attempting to write `/tmp/ecommerce_orders.csv`, which encounters filesystem access restrictions in Databricks), imports `generate_orders()` from `src/generate_orders.py`, and checks missing values and duplicate `order_id`s. |
| 2 | `02_bronze_ingestion.ipynb` | 8 | Bronze (Batch) | Installs `faker`, generates 1,000 orders to Workspace CSV, creates `workspace.ecommerce` schema, adds `_ingestion_timestamp` and `_source`, and writes `bronze_orders` (`overwrite`). |
| 3 | `03_silver_transformation.ipynb` | 7 | Silver (Batch) | Reads `bronze_orders`, drops duplicate `order_id`s, removes null key fields, filters positive quantity/price/total, and writes `silver_orders` (`overwrite`). |
| 4 | `04_gold_analytics.ipynb` | 8 | Gold (Batch) | Aggregates `silver_orders` into `gold_product_sales`, `gold_city_sales`, and `gold_payment_sales` (`overwrite`). |
| 5 | `05_autoloader_ingestion.ipynb` | 14 | Bronze (Auto Loader) | Uses `cloudFiles` to stream CSV files from `/Volumes/workspace/ecommerce/raw_orders/` with `schemaLocation`, `addNewColumns`, checkpoints, and `trigger(availableNow=True)` into `bronze_autoloader_orders`. |
| 6 | `06_silver_autoloader.ipynb` | 4 | Silver (Batch on Auto Loader) | Cleans and deduplicates `bronze_autoloader_orders` and writes `silver_autoloader_orders` (`overwrite`). |
| 7 | `07_gold_autoloader.ipynb` | 7 | Gold (Full Refresh) | Aggregates `silver_autoloader_orders` into `gold_autoloader_product_sales`, `gold_autoloader_city_sales`, and `gold_autoloader_payment_sales` (`overwrite`). |
| 8 | `08_incremental_silver.ipynb` | 5 | Silver (`MERGE` Demo) | Cleans `bronze_autoloader_orders` and demonstrates Delta `MERGE` upserts into `silver_autoloader_orders` on `order_id`. |
| 9 | `09_incremental_gold.ipynb` | 5 | Gold (`MERGE` Demo) | Aggregates `silver_autoloader_orders` by product and demonstrates Delta `MERGE` into `gold_incremental_product_sales`. |
| 10 | `10_streaming_silver.ipynb` | 29 | Silver (Streaming) | Reads `bronze_autoloader_orders` via `readStream`, cleans and adds SHA-256 `order_key` (`_source_file \| order_id`), and merges batches via `foreachBatch` + `trigger(availableNow=True)` into `silver_streaming_orders`. |
| 11 | `11_gold_streaming.ipynb` | 26 | Gold (Full Refresh) | Reads `silver_streaming_orders` and refreshes `gold_streaming_product_sales`, `gold_streaming_city_sales`, and `gold_streaming_payment_sales` via `overwrite`. |
| 12 | `12_enable_cdf.ipynb` | 8 | CDF Enablement | Enables `delta.enableChangeDataFeed = true` on `silver_streaming_orders` and inspects CDF metadata. |
| 13 | `13_gold_cdf.ipynb` | 26 | Gold (CDF + Checkpoint) | Reads incremental version ranges via `readChangeFeed` tracked in `cdf_processing_checkpoint` and merges updates into `gold_cdf_product_sales`. |
| 14 | `14_scd_type1.ipynb` | 4 | Dimension (SCD Type 1) | Builds `dim_customers` and demonstrates in-place attribute overwrites with Delta `MERGE`. |
| 15 | `15_scd_type2.ipynb` | 9 | Dimension (SCD Type 2) | Builds `dim_customers_scd2`, expires old rows (`is_current = false`, sets `effective_end_date`), and inserts new current versions. |
| 16 | `16_scd2_automation.ipynb` | 8 | Dimension (SCD2 Function) | Encapsulates change detection, expiration, and new-version insertion in a reusable `apply_scd2()` Python function. |
| 17 | `17_scd2_with_cdc.ipynb` | 9 | CDC + SCD Type 2 | Creates CDF-enabled `customer_source_cdc`, reads `insert`/`update_postimage` CDF rows, and applies them to `dim_customers_scd2` with `apply_scd2()`. |
| 18 | `18_incremental_cdc_scd2.ipynb` | 85 | Incremental CDC + Reliability | Adds `scd2_cdc_checkpoint` and `scd2_processing_audit`, incremental version-range CDF processing, duplicate/NULL checks, maintenance-only version inspection (version 9), simulated failure/retry lifecycle (`STARTED` → `FAILED` → `RETRYING` → `SUCCESS`), and final SCD2 validation queries. |
| 19 | `generate_new_orders.ipynb` | 3 | Data Generation Utility | Generates batches of 10 new synthetic order CSVs (including runs with offset `order_id`s starting at `100000`) directly into `/Volumes/workspace/ecommerce/raw_orders/` for Auto Loader, streaming, and CDF testing. |

---

## Python Data Generation Modules & Utilities

### 1. `src/generate_orders.py`
Generates the **10-column single-table order dataset** consumed by the Databricks notebooks (`01`, `02`, `generate_new_orders`):
- Uses `Faker("en_IN")`, `pandas`, and `random`.
- Exposes `generate_orders(num_orders=1000)` returning a `pandas.DataFrame` with products (`Laptop`, `Mobile`, `Headphones`, `Keyboard`, `Mouse`), cities (`Chennai`, `Madurai`, `Coimbatore`, `Bangalore`, `Hyderabad`), and payment methods (`UPI`, `Card`, `Cash`).
- Calculates `total_amount = quantity * price` and generates `order_date` within the past 90 days.
- When executed directly (`__main__`), generates 10 orders and saves a timestamped CSV (`orders_cdf_<YYYYMMDD_HHMMSS>.csv`) to `/Volumes/workspace/ecommerce/raw_orders/`.

### 2. `src/ingestion/generate_data.py`
A modular local data generator producing **four normalized, referentially consistent JSON datasets** under `data/raw/` (UTF-8 JSON arrays):
- `customers.json` — 100 records (`customer_id`, `customer_name`, `email`, `city`, `registration_date`).
- `products.json` — 30 records across 5 categories (`Electronics`, `Fashion`, `Home Appliances`, `Books`, `Accessories`).
- `orders.json` — 500 records referencing valid customers/products with `Decimal` rounded `total_amount` and statuses (`PLACED`, `SHIPPED`, `DELIVERED`, `CANCELLED`).
- `payments.json` — 500 records (1-to-1 with orders) with status aligned to order lifecycle.
- Includes deterministic seeding (`RANDOM_SEED = 42`), structured logging, `OSError`/`TypeError` handling, and internal `validate_datasets()` assertions.

### 3. `verify_env.py`
Local environment smoke-test script that checks imports and installed versions for all 7 packages listed in `requirements.txt` (`pyspark`, `pandas`, `numpy`, `faker`, `python-dotenv`, `requests`, `pytest`).

---

## Reusable SQL Scripts (4 Scripts)

> **Verification Note:** These four SQL scripts were extracted into `sql/` and **have not yet been independently execution-tested** as standalone scripts.

| Script | Purpose | Objects Referenced |
| :--- | :--- | :--- |
| `sql/01_business_analytics.sql` | Business revenue queries ordered by `total_revenue DESC` across products, cities, and payment methods. | `gold_product_sales`, `gold_city_sales`, `gold_payment_sales` |
| `sql/02_table_validation.sql` | Lists all tables in the schema and selects from `gold_product_sales`. | `workspace.ecommerce`, `gold_product_sales` |
| `sql/03_volume_setup.sql` | Creates the `raw_orders` and `checkpoints` Unity Catalog Volumes (`IF NOT EXISTS`) and describes `raw_orders`. | `workspace.ecommerce.raw_orders`, `workspace.ecommerce.checkpoints` |
| `sql/04_pipeline_validation.sql` | Queries all Auto Loader and Streaming Gold sales tables for side-by-side inspection. | `gold_autoloader_*_sales`, `gold_streaming_*_sales` |

---

## Sample Dataset Description & Schema

### Committed Masked Sample Dataset: `data/sample/ecommerce_orders.csv`
- **Rows:** `1,000`
- **Columns:** `10`
- **Date range (verified in sample CSV):** `2026-09-30 08:18:45` to `2026-12-29 04:04:00`
- **Domain values (verified in sample CSV):**
  - **Products:** `Headphones`, `Keyboard`, `Laptop`, `Mobile`, `Mouse`
  - **Cities:** `Bangalore`, `Chennai`, `Coimbatore`, `Hyderabad`, `Madurai`
  - **Payment methods:** `Card`, `Cash`, `UPI`

| Column | Description | Example (Masked) |
| :--- | :--- | :--- |
| `order_id` | Unique order identifier | `1` |
| `customer_name` | Masked customer identifier | `Customer_0001` |
| `customer_email` | Masked placeholder email | `customer0001@example.com` |
| `product` | Ordered product name | `Laptop` |
| `quantity` | Units ordered (`1`–`5`) | `4` |
| `price` | Unit price | `7624` |
| `total_amount` | Line total (`quantity × price`) | `30496` |
| `city` | Customer city | `Bangalore` |
| `payment_method` | Payment mode | `Card` |
| `order_date` | Order timestamp | `2026-11-17 04:39:37.673433` |

*(The repository also stores the 4 normalized JSON datasets under `data/raw/` produced by `src/ingestion/generate_data.py` — separate from the 10-column Databricks order CSV pipeline.)*

---

## Data Quality Validation

The **six data quality checks** were performed on the **original generated dataset** (`/data/ecommerce_orders.csv`, excluded from Git via `.gitignore`):

| Check | Expected | Result | Status |
| :--- | :--- | ---: | :---: |
| Total records | 1,000 | `1,000` | PASS |
| Total columns | 10 | `10` | PASS |
| Missing values | 0 | `0` | PASS |
| Duplicate `order_id`s | 0 | `0` | PASS |
| Invalid quantities (`<= 0`) | 0 | `0` | PASS |
| Invalid prices (`<= 0`) | 0 | `0` | PASS |
| Incorrect `total_amount` (`quantity × price != total_amount`) | 0 | `0` | PASS |
| Invalid numeric records | 0 | `0` | PASS |

**Data quality checks summary (original generated dataset):** **6/6 passed.**

---

## Customer Data Masking

To avoid publishing unmasked Faker-generated names and email addresses in the sample CSV committed to GitHub, the **five masking validation checks** were performed on the **masked sample dataset** (`data/sample/ecommerce_orders.csv`):

- `customer_name` values were replaced with deterministic `Customer_0001`-style identifiers (`1,000/1,000` match `^Customer_\d{4}$` in `data/sample/ecommerce_orders.csv`).
- `customer_email` values were replaced with `customer0001@example.com`-style addresses (`1,000/1,000` match `^customer\d{4}@example\.com$`).
- The original unmasked dataset (`/data/ecommerce_orders.csv`) is excluded from Git via `.gitignore`.
- Record count (`1,000`), order attributes (`order_id`, `product`, `quantity`, `price`, `total_amount`, `city`, `payment_method`, `order_date`), and the original local dataset were preserved.
- **Masking validation (masked sample dataset):** **5/5 passed.**

> **Important Caveat:** These checks confirm the applied formatting and preservation rules only. They do **not** establish complete anonymization (e.g., against re-identification via quasi-identifiers) or independently verified data provenance.

---

## Databricks Environment & Table Inventory

### Environment
- **Catalog:** `workspace`
- **Schema:** `ecommerce`
- **Unity Catalog Volumes:**
  - `/Volumes/workspace/ecommerce/raw_orders/` — landing zone for incremental order CSVs
  - `/Volumes/workspace/ecommerce/checkpoints/` — streaming checkpoint and schema storage
    - `.../checkpoints/schema/` — Auto Loader schema evolution metadata
    - `.../checkpoints/autoloader/` — initial Auto Loader checkpoint path
    - `.../checkpoints/autoloader_bronze_table/` — Auto Loader Bronze table checkpoint path
    - `.../checkpoints/silver_streaming/` — Structured Streaming Silver checkpoint path
    - `.../checkpoints/silver_streaming_orderkey/` — Structured Streaming checkpoint path after adding `order_key`

### Delta Tables (22 Tables in `workspace.ecommerce`)

#### Bronze Layer (2)
- `workspace.ecommerce.bronze_orders`
- `workspace.ecommerce.bronze_autoloader_orders`

#### Silver Layer (3)
- `workspace.ecommerce.silver_orders`
- `workspace.ecommerce.silver_autoloader_orders`
- `workspace.ecommerce.silver_streaming_orders` *(CDF enabled; includes composite `order_key`)*

#### Gold Layer (11)
- `workspace.ecommerce.gold_product_sales`
- `workspace.ecommerce.gold_city_sales`
- `workspace.ecommerce.gold_payment_sales`
- `workspace.ecommerce.gold_autoloader_product_sales`
- `workspace.ecommerce.gold_autoloader_city_sales`
- `workspace.ecommerce.gold_autoloader_payment_sales`
- `workspace.ecommerce.gold_incremental_product_sales`
- `workspace.ecommerce.gold_streaming_product_sales`
- `workspace.ecommerce.gold_streaming_city_sales`
- `workspace.ecommerce.gold_streaming_payment_sales`
- `workspace.ecommerce.gold_cdf_product_sales`

#### Customer Dimensions & CDC (3)
- `workspace.ecommerce.dim_customers` *(SCD Type 1)*
- `workspace.ecommerce.dim_customers_scd2` *(SCD Type 2)*
- `workspace.ecommerce.customer_source_cdc` *(CDC source, CDF enabled)*

#### Checkpoint & Audit (3)
- `workspace.ecommerce.cdf_processing_checkpoint`
- `workspace.ecommerce.scd2_cdc_checkpoint`
- `workspace.ecommerce.scd2_processing_audit`

---

## Core Pipeline Patterns

### Batch Ingestion
`02_bronze_ingestion.ipynb` → `03_silver_transformation.ipynb` → `04_gold_analytics.ipynb` establishes the baseline Medallion pipeline by generating 1,000 orders into a CSV, tagging rows with `_ingestion_timestamp` and `_source`, filtering invalid/duplicate rows in Silver, and writing product, city, and payment aggregations with `mode("overwrite")`.

### Auto Loader & Schema Evolution
`05_autoloader_ingestion.ipynb` uses Databricks Auto Loader (`cloudFiles`) on `/Volumes/workspace/ecommerce/raw_orders/` with:
- `cloudFiles.format = "csv"`
- `cloudFiles.schemaLocation = "/Volumes/workspace/ecommerce/checkpoints/schema/"`
- `cloudFiles.schemaEvolutionMode = "addNewColumns"`
- `checkpointLocation = "/Volumes/workspace/ecommerce/checkpoints/autoloader_bronze_table/"`
- `trigger(availableNow=True)` for incremental batch-style execution without an always-on cluster.

### Incremental Processing Using Delta MERGE
It is important to distinguish **Delta `MERGE` upsert demonstrations** from **true incremental source processing**:
- **`08_incremental_silver.ipynb` & `09_incremental_gold.ipynb` (MERGE Demonstrations):** Both notebooks apply Delta `MERGE` to the target table, **but they read the full upstream table** (`bronze_autoloader_orders` / `silver_autoloader_orders`) rather than only newly changed rows.
- **`13_gold_cdf.ipynb` & `18_incremental_cdc_scd2.ipynb` (Incremental Source Processing):** Both read only **unprocessed Delta CDF version ranges** (`last_processed_version + 1` through `latest_version`) using dedicated checkpoint tables.
- **`04`, `07`, and `11` (Full Refreshes):** Batch, Auto Loader, and Streaming Gold analytics tables in these notebooks all use `.mode("overwrite")` to recompute aggregates from Silver.

### Structured Streaming
`10_streaming_silver.ipynb` consumes `bronze_autoloader_orders` via `spark.readStream.table(...)` and writes into `silver_streaming_orders` via `foreachBatch(merge_to_silver)` and `trigger(availableNow=True)`. Because separately generated CSV files can reuse numeric `order_id`s, the notebook introduces a deterministic SHA-256 composite key:

```text
order_key = sha2(concat_ws("|", coalesce(_source_file, ""), order_id), 256)
```

### Change Data Feed (CDF)
`12_enable_cdf.ipynb` enables `delta.enableChangeDataFeed = true` on `silver_streaming_orders`, and `13_gold_cdf.ipynb` reads row-level changes (`readChangeFeed = true`) bounded by `cdf_processing_checkpoint` to merge incremental product sales updates into `gold_cdf_product_sales`.

### SCD Type 1 & SCD Type 2
- **SCD Type 1 (`14_scd_type1.ipynb`):** Updates `dim_customers` in place on `customer_id`, discarding previous attribute values.
- **SCD Type 2 (`15_scd_type2.ipynb` & `16_scd2_automation.ipynb`):** Tracks full customer history in `dim_customers_scd2` using `effective_start_date`, `effective_end_date`, and `is_current`. Changed records expire the active row and insert a new current row. Notebook `16` refactors this logic into a reusable `apply_scd2()` function.

### Incremental CDC with SCD Type 2
`17_scd2_with_cdc.ipynb` and `18_incremental_cdc_scd2.ipynb` connect a CDF-enabled source table (`customer_source_cdc`) to `dim_customers_scd2`:

```mermaid
flowchart TD
    A["Read last_processed_version from scd2_cdc_checkpoint"] --> B["Find latest version via DESCRIBE HISTORY customer_source_cdc"]
    B --> C["Read CDF range (startingVersion to endingVersion)"]
    C --> D{"CDC records > 0?"}
    D -->|"No (e.g., maintenance-only v9)"| E["Log / advance checkpoint safely"]
    D -->|"Yes"| F["Filter insert & update_postimage rows"]
    F --> G["Validate NULL customer_ids & duplicates"]
    G --> H["Detect new & changed customers vs is_current = true"]
    H --> I["Expire old SCD2 rows (separate transaction)"]
    I --> J["Insert new current SCD2 rows (separate transaction)"]
    J --> K["Update scd2_cdc_checkpoint (separate transaction)"]
    K --> L["Record status in scd2_processing_audit (separate transaction)"]
```

### Checkpoint Management & Audit Logging
- **Checkpoint Table (`workspace.ecommerce.scd2_cdc_checkpoint`):** Tracks `pipeline_name`, `last_processed_version`, and `updated_at`.
- **Audit Table (`workspace.ecommerce.scd2_processing_audit`):** Tracks `pipeline_name`, `start_version`, `end_version`, `processed_records`, `processing_status`, `processed_at`, and `batch_id` (added via `ALTER TABLE`).
- **Transaction Boundary Note:** SCD2 expiration/insert updates, checkpoint updates, and audit log inserts/updates execute as **separate Delta transactions**, not inside a single atomic multi-table transaction. Accordingly, this project does **not** claim production-grade exactly-once guarantees.

### Reliability & Recovery Testing
Notebook `18_incremental_cdc_scd2.ipynb` validates recovery patterns through targeted **simulated and manual test scenarios** (rather than automated production recovery):
- **Duplicate-processing check:** Verified in the tested scenario that re-running against already-processed state does not duplicate active rows.
- **Maintenance-only version handling:** Confirmed that version `9` of `customer_source_cdc` contained zero CDC records before advancing the checkpoint from `8` to `9`.
- **Simulated failure & retry lifecycle:** Tested audit status transitions (`STARTED` → `FAILED` → `RETRYING` → `SUCCESS`) using a **simulated batch** (`customer_scd2_8_9_5edd1e46`) that raised `RuntimeError("Simulated CDC processing failure")` — this demonstrates status-tracking logic, **not** automated retry orchestration or production-grade exactly-once processing.
- **Customer relocation test:** Tracked customer **Arun** (`customer_id = 2`) moving from **Madurai** to **Bangalore**, preserving the expired historical record and inserting the new current record.

---

## Verified Project Results

### Sample Dataset & Masking

| Validation Area | Dataset Tested | Result |
| :--- | :--- | :--- |
| Sample CSV dimensions | `data/sample/ecommerce_orders.csv` | `1,000` rows × `10` columns |
| Data quality checks | Original generated dataset (`/data/ecommerce_orders.csv`, gitignored) | **6/6 passed** (`0` missing, `0` duplicate IDs, `0` invalid qty/price/totals/numeric records) |
| Masking checks | Masked sample dataset (`data/sample/ecommerce_orders.csv`) | **5/5 passed** (`Customer_0001` & `customer0001@example.com` formatting; counts & order data preserved; original CSV excluded via `.gitignore`) |

### SCD Type 2 Final State (`workspace.ecommerce.dim_customers_scd2`)

*(Metrics verified during Databricks execution; notebook cell outputs are not embedded in the exported `.ipynb` source files in this repository.)*

| Metric | Verified Result |
| :--- | ---: |
| Total customers | `6` |
| Total historical + current records | `15` |
| Current records (`is_current = true`) | `6` |
| Expired records (`is_current = false`) | `9` |
| Latest processed source version | `9` |
| Exactly one current record per customer | Verified |
| Historical record preservation | Verified (including Arun: Madurai → Bangalore) |
| Duplicate-processing validation | Passed in the tested scenario |
| Maintenance-only version 9 CDC records | `0` |
| Failure & retry audit transitions | Tested via simulated batch |

---

## Installation & Execution Instructions

### Local Python Setup (Data Generators & Verification)

1. **Clone the repository:**
   ```bash
   git clone https://github.com/muthu-sg/advanced-data-engineering.git
   cd advanced-data-engineering
   ```

2. **Create and activate a virtual environment:**
   - **Windows (PowerShell):**
     ```powershell
     python -m venv .venv
     .\.venv\Scripts\Activate.ps1
     ```
   - **macOS / Linux:**
     ```bash
     python3 -m venv .venv
     source .venv/bin/activate
     ```

3. **Install dependencies:**
   ```bash
   python -m pip install --upgrade pip
   python -m pip install -r requirements.txt
   ```

4. **Verify package imports:**
   ```bash
   python verify_env.py
   ```

5. **Run the modular normalized JSON generator (writes to `data/raw/`):**
   ```bash
   python src/ingestion/generate_data.py
   ```

### Running the Databricks Notebooks

1. Link this repository in Databricks via **Workspace → Git folders**.
2. Ensure Unity Catalog schema `workspace.ecommerce` and volumes `raw_orders` and `checkpoints` exist (`sql/03_volume_setup.sql`).
3. Update any hardcoded Workspace paths (e.g., `/Workspace/Users/<user>/advanced-data-engineering/src`) to match your Databricks workspace location.
4. Use supported **Workspace** paths or **Unity Catalog Volume** paths (e.g., `/Volumes/workspace/ecommerce/raw_orders/`) for reading and writing files, rather than `/tmp/`, which encountered filesystem access restrictions in the Databricks environment.

> **Warning — Do Not Run All Notebooks Blindly in Sequence:** Several notebooks are interactive demonstrations containing **destructive or state-changing cells** (`mode("overwrite")`, `TRUNCATE`, hardcoded `UPDATE` statements on checkpoint versions, `ALTER TABLE`, simulated `RuntimeError` cells, and test data merges). Always review individual cells before executing them against shared tables.

---

## Current Limitations

- **Hardcoded user workspace paths:** Several notebooks reference a specific Databricks user directory (`/Workspace/Users/...`) when importing `src/generate_orders.py`.
- **Databricks `/tmp/` write restriction:** Writing to `/tmp/` (as attempted in `01_environment_setup.ipynb`) encountered a filesystem access restriction in the Databricks environment; use supported Workspace or Unity Catalog Volume paths instead.
- **Notebooks stored at repository root:** All 19 `.ipynb` files reside in the root directory while `notebooks/` remains empty (and empty local directories are not tracked by Git).
- **No atomic cross-table transactions:** In `18_incremental_cdc_scd2.ipynb`, SCD2 updates, checkpoint advances, and audit log writes run in separate Delta transactions; failure/retry testing uses a simulated batch, and this is **not** a production-grade exactly-once pipeline.
- **Full-refresh Gold layers:** `04_gold_analytics.ipynb`, `07_gold_autoloader.ipynb`, and `11_gold_streaming.ipynb` overwrite Gold tables instead of updating incrementally.
- **MERGE demos read full sources:** `08_incremental_silver.ipynb` and `09_incremental_gold.ipynb` demonstrate Delta `MERGE` syntax but scan the entire upstream table rather than only deltas.
- **Untested extracted SQL scripts:** The 4 files in `sql/` have not yet been independently execution-tested.
- **Manual notebook execution:** There is no automated orchestration, scheduling, or CI/CD pipeline yet.
- **Two separate synthetic schemas:** The Databricks notebooks consume the 10-column CSV order schema (`src/generate_orders.py`), while `src/ingestion/generate_data.py` generates a separate 4-entity normalized JSON schema in `data/raw/`.
- **Unpinned Python dependencies:** Because `requirements.txt` does not pin exact package versions, fresh environments may install newer major releases (for example, newer `pandas` or `pyspark` versions) that carry a potential compatibility risk—such as PySpark interop warnings or breaking changes in `.toPandas()` or Pandas UDFs—depending on the versions resolved at install time.

---

## Future Development Roadmap

The following capabilities are **planned and not yet implemented**:

1. **Databricks Lakeflow Jobs orchestration** — chain Bronze, Silver, Gold, and CDC/SCD2 tasks into repeatable workflows.
2. **Automated pipeline scheduling** — replace manual notebook runs with scheduled triggers.
3. **Automated retry and recovery** — productionize failure handling beyond simulated batch tests and guard cross-step consistency.
4. **Automated data quality tests using `pytest`** — add unit and transformation test suites under `tests/`.
5. **Centralized configuration management** — move catalog, schema, volume paths, and environment settings into `config/` and `.env` (removing hardcoded paths).
6. **GitHub Actions CI/CD** — automate linting, tests, and deployment validation on pull requests.
7. **Pipeline monitoring and alerting** — surface audit table failures, data freshness issues, and row-count anomalies.
8. **Business analytics dashboard** — build BI dashboards on top of the Gold layer and SCD Type 2 customer history.
9. **Performance optimization** — evaluate partitioning, Z-Ordering / Liquid Clustering, file compaction, and replacing full-refresh Gold overwrites with incremental CDF updates.
