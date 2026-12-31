# Advanced-Data-Engineering

An end-to-end Data Engineering project repository built to design, develop, and evolve scalable data pipelines using Python, Apache Spark, Databricks, Delta Lake, and GitHub.

> **Project Status:** Initial scaffolding complete. Only the base folder structure, `.gitignore`, `requirements.txt`, and this `README.md` are currently in place. Pipeline code, notebooks, configurations, datasets, and automated tests are **planned** and have not yet been implemented.

---

## Project Overview

**Advanced-Data-Engineering** provides a clean, modular, production-oriented repository layout for building end-to-end data engineering workflows—from raw data ingestion and transformation to processed analytics-ready outputs. It separates data assets, exploratory notebooks, source modules, configuration, and tests to keep future development maintainable and reproducible.

---

## Project Objectives

The following objectives guide the planned implementation:

- Build modular, reusable data **ingestion** components in Python *(Planned)*.
- Implement scalable data **transformation** logic using Apache Spark / PySpark *(Planned)*.
- Leverage **Databricks** and **Delta Lake** for reliable lakehouse storage, ACID transactions, and analytics processing *(Planned)*.
- Maintain clean separation between raw and processed datasets *(Planned)*.
- Support configuration management and environment variable handling without committing secrets *(Planned; `.gitignore` configured)*.
- Introduce automated unit and data quality testing with `pytest` *(Planned)*.
- Manage source control, versioning, and collaboration through GitHub *(Repository initialized)*.

---

## Technologies Used

### Core Stack (Target Architecture)

| Technology | Role | Status |
| :--- | :--- | :--- |
| **Python** | Primary programming language | Configured (`requirements.txt`) |
| **Apache Spark (PySpark)** | Distributed data processing and transformations | Planned (listed in `requirements.txt`) |
| **Databricks** | Cloud data engineering and notebook execution platform | Planned |
| **Delta Lake** | Lakehouse storage layer with ACID reliability | Planned |
| **Git / GitHub** | Version control and source code management | Initialized (`.git` & `.gitignore`) |

### Initial Python Dependencies (`requirements.txt`)

- `pyspark` — Distributed data processing with Apache Spark
- `pandas` — Local tabular data manipulation and prototyping
- `numpy` — Numerical computing support
- `faker` — Synthetic test/sample data generation *(Planned)*
- `python-dotenv` — Loading configuration from `.env` files *(Planned)*
- `requests` — HTTP/API data retrieval *(Planned)*
- `pytest` — Automated testing framework *(Planned)*

*(Dependencies are declared in `requirements.txt` and have not yet been installed in this repository setup.)*

---

## Project Architecture

The target high-level architecture *(Planned — not yet implemented)* follows a modular lakehouse workflow:

```mermaid
flowchart LR
    A["External Sources / APIs / Synthetic Data (Planned)"] --> B["Ingestion Layer: src/ingestion (Planned)"]
    B --> C["Raw Data Layer: data/raw (Planned)"]
    C --> D["Transformation Layer: src/transformation / PySpark & Databricks (Planned)"]
    D --> E["Processed / Delta Lake Layer: data/processed (Planned)"]
    F["Config & Utilities: config/, src/utilities (Planned)"] -.-> B
    F -.-> D
    G["Testing: tests/ (Planned)"] -.-> B
    G -.-> D
```

---

## Folder Structure

Current repository layout:

```text
Advanced-Data-Engineering/
│
├── data/
│   ├── raw/                  # Raw, unmodified source datasets (empty; planned)
│   └── processed/            # Transformed, curated datasets (empty; planned)
│
├── notebooks/                # Exploratory and Databricks notebooks (empty; planned)
│
├── src/
│   ├── ingestion/            # Data ingestion modules (empty; planned)
│   ├── transformation/       # PySpark transformation modules (empty; planned)
│   └── utilities/            # Shared helper utilities and logging (empty; planned)
│
├── tests/                    # Automated unit and integration tests (empty; planned)
│
├── config/                   # Configuration files and parameters (empty; planned)
│
├── README.md                 # Project documentation
├── requirements.txt          # Initial Python dependency list
└── .gitignore                # Git ignore rules for local/sensitive files
```

---

## Installation Instructions

> **Note:** Package installation is intentionally left as a manual step during initial setup.

1. **Clone the repository:**
   ```bash
   git clone <repository-url>
   cd Advanced-Data-Engineering
   ```

2. **Create and activate a virtual environment:**

   On **Windows (PowerShell):**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

   On **macOS / Linux:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install --upgrade pip
   pip install -r requirements.txt
   ```

4. **Environment variables *(Planned)*:**
   When ingestion or Databricks modules are added, store local secrets and environment-specific settings in a `.env` file (already excluded from version control via `.gitignore`).

---

## Future Development Phases

All phases below are **planned** and not yet implemented:

1. **Phase 1 — Data Ingestion & Synthetic Data Generation:**
   - Implement ingestion scripts under `src/ingestion/` (e.g., API ingestion via `requests` and/or synthetic data generation via `faker`).
   - Land raw datasets into `data/raw/` or cloud storage.

2. **Phase 2 — Configuration & Core Utilities:**
   - Add centralized configuration files under `config/` and reusable helpers (Spark session management, logging, environment loading) under `src/utilities/`.

3. **Phase 3 — Distributed Transformations & Databricks Integration:**
   - Build PySpark transformation pipelines under `src/transformation/`.
   - Develop and run interactive workflows in `notebooks/` on Databricks.

4. **Phase 4 — Delta Lake & Curated Layer:**
   - Persist validated and transformed outputs using Delta Lake format, supporting schema enforcement, updates, and reliable analytics tables.

5. **Phase 5 — Testing & Data Quality:**
   - Write automated unit and transformation tests under `tests/` using `pytest`.
   - Add data quality checks and schema validation rules.

6. **Phase 6 — Automation & CI/CD:**
   - Add GitHub Actions workflows for linting, automated testing, and deployment validation.
   - Orchestrate scheduled pipeline execution.

# Advanced Data Engineering Project

## Project Overview

This project demonstrates an end-to-end E-commerce Data Engineering pipeline using Databricks, PySpark, Delta Lake, and GitHub.

The project follows the Medallion Architecture:

- **Bronze Layer:** Raw data ingestion.
- **Silver Layer:** Data cleaning and transformation.
- **Gold Layer:** Business analytics and aggregations.

## Technologies Used

- Python
- PySpark
- Databricks
- Delta Lake
- Delta Change Data Feed (CDF)
- Structured Streaming
- Auto Loader
- Unity Catalog
- SQL
- Git and GitHub
- Antigravity IDE

## Project Notebook Structure

| Notebook | Description |
|---|---|
| 02_bronze_ingestion | Loads raw e-commerce order data into Bronze. |
| 03_silver_transformation | Cleans and transforms Bronze data into Silver. |
| 04_gold_analytics | Creates business analytics tables. |
| 05_autoloader_ingestion | Ingests new files using Databricks Auto Loader. |
| 06_silver_autoloader | Transforms Auto Loader Bronze data into Silver. |
| 07_gold_autoloader | Generates Gold analytics from Auto Loader Silver. |
| 08_incremental_silver | Demonstrates Delta MERGE for Silver upserts. |
| 09_incremental_gold | Demonstrates Gold aggregation and MERGE. |
| 10_streaming_silver | Processes Bronze data using Structured Streaming. |
| 11_gold_streaming | Creates Gold analytics from streaming Silver data. |
| 12_enable_cdf | Enables Delta Change Data Feed. |
| 13_gold_cdf | Demonstrates incremental Gold updates using CDF. |
| 14_scd_type1 | Implements Slowly Changing Dimension Type 1. |
| 15_scd_type2 | Implements Slowly Changing Dimension Type 2. |
| 16_scd2_automation | Automates SCD Type 2 processing using Python functions. |
| 17_scd2_with_cdc | Integrates CDC changes with SCD Type 2. |
| 18_incremental_cdc_scd2 | Implements incremental CDC processing with checkpoints, audit logs, and recovery testing. |
| generate_new_orders | Generates new synthetic e-commerce orders. |

## Databricks Tables

### Bronze
- workspace.ecommerce.bronze_orders
- workspace.ecommerce.bronze_autoloader_orders

### Silver
- workspace.ecommerce.silver_orders
- workspace.ecommerce.silver_autoloader_orders
- workspace.ecommerce.silver_streaming_orders

### Gold
- workspace.ecommerce.gold_product_sales
- workspace.ecommerce.gold_city_sales
- workspace.ecommerce.gold_payment_sales
- workspace.ecommerce.gold_incremental_product_sales
- workspace.ecommerce.gold_cdf_product_sales

### Customer Dimension and CDC
- workspace.ecommerce.dim_customers
- workspace.ecommerce.dim_customers_scd2
- workspace.ecommerce.customer_source_cdc

### Checkpoint and Audit
- workspace.ecommerce.cdf_processing_checkpoint
- workspace.ecommerce.scd2_cdc_checkpoint
- workspace.ecommerce.scd2_processing_audit

## Incremental CDC with SCD Type 2

### Main Features

- Delta Change Data Feed.
- Incremental CDC processing.
- Version-based checkpoint management.
- SCD Type 2 historical tracking.
- New customer insertion.
- Changed customer detection.
- Duplicate and NULL validation.
- Historical record expiration.
- Audit logging.
- Failure and retry status tracking.
- Checkpoint consistency verification.
- Duplicate-processing prevention.
- Handling maintenance-only versions with no data changes.

### Processing Flow

1. Read the last processed source version from the checkpoint table.
2. Identify the latest source-table version.
3. Read only the new CDF version range.
4. Extract insert and update postimage records.
5. Validate customer IDs and duplicate records.
6. Detect changed and new customers.
7. Expire old SCD Type 2 records.
8. Insert new current customer records.
9. Update the checkpoint after successful processing.
10. Record batch processing information in the audit table.

### Source Table

`workspace.ecommerce.customer_source_cdc`

### Target Table

`workspace.ecommerce.dim_customers_scd2`

### Checkpoint Table

`workspace.ecommerce.scd2_cdc_checkpoint`

### Audit Table

`workspace.ecommerce.scd2_processing_audit`

## Final SCD Type 2 Results

| Metric | Result |
|---|---:|
| Total customers | 6 |
| Total history records | 15 |
| Current records | 6 |
| Expired records | 9 |
| Latest processed version | 9 |

### Reliability Testing

- Verified customer history preservation.
- Tested customer updates using CDC.
- Tested failure and retry status transitions using a simulated batch.
- Verified checkpoint consistency.
- Verified that maintenance-only version 9 had zero CDC records.
- Confirmed exactly one current record per customer.

## Project Status

The project demonstrates batch ingestion, incremental processing, streaming, Delta Lake, CDC, and SCD Type 1 and Type 2 implementations.

