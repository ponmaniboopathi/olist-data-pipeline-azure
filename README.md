# olist-data-pipeline-azure


## Overview

This project implements a **production-style data engineering pipeline** using Azure services, following the **Bronze → Silver → Gold architecture**.

### Key capabilities:

* Incremental ingestion using **watermark strategy**
* Data Quality (DQ) validation and logging
* Delta Lake **MERGE (idempotent processing)**
* Parallel processing in Silver layer
* BI-ready aggregated tables

---

## Tech Stack

* **Azure Data Factory (ADF)** – Orchestration
* **Azure Data Lake Storage Gen2 (ADLS)** – Storage
* **Azure Databricks (PySpark)** – Data processing
* **Delta Lake** – Storage format (ACID + MERGE)

---

## Data Flow

```text
ADLS (Landing - CSV files)
        ↓
ADF Pipeline (pl_olist_incremental_daily)
        ↓
Databricks Notebooks
        ↓
Bronze Layer (Raw Data - Delta)
        ↓
Silver Layer (Cleaned & Enriched Data)
        ↓
Gold Layer (Business Facts - Delta MERGE)
        ↓
Aggregations (BI-ready tables)
        ↓
Analytics / Reporting
```

---

## Pipeline Structure

### 1. Bronze Layer

* Ingests raw CSV files from ADLS
* Applies **watermark-based incremental load**
* Adds metadata (`_batch_id`, `_ingested_at`)

---

### 2. Silver Layer

#### Transactions

* Orders, Items, Payments
* Data cleaning, deduplication
* Derived metrics (delivery status, delays)

#### Supporting Data

* Reviews (deduplication)
* Products (null handling, enrichment)
* Sellers (standardization)

---

### 3. Gold Layer

#### Fact Tables

* `fact_sales` → revenue, delivery KPIs
* `fact_reviews` → customer satisfaction

#### Aggregations

* Monthly revenue trends
* Category performance
* Review satisfaction
* Seller scorecard

---

## Key Features

* ✔ Incremental processing (watermark-based)
* ✔ Data Quality checks with logging
* ✔ Delta MERGE for upserts
* ✔ Partitioned data storage
* ✔ Scalable and modular design

---

## 📁 Project Structure

```text
olist-data-engineering-pipeline/
│
├── notebooks/
├── adf/
├── docs/
│   └── architecture.png
├── README.md
└── .gitignore
```

---

## How to Run

1. Upload source CSV files to **ADLS landing container**
2. Run control setup notebook
3. Trigger ADF pipeline
4. Monitor execution logs in control tables
5. Query Gold tables for analytics

---

## ⚠️ Notes

* First run should use **full load**
* Subsequent runs use **incremental mode**
* Replace `<storage>` placeholders with your ADLS account

---
