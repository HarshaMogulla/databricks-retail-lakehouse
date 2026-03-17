# Retail & Customer Intelligence Platform
### Databricks · Delta Lake · Medallion Architecture

End-to-end data platform covering batch ingestion, incremental streaming, DLT pipelines, and ML — all running on Databricks Community Edition.

---

## Architecture

```
Source Tables (managed Delta)
       │
       ▼
  Bronze ── raw ingestion + audit columns (_ingested_at, _batch_id)
       │
       ▼
  Silver ── dedup, type casting, validation, quarantine
       │
       ▼
  Gold   ── Customer 360, daily sales, inventory KPIs, product performance
       │
       ▼
  ML    ── churn feature engineering → model training → batch scoring
```

---

## Project Structure

```
notebooks/
├── 00_setup/
│   ├── _config.py                 # shared table name constants
│   ├── 00_setup_databases.py      # create retail_bronze, retail_silver, retail_gold schemas
│   ├── 01_generate_data.py        # synthetic retail dataset (~60K rows across 7 entities)
│   └── run_pipeline.py            # orchestrator — runs all phases with retry logic
├── 01_bronze/                     # 7 notebooks — one per entity
├── 02_silver/                     # 6 notebooks — dedup, cast, DQ, quarantine
├── 03_gold/                       # 4 notebooks — business marts and KPIs
├── 04_streaming/                  # 4 notebooks — Delta CDF incremental processing
├── 05_dlt/                        # 3 files — DLT pipeline (bronze/silver/gold)
└── 06_ml/                         # 3 notebooks — churn prediction pipeline
```

---

## Phases

### Phase 1 — Batch Ingestion (Bronze → Silver → Gold)

| Layer | Notebooks | What happens |
|-------|-----------|-------------|
| Setup | `00_setup_databases`, `01_generate_data` | Create schemas, generate synthetic data |
| Bronze | `01`–`07_bronze_*` | Raw ingestion with audit columns |
| Silver | `01`–`06_silver_*` | Dedup, type casting, DQ assertions, quarantine |
| Gold | `01_customer_360`, `02_daily_sales_mart`, `03_inventory_kpi`, `04_product_performance` | RFM scoring, rolling aggregations, ABC classification |

### Phase 2 — Incremental Streaming (Delta CDF)

Uses Delta Change Data Feed + watermark tracking instead of Spark Structured Streaming (checkpoints are unavailable on CE).

- `01_enable_cdf` — enables CDF on source tables
- `02_simulate_events` — generates new orders/items
- `03_stream_bronze_to_silver` — incremental bronze→silver with MERGE
- `04_stream_realtime_agg` — live dashboard aggregation

### Phase 3 — Delta Live Tables

Standalone DLT pipeline (`05_dlt/`) — declarative bronze/silver/gold with `@dlt.expect` data quality rules. Triggered via REST API from the orchestrator.

### Phase 4 — ML Churn Prediction

- Feature engineering from Customer 360
- Logistic Regression, Random Forest, Gradient Boosting (scikit-learn)
- Model serialized to Delta (base64 pickle), metrics tracked in Delta
- Batch scoring with risk tiers

---

## Quick Start

### Automated (recommended)

```
Open notebooks/00_setup/run_pipeline.py → set phases widget → Run All
```

| `phases` | Runs |
|----------|------|
| `all`    | Phases 1 → 2 → 3 → 4 |
| `1`      | Setup + Bronze + Silver + Gold |
| `2`      | Streaming only |
| `3`      | DLT only (needs `dlt_pipeline_id` widget) |
| `4`      | ML only |
| `1,4`    | Phase 1 then ML |

The orchestrator retries on transient cluster errors (resource exhaustion, timeouts) and stops on code errors.

### Manual

Run notebooks in order within each phase. All notebooks are idempotent.

---

## Data Model

| Entity | Rows | Notes |
|--------|------|-------|
| customers | ~1,020 | ~2% intentional duplicates |
| products | 300 | 5 categories |
| stores | 15 | Physical, Online, Pop-Up |
| suppliers | 50 | 6 countries |
| orders | 15,000 | 3-year date range |
| order_items | ~40,000 | 1–6 items per order |
| inventory | 4,500 | product × store |

---

## CE Constraints & Workarounds

| Constraint | Workaround |
|-----------|------------|
| DBFS disabled | Managed Delta tables instead of file paths |
| `hive_metastore` disabled | `workspace.*` catalog |
| Spark Structured Streaming (no checkpoints) | Delta CDF + watermark table |
| `pyspark.ml` blocked (Spark Connect / Py4J) | scikit-learn on pandas |
| MLflow auto-init blocked | Custom Delta-based experiment tracking |
| Serverless compute quota | Sequential execution, stop idle SQL Warehouses |
