# Olist E-Commerce Lakehouse (Medallion Architecture)

[![CI](https://github.com/julianaparicio93/olist-lakehouse-medallion/actions/workflows/ci.yml/badge.svg)](https://github.com/julianaparicio93/olist-lakehouse-medallion/actions/workflows/ci.yml)
[![CD](https://github.com/julianaparicio93/olist-lakehouse-medallion/actions/workflows/cd.yml/badge.svg)](https://github.com/julianaparicio93/olist-lakehouse-medallion/actions/workflows/cd.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20%7C%20SCD2%20%7C%20Liquid%20Clustering-00ADD8)
![Ruff](https://img.shields.io/badge/Linter-Ruff-D7FF64?logo=ruff&logoColor=black)

End-to-end **Medallion Lakehouse** built on the Brazilian E-Commerce Public Dataset by **Olist** (Jan–Jun 2018 slice), covering local AWS S3 + Lambda ingestion/validation (emulated via `moto` & `boto3`), PySpark & Delta Lake transformations on **Databricks Serverless**, a **Kimball star schema** with penny-exact financial reconciliation, **ACID SCD Type 2**, **Liquid Clustering / Z-ORDER** benchmarking, **Databricks Jobs** workflow orchestration with `on_failure` alerting, and automated **GitHub Actions CI/CD** deploying directly to Databricks.

---

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion["1. Ingestion & Validation (AWS Emulated)"]
        A["Olist Raw CSVs<br/>(Jan–Jun 2018)"] --> B["src/ingest_to_s3.py<br/>boto3 + moto S3"]
        B --> C["src/lambda_validator.py<br/>Schema & Quality Gate"]
    end

    subgraph Lakehouse["2. Medallion Lakehouse (Databricks + Delta Lake)"]
        C --> D["Bronze Layer<br/>Raw Ingestion"]
        D --> E["Silver Layer<br/>Typed, Deduped, MERGE"]
        D -.-> Q["Quarantine<br/>3 Invalid Orders"]
        E --> F["Gold Star Schema<br/>2 Facts + 3 Dims"]
        F --> G["Gold Data Marts<br/>Sales SLA, Pareto ABC, Cohorts"]
        E --> H["Gold SCD Type 2<br/>Staged Union MERGE"]
        F --> I["Optimization & Governance<br/>Liquid Clustering, CBO, VACUUM"]
        H --> I
    end

    subgraph Orchestration_CICD["3. Orchestration & CI/CD"]
        J["GitHub Actions CI/CD<br/>ruff + pytest (10/10)<br/>Auto-Deploy via Databricks CLI"] --> K["Databricks Jobs DAG<br/>workflows/olist_lakehouse_job.json<br/>(04 -> 05 -> 06 Serverless + Alerts)"]
        K --> F
    end
```

---

## Key Engineering Highlights & Measured Results

| Area                                        | Implementation                                                                                                                                                   | Measured Outcome                                                                                                                                                                                                 |
| :------------------------------------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Silver Data Quality & Incremental Loads** | Strong typing, deduplication, quarantine routing, Delta `MERGE INTO`, and Time Travel validation                                                                 | `41,184` valid orders (`3` invalid orders quarantined), `47,075` items, `41,187` customer profiles; verified idempotent incremental `MERGE`                                                                      |
| **Gold Star Schema (Kimball)**              | Dual fact tables (`order` + `order_item` grains) + 3 dimensions using deterministic `xxhash64()` surrogate keys (`BIGINT`)                                       | Built 5 tables in `19.89 s`; **7/7 FK checks (`left_anti == 0`)**; **penny-exact reconciliation** (`GMV R$ 5,635,226.36` + `Freight R$ 945,738.95` = `R$ 6,580,965.31`)                                          |
| **Orphan & Deduplication Audits**           | `INNER JOIN` item filtering against Silver orders, `LEFT JOIN` order preservation, `customer_unique_id` consolidation                                            | Excluded `3` quarantined-order items (`47,072` Gold items), preserved `138` zero-item/canceled orders, consolidated `903` repeat profiles (`40,284` unique customers)                                            |
| **Executive Data Marts**                    | Window functions (`LAG` MoM growth, `rowsBetween` Pareto ABC, continuous `year*12+month` cohorts)                                                                | `100%` reconciled to Core; **17 Tier A categories (23.3%) drive 79.33% of GMV**; regional SLA gap exposed (`Sudeste 11.3d / 92.61%` vs. `Norte 25.8d / 85.15%`)                                                  |
| **ACID SCD Type 2**                         | `SHA-256` attribute hashing (`attr_hash`) + single-transaction **Staged Union `MERGE INTO`** + `RESTORE TABLE`                                                   | Detected **`4` real relocations** in Jun 2018 (`40,284` active / `40,288` total); **100% idempotent retry** (`0` updated / `0` inserted); `SP -> RJ` test rolled back to `v2`                                    |
| **Delta Optimization & Maintenance**        | Controlled Small Files lab (`OPTIMIZE ZORDER BY`), production **Liquid Clustering (`CLUSTER BY`)**, `ANALYZE TABLE`, `VACUUM DRY RUN`                            | Lab: **`12 -> 1` file (-91.7%)**, **`-17.2%` storage** via columnar compression; `gold_dim_customers_scd2`: **`3 -> 1` file (-66.7%, -10.1% size)**; `VACUUM DRY RUN` flagged `8` expired Silver files (>7 days) |
| **Workflow Orchestration**                  | 3-task sequential **Databricks Jobs** Serverless DAG (`04 -> 05 -> 06`) versioned as JSON (`Workflow-as-Code`) with `on_failure` email alerts                    | Full Gold + Maintenance run in **`4m 10s`** (`1,505,925` rows read, `145,360` written, `46` queries, `3s` orchestration overhead)                                                                                |
| **Testing & CI/CD**                         | GitHub Actions **CI** (`ruff` + decoupled `pytest`/`moto` PR gate) & **CD** (`Databricks CLI` auto-deploy of notebooks + Job DAG on merge to `main` via Secrets) | **`10/10` tests passing**; **CI Regression Gate** verified red PR block (`4 failed, 6 passed` in `1.45s`); **end-to-end CD deploy verified green** on Ubuntu Linux                                               |

---

## Lakehouse Data Model (13 Delta Tables)

### Silver Layer (`olist_lakehouse.silver_*`)

- `silver_orders` (`41,184` rows) — Typed, deduplicated orders with quarantine separation (`3` invalid rows isolated).
- `silver_order_items` (`47,075` rows) — Line-item prices, freight values, and computed `item_total_amount`.
- `silver_customers` (`41,187` rows) — Order-level customer snapshots with ingestion timestamps.
- `silver_products` (`15,966` rows) — Cleaned product catalog dimensions and categories.

### Gold Layer — Core Star Schema (`olist_lakehouse.gold_*`)

- `gold_dim_date` (`730` rows) — Complete calendar (`2018-01-01` to `2019-12-31`, integer `YYYYMMDD` `date_key`).
- `gold_dim_customers` (`40,284` rows) — SCD Type 1 real-person dimension (`customer_unique_id`) enriched with Brazilian macro-regions.
- `gold_dim_customers_scd2` (`40,288` rows) — SCD Type 2 historical dimension (`customer_version_sk`, `attr_hash`, `effective_from`, `effective_to`, `is_current`), clustered by `(customer_unique_id, effective_from)`.
- `gold_dim_products` (`15,966` rows) — Enriched with `product_volume_cm3` and `weight_tier`.
- `gold_fact_orders` (`41,184` rows) — Order grain with GMV, freight, total revenue, and delivery SLA metrics (`delivery_days`, `delivery_delay_days`, `is_on_time`), clustered by `(order_date_key, order_status)`.
- `gold_fact_order_items` (`47,072` rows) — Line-item grain enabling category/product analysis without fan-out double counting, clustered by `(order_date_key, product_sk)`.

### Gold Layer — BI Data Marts (`olist_lakehouse.gold_mart_*`)

- `gold_mart_monthly_sales_sla` (`30` rows) — Monthly regional revenue, freight share, delivery SLA, and MoM growth (`LAG`).
- `gold_mart_category_performance` (`73` rows) — Category GMV ranking, running cumulative share, and Pareto ABC classification (`A <= 80%`, `B <= 95%`, `C > 95%`).
- `gold_mart_customer_cohorts` (`21` rows) — Monthly acquisition cohorts (`M+0` to `M+5` retention matrix across `40,281` customers with valid orders).

---

## Key Architectural Trade-offs & Lessons Learned

1. **Dual Fact Tables vs. Wide Denormalized Table:** Splitting `gold_fact_orders` (order grain) and `gold_fact_order_items` (item grain) prevents fan-out inflation of AOV and delivery SLA metrics when orders contain multiple items, enforced via automated penny-exact financial reconciliation.
2. **Deterministic `xxhash64()` vs. `monotonically_increasing_id()`:** Hash-based `BIGINT` surrogate keys remain reproducible across Spark re-runs, keep BI joins lightweight, and enable join-free key alignment across fact tables.
3. **Single-Transaction Staged Union `MERGE` for SCD Type 2:** Duplicating changed records with `merge_key = NULL` inside a staged view allows Delta Lake to expire old versions (`UPDATE`) and insert new active versions (`INSERT`) atomically in one `MERGE INTO` operation—avoiding partial-failure corruption.
4. **Liquid Clustering Data-Skipping Constraint (`BOOLEAN`):** Attempting `CLUSTER BY (is_current, customer_unique_id)` on `gold_dim_customers_scd2` raised `DELTA_CLUSTERING_COLUMNS_DATATYPE_NOT_SUPPORTED` because Delta Lake does not collect min/max data-skipping stats on `BOOLEAN` columns. Switching to `(customer_unique_id, effective_from)` resolved the issue and directly accelerates both SCD2 `MERGE` lookups and point-in-time joins.
5. **Safe `VACUUM DRY RUN` Governance:** Rather than forcing `RETAIN 0 HOURS` (which risks breaking concurrent readers and Time Travel), explicit retention policies (`30 days` log / `7 days` deleted files) were set via `TBLPROPERTIES` and audited with `VACUUM DRY RUN`.
6. **Decoupled Gold Orchestration & Non-Tautological Contract Tests:** Orchestrating `04 -> 05 -> 06` as a dedicated Gold serving/maintenance DAG mirrors production separation from incremental Bronze/Silver ingestion (Auto Loader / CDC). During CI regression testing, injecting a schema-contract drift exposed a tautological test that imported `REQUIRED_COLUMNS` from `src/`; decoupling expected CSV columns inside `tests/test_lambda_validator.py` ensured schema drift is caught immediately in CI.
7. **Automated CD Without Hardcoded Secrets & Cross-Platform Portability:** Deploying notebooks (`databricks workspace import`) and updating the Job DAG (`databricks jobs reset`) on every merge to `main` via GitHub Secrets eliminates manual workspace drift while keeping credentials and emails out of Git. Running `requirements.txt` on Linux runners also surfaced two Windows portability traps—an exclusive `pywin32` pin and PowerShell `UTF-16 LE` encoding—resolved with PEP 508 platform markers (`; sys_platform == "win32"`) and UTF-8 normalization.

---

## Repository Structure

```text
olist-lakehouse-medallion/
├── .github/
│   └── workflows/
│       ├── ci.yml                                    # Automated ruff lint + pytest CI gate on PRs & pushes
│       └── cd.yml                                    # Automated Databricks CLI deploy (notebooks + Job DAG) on main
├── notebooks/
│   ├── 01_bronze_ingestion.ipynb                     # Bronze layer raw Delta ingestion
│   ├── 02_silver_transformation.ipynb                # Silver typing, dedup, checks & quarantine
│   ├── 03_incremental_merge_and_benchmark.ipynb      # Incremental Delta MERGE, idempotency & Time Travel
│   ├── 04_gold_dimensional_model.ipynb               # Kimball star schema + FK & financial assertions
│   ├── 05_gold_marts_and_scd2.ipynb                  # Executive Data Marts + ACID SCD Type 2
│   └── 06_delta_optimization_and_maintenance.ipynb   # Small Files lab, Liquid Clustering, CBO & VACUUM
├── src/
│   ├── baseline_pandas.py                            # Local Bronze/Pandas baseline script
│   ├── ingest_to_s3.py                               # Partitioned upload to emulated S3 (boto3 + moto)
│   └── lambda_validator.py                           # Event-driven schema & quality validator
├── tests/
│   ├── test_ingest_to_s3.py                          # S3 ingestion unit & integration tests (moto)
│   └── test_lambda_validator.py                      # Decoupled schema-contract & Lambda tests (moto)
├── workflows/
│   └── olist_lakehouse_job.json                      # Databricks Jobs 3-task Serverless DAG (Workflow-as-Code)
├── .gitignore
├── BITACORA.md                                       # Day-by-day engineering decision log (Spanish)
├── pyproject.toml                                    # Project metadata, pytest & ruff configuration
├── requirements.txt                                  # Cross-platform UTF-8 pinned Python dependencies
└── README.md
```

---

## Local Setup & Verification

```bash
# 1. Clone and create virtual environment
git clone [https://github.com/julianaparicio93/olist-lakehouse-medallion.git](https://github.com/julianaparicio93/olist-lakehouse-medallion.git)
cd olist-lakehouse-medallion
python -m venv .venv

# 2. Activate environment
# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Run linter and full test suite (moto-emulated AWS, no cloud credentials required)
ruff check src/ tests/
pytest -v
```

> **Note on Databricks Notebooks & CD:** Notebooks `01` through `06` run on **Databricks Free Edition (Serverless)** using Unity Catalog tables under `<current_catalog>.olist_lakehouse`. Every Gold and Optimization notebook includes self-contained `assert` gates for uniqueness, referential integrity, reconciliation, and idempotency. To enable automated CD in a fork, configure `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_USER`, and `DATABRICKS_JOB_ID` under **Settings → Secrets and variables → Actions**.

---

## Engineering Journal

Full daily notes, architectural trade-offs, encountered errors, and raw measured benchmarks from Day 0 to Day 11 (`v1.2.0`) are documented in [`BITACORA.md`](BITACORA.md).
