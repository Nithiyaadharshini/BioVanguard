# BioVanguard Therapeutics — Life Sciences Commercial Analytics

**End-to-End Data Engineering & Analytics on Databricks Lakehouse**

| | |
| --- | --- |
| **Project** | Life Sciences Commercial Analytics Case Study (BioVanguard Therapeutics) |
| **Platform** | Databricks — Unity Catalog, Delta Lake, Serverless Compute |
| **Catalog** | `lifescience_casestudy` (schemas: `bronze`, `silver`, `gold`) |
| **Date** | October 2026 |

---

## 1. Objective

Build a production-grade, fully governed commercial analytics platform for BioVanguard Therapeutics on the Databricks Lakehouse that:

1. Ingests and standardizes raw pharmaceutical commercial data (prescriptions, HCPs, HCOs, products, sales reps, calendar).
2. Models the data into an analytics-ready **star schema** (conformed dimensions + fact table) in the gold layer.
3. Preserves **historical sales-rep territory assignments** using SCD2 so pre-reassignment analytics remain historically accurate.
4. Loads the fact table **incrementally and idempotently** with a full audit trail (ETL control table).
5. Publishes governed, reusable gold analytics views for BI.
6. Delivers an **executive dashboard** (AI/BI) covering sales, product/channel, provider, territory, and data-quality views.
7. Orchestrates the entire flow as a repeatable **Lakeflow Job** on serverless compute.

---

## 2. Problem Statement

BioVanguard's commercial data was fragmented across raw source files with no single source of truth:

* **No unified model** — prescription activity, prescribers (HCPs), facilities (HCOs), products, and reps lived in separate raw tables, making revenue and TRx analytics error-prone.
* **Territory reassignment distortion** — a mid-period sales-rep territory reassignment (May 15, 2026) meant naive joins would credit historical sales to the *current* rep, distorting territory performance history.
* **No revenue definitions** — Gross, Rebate, and Net sales were not consistently computed anywhere.
* **No auditability** — re-running loads could silently duplicate rows; there was no record of what was loaded, when, and from what source watermark.
* **No executive visibility** — leadership had no governed dashboard for net sales, TRx/NRx, product, channel, HCP, HCO, territory, and data-quality views.

---

## 3. Solution Architecture

Medallion architecture on Unity Catalog, all tables Delta format:

```
RAW FILES
    │
    ▼
┌─────────────────┐   ┌──────────────────┐   ┌────────────────────────────┐
│  BRONZE          │   │  SILVER           │   │  GOLD                      │
│  src_* (raw)     ├──▶│  slv_* (cleansed) ├──▶│  Star schema + views       │
│  6 tables        │   │  8 tables         │   │  5 dims + 1 fact           │
│                  │   │  incl. SCD2 prep  │   │  8 analytic views          │
└─────────────────┘   └──────────────────┘   │  staging + control         │
                                             └───────────┬────────────────┘
                                                         ▼
                                     AI/BI Executive Dashboard (4 pages)
```
**Key architectural decisions**

* **Medallion layers** — bronze preserves raw fidelity; silver standardizes/cleanses; gold serves analytics.
* **Star schema** — `fact_daily_commercial_sales` joins 5 conformed dimensions via surrogate keys (`Date_Key`, `HCP_Key`, `HCO_Key`, `Product_Key`, `Rep_Key`).
* **SCD2 rep dimension** — `dim_sales_rep` tracks assignment versions with `Effective_Start_Date` / `Effective_End_Date`, enabling point-in-time territory truth.
* **Point-in-time attribution** — the fact join matches the rep version whose effective window contains the transaction date, so historical sales are credited to the rep who actually owned the territory then.
* **Idempotent incremental loading** — SHA-256 `Fact_Business_Key` + Delta `MERGE` (insert-only) prevents duplicates on re-runs.
* **ETL control table** — every load is logged with a source watermark for auditability.
* **Serverless compute** — all ETL and SQL run on Databricks serverless; no cluster management.

---
## 4. Databricks Features Used

| Feature | Where Used |
| --- | --- |
| Unity Catalog (3-level namespace, governance) | Catalog `lifescience_casestudy`; schemas bronze/silver/gold |
| Delta Lake (ACID, MERGE, schema evolution) | All managed tables; incremental fact load |
| Serverless Compute (Python + SQL) | All notebook execution and validation |
| Delta `MERGE ... whenNotMatchedInsertAll` | Incremental fact insert-only load (notebook 05) |
| SHA-256 business key hashing | `Fact_Business_Key` idempotency |
| SCD Type 2 dimension modeling | `dim_sales_rep` / `scd2_*` silver prep tables |
| Point-in-time (temporal) join | Fact rep attribution on transaction date |
| Medallion architecture | bronze → silver → gold |
| Lakeflow Jobs (multi-task DAG, serverless) | Pipeline orchestration |
| AI/BI Lakeview Dashboards (datasets, filters, parameters) | Executive dashboard (4 pages, 10 global filters, 11 datasets) |
| Information schema queries | Table inventory / validation |

---

## 5. ETL Pipeline — Notebook DAG

Eight notebooks executed in strict dependency order (identical to the Lakeflow Job DAG):

```
00_Project_Setup
      │
01_Bronze_Ingestion
      │
02_Silver_Transformation
      │
      ├──────────────┐
03_Dimension_Tables  04_SCD2_Sales_Rep   (parallel branch)
      │                     │
      └──────────┬──────────┘
                 │
05_Gold_Fact_Load   (incremental MERGE + control table)
                 │
06_Business_Analytics   (8 gold analytic views)
                 │
07_Data_Validation   (DQ + source→silver test suite)
```

| # | Notebook | Purpose |
| --- | --- | --- |
| 00 | `00_Project_Setup` | Create catalog and bronze/silver/gold schemas |
| 01 | `01_Bronze_Ingestion` | Land raw sources as Delta tables (`src_*`) |
| 02 | `02_Silver_Transformation` | Cleanse, standardize, and type-cast into `slv_*`; SCD2 prep |
| 03 | `03_Dimension_Tables` | Build gold dimensions: `dim_date`, `dim_hcp`, `dim_hco`, `dim_product` |
| 04 | `04_SCD2_Sales_Rep` | Build SCD2 `dim_sales_rep` with effective-date versioning |
| 05 | `05_Gold_Fact_Load` | Map to dim keys, compute revenue measures, **incremental MERGE** + control-table logging |
| 06 | `06_Business_Analytics` | Create 8 gold analytic views (`vw_*`) |
| 07 | `07_Data_Validation` | Row-count reconciliation, duplicate/orphan checks, plus the source→silver test suite: RCT, RRC, DRC, CLC, STRAT, REF_INT |

---

## 6. Data Assets Created (30 objects)

### Bronze layer — 6 tables (raw, as-ingested)
`src_calendar` • `src_daily_prescriptions` • `src_hco` • `src_hcp` • `src_product` • `src_sales_rep`

### Silver layer — 8 tables (cleansed/standardized)
`slv_calendar` • `slv_daily_prescriptions` • `slv_hco` • `slv_hcp` • `slv_product` • `slv_sales_rep` • `scd2_src_sales_rep` • `scd2_dm_sales_rep`

### Gold layer — 8 tables (star schema + staging + control)

| Table | Description |
| --- | --- |
| `dim_date` | Calendar dimension (Date_Key, Calendar_Date, …) |
| `dim_hcp` | Prescriber dimension (HCP_Key, NPI_Number, specialty, …) |
| `dim_hco` | Facility dimension (HCO_Key, Facility_ID, type, state, region …) |
| `dim_product` | Product dimension (Product_Key, NDC_Code, brand, class, WAC_Price, Rebate_Pct …) |
| `dim_sales_rep` | **SCD2** rep dimension (Rep_Key, Rep_Employee_ID, territory, Effective_Start_Date, Effective_End_Date, Is_Current_Flag) |
| `fact_daily_commercial_sales` | Grain: date × HCP × HCO × product × rep × channel (200 rows) |
| `stg_fact_daily_commercial_sales` | Staging snapshot of each fact batch (full overwrite per run) — the merge source |
| `etl_load_control` | ETL audit/watermark log for every incremental run |

**Fact columns:** `Fact_Business_Key` (SHA-256), `Date_Key`, `HCP_Key`, `HCO_Key`, `Product_Key`, `Rep_Key`, `Channel_Type`, `TRx_Count`, `NRx_Count`, `Units_Dispensed`, `Gross_Sales_Amount`, `Rebate_Amount`, `Net_Sales_Amount`, `Loaded_At`.

### Gold layer — 8 analytic views

| View | Purpose |
| --- | --- |
| `vw_executive_commercial_summary` | Top-line KPIs (net sales, TRx/NRx, reps, products) |
| `vw_product_performance` | Sales/TRx by product, class, region |
| `vw_channel_performance` | Channel mix and performance |
| `vw_hcp_performance` | Prescriber-level performance |
| `vw_hco_performance` | Facility-level performance |
| `vw_territory_performance` | Territory/rep performance |
| `vw_historical_rep_assignments` | SCD2 territory change history (before/after reassignment) |
| `vw_pipeline_validation` | DQ/reconciliation results |

---

## 7. Incremental Loading & ETL Control Table

* **Incremental load** lives in notebook `05_Gold_Fact_Load` and uses a **staging table**: each batch is built in memory, landed into `gold.stg_fact_daily_commercial_sales` (full overwrite per run), then a Delta `MERGE` on `Fact_Business_Key` with `whenNotMatchedInsertAll` reads from the staged snapshot — only new business keys are inserted; duplicate keys in the staged batch are rejected before merge. Staging makes every batch inspectable and retryable before it touches the fact table.
* **Idempotency verified** — repeated runs keep the fact table stable at **200 rows, 0 duplicates**.
* **Control table** `gold.etl_load_control` — every run logs:

| Column | Meaning |
| --- | --- |
| `Load_Timestamp` | Run time |
| `Source_Object` / `Target_Object` | Silver source → gold fact |
| `Source_Max_Date` | **Watermark** (max `trx_date`, currently 2026-05-16) |
| `Rows_Read` / `Rows_Inserted` / `Final_Row_Count` | Batch and target counts |
| `Status` | `SUCCESS` or `SUCCESS - NO NEW ROWS` |
| `Run_Note` | Run context (manual / job / validation) |

---

## 8. Data Quality & Validation Test Suite (SQL, per BioVan_Testing_validation.xlsx)

All checks run as **pure SQL** in `07_Data_Validation`, mirroring the test workbook's exact structure (SCD2_TEST_CASES, RCT/RRC/DRC/CLC/STRAT/REF_INT test case IDs). Status: **all PASS**.

### SCD2 tests — `dim_sales_rep` (SCD2_TEST_CASES)

| Test Case | Check | Result |
| --- | --- | --- |
| SCD2_Test_Case_1 | Active (current) records = distinct employees | 25 / 25 — PASS |
| SCD2_Test_Case_2 | Current dim `Effective_Start_Date` = latest source `effective_date` | 0 mismatches — PASS |
| SCD2_Test_Case_3 | Latest source values reflected in target (active rows) | 0 mismatches — PASS |
| SCD2_Test_Case_4 | Exactly one active record per employee | 0 violations — PASS |
| SCD2_Test_Case_5 | Active records carry only the terminal end date (9999-12-31) | 0 violations — PASS |

### Source → Silver test suite (one structured result set per load)

| Test | Test Case ID | Check | Result |
| --- | --- | --- | --- |
| **RCT** — Row Count Test | SRC_TGT_RCT1 / SRC_TGT_RCT2 | Total and per-group row counts must equal the bronze source (35 result rows: 6 loads total + per-group counts by month, specialty, facility type, brand, region, channel) | Variance 0 everywhere — PASS |
| **RRC** — Random Record Check | RRC_SRC_TGT | 5 records per load re-verified column-by-column in silver (null-safe `<=>`, type-cast) | 5/5 matched on all 6 loads — PASS |
| **DRC** — Distinct Record Check | DRC_SRC_TGT | Distinct business-key counts must match source-to-target with no duplicates in silver | Keys match 1:1 (92/50/25/25/50/200) — PASS |
| **CLC** — Column Level Check | CLC_STG_TGT | Row-by-row column comparison of every dimension column between silver and bronze; mismatch count must be 0 | slv_calendar / slv_hcp / slv_hco / slv_product / slv_sales_rep all 0 — PASS |
| **STRAT** — Stratification Test | STRAT_SRC_TGT | Per-`trx_date` aggregates (TRx, NRx, Units) must match between source and the gold fact, in total and per date | 1,920 / 737 / 1,920, 0 per-date mismatches — PASS |

### Referential integrity test (fact) — REFERENTIAL INTEGRITY TEST

| Check | Result |
| --- | --- |
| Fact → dim_date / dim_hcp / dim_hco / dim_product / dim_sales_rep orphans | 0 — PASS |
| RIT_STG_TGT_1 combined (all 5 dims in one query) | 0 — PASS |
| Null surrogate keys in fact | 0 — PASS |
| Silver → fact coverage variance (1:1) | 0 — PASS |

### Pipeline-level data quality

* **0 duplicate** business keys in the fact table.
* **0 reconciliation errors** — gold counts reconcile to silver source counts.
* **Point-in-time correctness** — rep attribution uses the SCD2 version effective on the transaction date.
* **Revenue formula audit** — Gross/Rebate/Net recomputed and spot-verified on sample rows.
* **Idempotency test** — merge re-run inserted 0 rows; the fact stays stable at 200 rows.

---

## 9. Orchestration — Lakeflow Job

| Property | Value |
| --- | --- |
| Name | `lifescience_casestudy_etl_pipeline` |
| Tasks | 8 notebook tasks (00–07), dependencies mirror the notebook DAG |
| Compute | Serverless (`environment_key=default`, environment version 4) |

---

## 10. Executive Dashboard (AI/BI)

| Property | Value |
| --- | --- |
| Name | **BioVanguard Therapeutics — Gold Layer Commercial Analytics** |
| Data sources | Gold layer only — gold views and fact+dim joins (strict gold-only rule) |

**Pages (4 + filters):**

1. **Executive Overview** — headline KPIs and trends.
2. **Product & Channel** — product/brand/class and channel performance.
3. **Providers & Territory** — HCP/HCO and territory performance.
4. **Territory History & Data Quality** — SCD2 rep-assignment history and DQ checks.
5. **Global Filters page** — 10 filters: date range, brand, class, region, territory, rep, channel, specialty, facility type, state — each bound across all 11 datasets.

**Datasets (11):** kpi, daily_trend, product, channel, hcp, hco, rep, rep_change, active_reps, quality, assign_history — all on gold objects with point-in-time SCD2 attribution and safe division.

**Theme:** white background, navy headings, blue accents, Inter font. Measures formatted as currency/percentage.

---

## 11. Business Metric Definitions

| Metric | Definition |
| --- | --- |
| **Gross Sales** | `Units_Dispensed × WAC_Price` |
| **Rebate** | `Gross_Sales_Amount × Rebate_Pct` |
| **Net Sales** | `Gross_Sales_Amount − Rebate_Amount` |
| **TRx** | Total prescriptions in the period |
| **NRx** | New prescriptions in the period |
| **Territory (historical)** | The SCD2 rep version effective on the transaction date |

---

## 12. Key Results

* **$4.66M** net sales, **1,920 TRx**, **25 active reps**.
* **25 products**, **4 channels** (Face-to-Face, Virtual Detail, Digital Email, Speaker Program Detail), **25 facilities**.
* Top HCP: Emily Johnson, **~$1.27M**.
* Fact data spans **2026-05-01** and **2026-05-16** — deliberately before and after the **May 15, 2026 territory reassignment** — proving point-in-time SCD2 attribution.
* All validation checks clean: **0 duplicates, 0 orphans, 0 reconciliation errors**.

---

## 13. How to Re-run the Pipeline

1. Open any notebook 00–07 in `Life_Sciences_Commercial_Analytics (1)` and **Run All** in order, **or**
2. Trigger the job `lifescience_casestudy_etl_pipeline` (Jobs UI → Run now).
3. Every notebook 05 run appends an auditable row to `gold.etl_load_control` automatically — check `vw_pipeline_validation` and the control table after each run.

---
*Documented October 2026 — reflects the fully executed and validated pipeline.*