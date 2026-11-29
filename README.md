# Intelligent Data Architectures (IDA) — Fall 2026
## Pharmaceutical Cold Supply Chain: Sales & Demand Intelligence (SDI) Data Mart
**Repository:** [https://github.com/aafiafarooq/IDA-PROJECT](https://github.com/aafiafarooq/IDA-PROJECT)  
**Authors / Group:** Aafia Farooq & Group  
**Status:** Phase 1 Milestone 1 & Milestone 2 Fully Completed, Automated & Verified

---

### 1. Enterprise Architecture Overview

This project implements an end-to-end, automated Data Engineering (DE), Data Warehousing (DWH), and Business Intelligence (BI) platform for a **Pharmaceutical Cold Supply Chain** using **DuckDB**, **Kimball Dimensional Modeling**, and **Apache Airflow**.

```
                   +---------------------------------------------+
                   | Operational Sources (POS, Hospital ERP)     |
                   | (01_master, 05_pharmacy_sales, 06_demand)   |
                   +----------------------+----------------------+
                                          |
                                          v
                   +---------------------------------------------+
                   | Data Oversampling & Synthesis Layer         |
                   | (generate_oversample_data.py - 2 Refreshes) |
                   +----------------------+----------------------+
                                          |
                                          v
                   +---------------------------------------------+
                   | Ingestion API & Automated File Watcher      |
                   | (ingestion_api.py -> ODS Staging Layer)     |
                   +----------------------+----------------------+
                                          |
                                          v
                   +---------------------------------------------+
                   | Apache Airflow Orchestration DAG            |
                   | (dags/sdi_pipeline_dag.py - 7 Tasks)        |
                   +----------------------+----------------------+
                                          |
                   +----------------------+----------------------+
                   |                                             |
                   v                                             v
     +--------------------------+                  +--------------------------+
     |   Conformed Dimensions   |                  |       Fact Tables        |
     |--------------------------|                  |--------------------------|
     | DimDate (2023-2029)      |                  | Fact_Sales (530,000 rows)|
     | DimMedicine (SCD 1 & 2)  |                  | Fact_Hospital_Demand     |
     | DimHospital (SCD 2)      |                  |  (30,240 rows)           |
     | DimPharmacy (SCD 2)      |                  | (Append-Only / Persistent|
     | DimLocation (Role-play)  |                  +-------------+------------+
     +------------+-------------+                                |
                  |                                              |
                  +----------------------+-----------------------+
                                         |
                                         v
                   +---------------------------------------------+
                   | Analytical Query Layer & Observability Logs |
                   | - vw_bi_channel_performance (<80ms)         |
                   | - vw_bi_hospital_forecast_accuracy (<55ms)  |
                   | - vw_bi_fast_slow_moving_cold_chain (<20ms) |
                   | - de_batch_ingestion_log & query_perf_log   |
                   +----------------------+----------------------+
                                          |
                                          v
                   +---------------------------------------------+
                   | Multi-Channel BI & Observability Layer      |
                   | - Interactive Web Dashboard (index.html)    |
                   | - Power BI CSV Exports (bi_exports/)        |
                   +---------------------------------------------+
```

---

### 2. Deliverables & Repository Structure

| File / Folder | Component | Description & Rubric Coverage |
| :--- | :--- | :--- |
| **`Phase1_M2_Data_Generation_Report.pdf`** | Methodology Report | **2% Rubric:** 2-page publication-quality PDF report covering mathematical justification, clinical models, and before/after statistics. |
| **`Phase1_M2_Data_Generation_Report.md`** | Markdown Report | Complete markdown mirror of the data generation report for GitHub browsing. |
| **`generate_oversample_data.py`** | Oversampling Layer | **2% Rubric:** Synthetic generator producing Batch 1 (Jan–Feb 2026) and Batch 2 (Mar–Apr 2026) operational records. |
| **`ingestion_api.py`** | Ingestion Layer | **2% Rubric:** Automated file-watcher API for data ingestion, schema validation, and ODS staging. |
| **`dags/sdi_pipeline_dag.py`** | Orchestration Layer | Production Apache Airflow DAG with modular task separation, sensors, incremental loads, data quality assertions, and BI refresh triggers. |
| **`simulate_refreshes.py`** | Live Demo Runner | Automated end-to-end simulation proving **2x live refreshing** with historical data persistence (supports `--reset`). |
| **`export_bi_data.py`** | BI Export Engine | High-speed DuckDB export utility generating Power BI / Superset CSVs & JSON summaries. |
| **`dashboard/index.html`** | Web BI Dashboard | Standalone interactive dashboard with 4 tabs, 8 responsive Chart.js visualizations, and live DE observability audit logs. |
| **`build_dashboard.py`** | Dashboard Generator | Automates pre-rendering of latest DWH aggregates into `dashboard/index.html`. |
| **`phase1_sdi_duckdb.sql`** | Core SQL Architecture | Complete DDL, SCD Type 1 & 2 logic, staging views, incremental fact loaders, and 3 pre-optimized analytical views. |
| **`Milestone.1.SDI.DWH.Excel.xlsx`** | Planning Workbook | **2.5% Rubric:** Official multi-tab planning document (8 tabs: `ReadMe`, `Business.Req.XRay`, `OLTP.XRay`, `Transform.OLTP`, `Dim.Tables`, `Fact.Table`, `Star.Schema`, `Bus.Matrix`). |
| **`test_queries/`** | Dimensional Queries | Standalone scripts (`test_query1.py`, `test_query2.py`, `test_query3.py`) verifying all 3 business requirements. |
| **`screenshots/`** | Visual Verification | Terminal execution screenshots proving analytical queries execute with 100% precision. |
| **`bi_exports/`** | BI Datasets | Exported dimensional views and DE observability metrics ready for Power BI import. |
| **`ida-sdi-pipeline/`** | Docker & Staging Environment | Supplementary containerized environment with Postgres staging, FastAPI ingestion, and Grafana dashboards. |

---

### 3. Milestone 2: 2x Live Refresh & Historical Persistence Verification

A core tenet of Data Warehousing is that **historical data is never emptied or overwritten**; incoming operational batches must append seamlessly to expand historical analytical depth.

#### Live Refresh Results Summary:

| Pipeline Stage | Temporal Window | `Fact_Sales` Rows | `Fact_Hospital_Demand` Rows | `etl_rejects` | Refresh Status |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Baseline State** | 2023-01 to 2025-12 | **500,000** | **27,216** | 0 | Initial DWH State |
| **Refresh 1 (Batch 1)** | 2026-01 to 2026-02 | **515,000** *(+15,000)* | **28,728** *(+1,512)* | 0 | **Confirmed Append-Only** |
| **Refresh 2 (Batch 2)** | 2026-03 to 2026-04 | **530,000** *(+15,000)* | **30,240** *(+1,512)* | 0 | **Confirmed Append-Only** |
| **Cumulative DWH Total** | **2023-01 to 2026-04** | **530,000 Rows** | **30,240 Rows** | **0** | **100% Clean Growth** |

* **Volume Derivation Justification:**
  * Hospital Demand has 12 Hospitals × 63 Medicines = 756 records/month. Generating 2 months per refresh yields exactly **1,512 records** per batch, guaranteeing complete matrix coverage without missing dimension joins.
  * Pharmacy Sales has 500,000 rows / 35 months $\approx$ 14,285 txns/month. Generating **15,000 transactions per 2-month refresh** (~7,500 txns/month) delivers realistic operational density to demonstrate incremental fact loading and MoM growth without unnecessary I/O overhead.

---

### 4. Data Engineering (DE) Observability Telemetry

As mandated by the project specification, operational batch metrics are recorded in `de_batch_ingestion_log`:

| Metric | Measured Value | Standard / Formula | Purpose |
| :--- | :---: | :--- | :--- |
| **Batch Load Duration** | **0.22s – 0.31s** (Sales)<br>**0.03s** (Hospital Demand) | $T_{\text{end}} - T_{\text{start}}$ per file load script | Identifies file parsing bottlenecks. |
| **Rows Processed per Batch** | **15,000** (Sales)<br>**1,512** (Hospital Demand) | `len(records)` loaded into ODS | Validates expected throughput. |
| **Batch Success Rate** | **100.0%** | $(\text{Valid Records} / \text{Total Rows}) \times 100$ | Guarantees zero unhandled runtime exceptions. |
| **Query Latencies** | **15 ms – 80 ms** | Wall-clock execution time in DuckDB | Ensures BI views remain under sub-second SLAs. |

---

### 5. Business Intelligence (BI) Dashboards

The repository provides 4 dedicated BI dashboards, accessible via the interactive web application (`dashboard/index.html`) or via Power BI using the datasets in `bi_exports/`:

1. **Dashboard 1: Channel Revenue Split & Gross Margin Comparison (`vw_bi_channel_performance`)**
   - Evaluates monthly net revenue, gross margin %, discount rates, and MoM growth across **Retail**, **Hospital**, and **E-commerce**.
   - Reflects continuous 2026 sales growth: Retail ($88k–$94k/mo), Hospital ($22k–$26k/mo), E-commerce ($19k–$21k/mo) with stable 72% gross margins.
2. **Dashboard 2: Hospital Forecast vs. Actual Consumption Ratio & Unfulfilled Shortages (`vw_bi_hospital_forecast_accuracy`)**
   - Monitors forecast demand, received quantity, actual consumption, unfulfilled shortages, and forecast bias across 12 hospitals.
   - Highlights critical shortage clusters at Pacific University Hospital and University Medical Center.
3. **Dashboard 3: Fast-Moving vs. Slow-Moving Cold Chain Medicines (`vw_bi_fast_slow_moving_cold_chain`)**
   - Multi-fact drill-across combining retail pharmacy dispensing with inpatient clinical consumption.
   - Top high-velocity cold-chain therapies:
     - **Semaglutide (GLP-1):** 75,087 packs demanded ($585,405 net sales)
     - **Insulin Aspart:** 124,607 packs demanded ($231,603 net sales)
     - **Insulin Glargine:** 119,199 packs demanded ($279,886 net sales)
4. **Dashboard 4: Data Engineering Pipeline Observability Dashboard (`de_batch_ingestion_log`)**
   - Displays real-time ingestion durations, throughput bar charts, batch success rates, and query latency distributions.

---

### 6. Apache Airflow Pipeline Design (`dags/sdi_pipeline_dag.py`)

The Airflow DAG follows modular software engineering standards with clean separation of concerns:

```
[task_sensor_file_arrival]
           |
           v
[task_validate_data_quality]
           |
           v
[task_ingest_ods_staging]
           |
           v
[task_run_incremental_etl]
           |
           v
[task_assert_data_integrity]
           |
           v
[task_export_bi_datasets]
           |
           v
[task_trigger_bi_dashboard_refresh]
```

- **Execution in Airflow:** Place `dags/sdi_pipeline_dag.py` in your Airflow `$AIRFLOW_HOME/dags` folder; it executes daily at `@daily`.
- **Simulation / Testing without Airflow Daemon:**
  ```bash
  python dags/sdi_pipeline_dag.py
  ```

---

### 7. How to Run & Verify Milestone 2

#### Prerequisites
```bash
pip install duckdb openpyxl reportlab tzdata
```

#### Step 1: Run the 2x Live Refresh Simulation
Demonstrates baseline verification, Batch 1 injection, incremental ETL, Batch 2 injection, incremental ETL, and persistence checks:
```bash
python simulate_refreshes.py
```

*(Note: To reset back to clean Milestone 1 baseline at any time, run: `python simulate_refreshes.py --reset`)*

#### Step 2: View the Interactive Web BI Dashboard
Open the standalone dashboard directly in any browser:
```bash
# On Windows PowerShell:
Start-Process dashboard/index.html
# Or double-click dashboard/index.html in File Explorer
```

#### Step 3: Run the Dimensional Query Test Suite
Verify that all 3 business queries return refreshed 2026 data:
```bash
python test_queries/test_query1.py
python test_queries/test_query2.py
python test_queries/test_query3.py
```

#### Step 4: Re-generate the PDF Methodology Report (Optional)
```bash
python build_pdf_report.py
```
Outputs `Phase1_M2_Data_Generation_Report.pdf` (2-page publication-ready document).

#### Step 5: Power BI Desktop Connection
1. Launch Power BI Desktop.
2. Select **Get Data** $\rightarrow$ **Text/CSV**.
3. Point to the files in `bi_exports/`:
   - `bi_channel_performance.csv`
   - `bi_hospital_forecast_accuracy.csv`
   - `bi_fast_slow_moving_cold_chain.csv`
   - `de_observability_metrics.csv`
4. All relationships, dates, and metrics match the pre-optimized schema automatically.
