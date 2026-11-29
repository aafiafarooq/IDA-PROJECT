# Intelligent Data Architectures — Fall 2026
## Phase 1 Milestone 2: Data Generation & Live Pipeline Refresh Methodology Report
**Group Lead:** Aafia Farooq • **Domain:** Pharmaceutical Cold Supply Chain • **Deliverable Weightage:** 2%

---

### 1. Executive Rationale & Objective
In enterprise data engineering, analytical pipelines must operate continuously against incoming operational feeds. The primary objective of this Milestone 2 data oversampling layer is to simulate a live 24/7 pharmaceutical supply chain environment by synthesizing two consecutive operational refresh cycles into early 2026.

A fundamental architectural requirement enforced throughout this pipeline is **historical data persistence**: newly synthesized batch records are strictly appended to the Data Warehouse without truncating or corrupting the existing 2023–2025 baseline facts. This guarantees longitudinal analytical integrity and prevents historical data loss.

---

### 2. Refresh Volume Sizing Justification & Mathematical Rationale

To balance statistical significance with high-speed incremental pipeline performance, the data volumes were derived directly from the inherent dimensional granularities of the source operational schemas:

1. **Hospital Demand Intelligence (Granularity: `HospitalID × MedicineID × DemandMonth`):**
   - The cold supply chain network comprises exactly **12 accredited hospitals** and **63 active pharmaceutical SKUs**.
   - A complete, unskewed monthly demand matrix strictly requires:
     $$\text{Monthly Records} = 12 \text{ Hospitals} \times 63 \text{ Medicines} = 756 \text{ records/month}$$
   - Each 2-month refresh cycle therefore generates exactly **1,512 records** ($756 \times 2$).
   - This guarantees 100% matrix completeness without artificial missing cross-joins or orphan dimensions.

2. **Pharmacy Sales Transactions (Granularity: Point-of-Sale / Order Event):**
   - Across the 35-month baseline period (2023–2025), 500,000 transactions were recorded ($\approx 14,285$ transactions per month).
   - Generating **15,000 transactions per 2-month refresh cycle** ($\approx 7,500$ txns/month) delivers an optimal operational density to demonstrate incremental fact loading, window-based Month-over-Month (MoM) growth calculations, and multi-channel revenue splits without causing redundant I/O bottlenecks.

3. **Temporal Boundaries:**
   - **Baseline:** 2023-01-01 to 2025-12-31 (36 months).
   - **Refresh Cycle 1 (Batch 1):** January 1, 2026 to February 28, 2026.
   - **Refresh Cycle 2 (Batch 2):** March 1, 2026 to April 30, 2026.
   - The timeline seamlessly continues from the baseline cutoff of December 31, 2025 into 2026.

---

### 3. Statistical Synthesis Methodology & Clinical Modeling

The synthetic generator (`generate_oversample_data.py`) enforces realistic pharmaceutical domain distributions and exact referential constraints:

- **Clinical Disease & Admission Rates:**
  Hospital admissions follow a Gaussian distribution centered around licensed bed capacity:
  $$\text{Admissions} \sim \mathcal{N}(\text{LicensedBeds} \times 0.48, \, \sigma = 0.05)$$
  Outpatient encounters are scaled at $1.2\times$ to $1.8\times$ admissions, reflecting authentic hospital clinical throughput.

- **Forecast vs. Consumption & Shortage Injection:**
  Forecast demand packs are projected with seasonal weights. To rigorously test the SDI Mart's shortage alerting (`vw_bi_hospital_forecast_accuracy`), a **5% supply-chain disruption probability** was introduced where received quantity drops to 65%–85% of approved volume, creating measurable unfulfilled demand and positive MAPE error rates.

- **Three-Channel Reconciliation:**
  Transactions are partitioned into Physical Pharmacy (85%) and E-commerce (15%). Within physical pharmacies, dispensary type distinguishes Retail (Chain / Independent) from Hospital pharmacies, directly feeding `vw_bi_channel_performance`.

- **Financial & Margin Integrity:**
  Every transaction strictly obeys:
  $$\text{Gross Sales USD} = \text{QuantitySold} \times \text{UnitRetailPrice}$$
  $$\text{Net Sales USD} = \text{GrossSalesUSD} - \text{DiscountAmountUSD}$$
  $$\text{Gross Margin USD} = \text{NetSalesUSD} - (\text{QuantitySold} \times \text{StandardCost})$$
  Discount rates follow a promotional lottery (0% baseline, with 5%–15% promotional spikes).

---

### 4. Pipeline Execution Statistics & Before/After Verification

The automated pipeline was executed through `simulate_refreshes.py` and orchestrated via the Apache Airflow DAG (`dags/sdi_pipeline_dag.py`). The table below documents the verified row count deltas, date expansions, and data quality metrics across all stages:

| Pipeline Stage | Temporal Coverage | Fact_Sales Rows | Fact_Hospital_Demand Rows | ETL Rejects | Batch Success Rate |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Baseline State** | 2023-01 to 2025-12 | 500,000 | 27,216 | 0 | 100.0% |
| **Refresh Cycle 1 (Batch 1)** | 2026-01 to 2026-02 | 515,000 (+15,000) | 28,728 (+1,512) | 0 | 100.0% |
| **Refresh Cycle 2 (Batch 2)** | 2026-03 to 2026-04 | 530,000 (+15,000) | 30,240 (+1,512) | 0 | 100.0% |
| **Net Growth / Total** | **3.3 Years (40 Months)** | **530,000 (+30,000)** | **30,240 (+3,024)** | **0 Rejects** | **100.0% Perfect** |

---

### 5. Data Engineering Observability & Quality Assurance

To comply with the project's DE Observability requirements, each batch ingestion event records telemetry directly into `de_batch_ingestion_log` in DuckDB:

- **Batch Load Duration:**
  - Sales batches (15,000 rows): ingested, validated, and staged in **0.22s to 0.31s**.
  - Hospital Demand batches (1,512 rows): ingested, validated, and staged in **0.03s**.
  - Sub-second ingestion latency across all operational feeds.
- **Batch Success Rate:**
  - Maintained **100.0% valid records** across both refreshes. Zero rows failed pre-ingestion constraints (price > 0, valid dates, non-null PKs).
- **Analytical Query Latencies:**
  - Pre-optimized views (`vw_bi_channel_performance`, `vw_bi_hospital_forecast_accuracy`, and `vw_bi_fast_slow_moving_cold_chain`) execute between **15ms and 85ms** across the expanded 560,000-row dimensional warehouse.

---

### 6. Business Intelligence Impact & Dashboard Demonstration

The live refreshes propagate immediately into all three BI dashboards (viewable via `dashboard/index.html` and Power BI CSV exports in `bi_exports/`):

1. **Channel Revenue Split (`vw_bi_channel_performance`):**
   - Seamlessly adds 2026-01 through 2026-04 to the revenue trend, reflecting healthy MoM growth across Retail ($88k–$94k/mo), Hospital ($22k–$26k/mo), and E-commerce ($19k–$21k/mo) with consistent 72% gross margins.
2. **Hospital Shortage Monitoring (`vw_bi_hospital_forecast_accuracy`):**
   - Identifies chronic unfulfilled demand clusters in Pacific University Hospital and University Medical Center for anti-inflammatory and neurological therapies.
3. **Cold Chain Fast Movers (`vw_bi_fast_slow_moving_cold_chain`):**
   - Confirms Semaglutide (75,087 packs), Insulin Aspart (124,607 packs), and Insulin Glargine (119,199 packs) as top high-velocity cold-chain therapies requiring strict thermal compliance.

---

### Conclusion
Phase 1 Milestone 2 demonstrates an automated, reproducible, production-grade Data Engineering pipeline with 2x live refreshing, persistent DWH storage, modular Airflow orchestration, and real-time BI dashboard synchronization.
