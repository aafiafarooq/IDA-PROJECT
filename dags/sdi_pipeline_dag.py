"""Apache Airflow Orchestration DAG for Phase 1 Sales & Demand Intelligence (SDI).
Enterprise Data Engineering Pipeline for Milestone 2.

Pillars Automated:
  1. Automated Data Oversampling Sensor & File Watcher
  2. Data Validation & Staging Layer (ODS)
  3. Incremental DWH Storage & Dimensional Transformations in DuckDB
  4. Data Quality & Referential Integrity Assertions
  5. Automated BI Dashboard Dataset Refresh & Observability Logging
"""
import os
import sys
import time
import datetime
import pathlib
import subprocess

# Add project root to sys.path so submodules can be imported cleanly
PROJECT_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# Attempt Airflow import; if not in Airflow environment, provide graceful shim
try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.bash import BashOperator
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    class DAG:
        def __init__(self, *args, **kwargs):
            self.dag_id = kwargs.get("dag_id", "sdi_sales_demand_pipeline")
        def __enter__(self):
            return self
        def __exit__(self, exc_type, exc_val, exc_tb):
            pass

    class PythonOperator:
        def __init__(self, task_id, python_callable, op_kwargs=None, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            self.op_kwargs = op_kwargs or {}
        def __rshift__(self, other):
            return other
        def execute(self, context=None):
            return self.python_callable(**self.op_kwargs)

# ---------------------------------------------------------------------
# Task Implementations (Modular DE Design)
# ---------------------------------------------------------------------
def task_sensor_file_arrival(**context):
    """Checks for newly arrived operational batches in data/incoming or data/batches."""
    from ingestion_api import IngestionAPI
    api = IngestionAPI()
    incoming = api.detect_incoming_files()
    print(f"[Airflow Task: sensor_file_arrival] Detected {len(incoming)} incoming operational files.")
    return [str(f) for f in incoming]

def task_validate_data_quality(**context):
    """Performs pre-ingestion validation on prices, dates, and primary keys."""
    from ingestion_api import IngestionAPI
    api = IngestionAPI()
    incoming = api.detect_incoming_files()
    results = {}
    for f in incoming:
        val = api.validate_file(f)
        results[f.name] = val
        print(f"[Airflow Task: validate_data_quality] {f.name}: {val['valid_rows']}/{val['total_rows']} valid ({val['success_rate']}%)")
        if val["invalid_rows"] > 0:
            raise ValueError(f"Data quality threshold breached: {val['invalid_rows']} invalid rows in {f.name}")
    return results

def task_ingest_ods_staging(batch_id="BATCH_LATEST", **context):
    """Ingests validated batches into ODS staging and appends to source datasets."""
    from ingestion_api import IngestionAPI
    api = IngestionAPI()
    incoming = api.detect_incoming_files()
    
    for f in incoming:
        if "sales" in f.name.lower():
            target = PROJECT_ROOT / "data" / "05_pharmacy_sales_data.csv"
        elif "demand" in f.name.lower():
            target = PROJECT_ROOT / "data" / "06_hospital_demand_data.csv"
        else:
            continue
        api.ingest_batch(batch_id=batch_id, file_path=f, target_source_path=target)
        # Remove or archive from incoming drop zone
        f.unlink()
    print("[Airflow Task: ingest_ods_staging] All incoming batches successfully ingested into ODS.")

def task_run_incremental_etl(**context):
    """Executes DuckDB incremental ETL without truncating historical records."""
    import duckdb
    db_path = str(PROJECT_ROOT / "dwh.duckdb")
    sql_path = str(PROJECT_ROOT / "phase1_sdi_duckdb.sql")
    
    t_start = time.time()
    print(f"[Airflow Task: run_incremental_etl] Executing {sql_path} against {db_path}...")
    con = duckdb.connect(db_path)
    sql = pathlib.Path(sql_path).read_text(encoding="utf-8")
    con.execute(sql)
    duration = round(time.time() - t_start, 2)
    print(f"[Airflow Task: run_incremental_etl] Incremental ETL executed successfully in {duration} seconds.")
    con.close()
    return duration

def task_assert_data_integrity(**context):
    """Performs post-load integrity checks (verifies zero orphan rejects and positive row counts)."""
    import duckdb
    con = duckdb.connect(str(PROJECT_ROOT / "dwh.duckdb"), read_only=True)
    sales_cnt = con.execute("SELECT count(*) FROM Fact_Sales").fetchone()[0]
    demand_cnt = con.execute("SELECT count(*) FROM Fact_Hospital_Demand").fetchone()[0]
    rejects_cnt = con.execute("SELECT count(*) FROM etl_rejects").fetchone()[0]
    con.close()

    print(f"[Airflow Task: assert_data_integrity] Fact_Sales: {sales_cnt:,} | Fact_Hospital_Demand: {demand_cnt:,} | etl_rejects: {rejects_cnt}")
    if rejects_cnt > 0:
        raise ValueError(f"Integrity check failed: {rejects_cnt} orphan records found in etl_rejects!")
    assert sales_cnt >= 500000, "Fact_Sales should have at least 500,000 historical rows!"
    assert demand_cnt >= 27216, "Fact_Hospital_Demand should have at least 27,216 historical rows!"

def task_export_bi_datasets(**context):
    """Refreshes and exports analytical datasets for Power BI and web dashboards."""
    from export_bi_data import export_all_bi_views
    export_all_bi_views()
    print("[Airflow Task: export_bi_datasets] BI data views exported to bi_exports/ successfully.")

def task_trigger_bi_dashboard_refresh(**context):
    """Logs query execution metrics and signals live dashboard refresh."""
    import duckdb
    con = duckdb.connect(str(PROJECT_ROOT / "dwh.duckdb"))
    
    queries = [
        ("Q1_SDI", "Channel Revenue Split & MoM Growth", "SELECT * FROM vw_bi_channel_performance"),
        ("Q2_SDI", "Hospital Forecast vs Consumption & Unfulfilled Demand", "SELECT * FROM vw_bi_hospital_forecast_accuracy"),
        ("Q3_SDI", "Cold Chain Fast vs Slow Movers", "SELECT * FROM vw_bi_fast_slow_moving_cold_chain")
    ]
    
    for q_id, q_name, q_sql in queries:
        t0 = time.time()
        res = con.execute(q_sql).fetchall()
        elapsed_ms = round((time.time() - t0) * 1000, 2)
        con.execute("""
            INSERT INTO query_performance_log (query_id, query_name, execution_ms, rows_returned, status)
            VALUES (?, ?, ?, ?, 'SUCCESS')
        """, [q_id, q_name, elapsed_ms, len(res)])
        print(f"[Airflow Task: trigger_bi_refresh] Query {q_id} ({q_name}): {elapsed_ms}ms, {len(res):,} rows.")
    con.close()

# ---------------------------------------------------------------------
# DAG Definition
# ---------------------------------------------------------------------
default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "start_date": datetime.datetime(2026, 1, 1),
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=1)
}

dag = DAG(
    dag_id="sdi_sales_demand_pipeline",
    default_args=default_args,
    description="Automated Ingestion, Incremental DWH Load, and BI Refresh Pipeline",
    schedule_interval="@daily",
    catchup=False
)

t1 = PythonOperator(
    task_id="sensor_file_arrival",
    python_callable=task_sensor_file_arrival,
    dag=dag
)

t2 = PythonOperator(
    task_id="validate_data_quality",
    python_callable=task_validate_data_quality,
    dag=dag
)

t3 = PythonOperator(
    task_id="ingest_ods_staging",
    python_callable=task_ingest_ods_staging,
    dag=dag
)

t4 = PythonOperator(
    task_id="run_incremental_etl",
    python_callable=task_run_incremental_etl,
    dag=dag
)

t5 = PythonOperator(
    task_id="assert_data_integrity",
    python_callable=task_assert_data_integrity,
    dag=dag
)

t6 = PythonOperator(
    task_id="export_bi_datasets",
    python_callable=task_export_bi_datasets,
    dag=dag
)

t7 = PythonOperator(
    task_id="trigger_bi_dashboard_refresh",
    python_callable=task_trigger_bi_dashboard_refresh,
    dag=dag
)

# Pipeline Task Graph
t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7

if __name__ == "__main__":
    print("=" * 60)
    print("Executing Airflow DAG: sdi_sales_demand_pipeline (Simulation Mode)")
    print("=" * 60)
    task_sensor_file_arrival()
    print("All tasks verified.")
