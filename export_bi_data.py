"""Exports analytical BI views and DE observability metrics from DuckDB.
Phase 1 Milestone 2: Intelligent Data Architectures (Fall 2026).

Produces CSV & JSON exports ready for:
  - Microsoft Power BI (.pbix import)
  - Apache Superset / Tableau
  - Interactive HTML5 / Chart.js Web Dashboard
"""
import os
import sys
import json
import csv
import pathlib
import duckdb

DB_FILE = "dwh.duckdb"
EXPORT_DIR = pathlib.Path("bi_exports")

def export_all_bi_views(db_path=DB_FILE, export_dir=EXPORT_DIR, con=None):
    """Exports all SDI dimensional views and observability metrics to CSV and JSON."""
    export_dir = pathlib.Path(export_dir)
    export_dir.mkdir(parents=True, exist_ok=True)
    own_connection = False
    if con is None:
        con = duckdb.connect(db_path)
        own_connection = True

    views = [
        ("vw_bi_channel_performance", "bi_channel_performance.csv"),
        ("vw_bi_hospital_forecast_accuracy", "bi_hospital_forecast_accuracy.csv"),
        ("vw_bi_fast_slow_moving_cold_chain", "bi_fast_slow_moving_cold_chain.csv"),
    ]

    import datetime
    summary = {
        "export_timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "fact_sales_total_rows": con.execute("SELECT count(*) FROM Fact_Sales").fetchone()[0],
        "fact_demand_total_rows": con.execute("SELECT count(*) FROM Fact_Hospital_Demand").fetchone()[0],
        "sales_date_range": con.execute("SELECT min(SaleDateKey), max(SaleDateKey) FROM Fact_Sales").fetchall()[0],
        "demand_month_range": con.execute("SELECT min(DemandMonthKey), max(DemandMonthKey) FROM Fact_Hospital_Demand").fetchall()[0],
        "views": {}
    }

    for view_name, csv_filename in views:
        csv_path = export_dir / csv_filename
        # DuckDB high-speed COPY TO CSV
        con.execute(f"COPY (SELECT * FROM {view_name}) TO '{csv_path.as_posix()}' (HEADER, DELIMITER ',')")
        row_count = con.execute(f"SELECT count(*) FROM {view_name}").fetchone()[0]
        summary["views"][view_name] = {
            "file": csv_filename,
            "rows": row_count
        }
        print(f"Exported {view_name} ({row_count:,} rows) -> {csv_path}")

    # Observability log export
    try:
        obs_csv = export_dir / "de_observability_metrics.csv"
        con.execute(f"""
            COPY (
                SELECT log_id, batch_id, file_source, rows_processed, load_duration_seconds,
                       success_rate_pct, status, ingested_at
                FROM de_batch_ingestion_log
                ORDER BY ingested_at DESC
            ) TO '{obs_csv.as_posix()}' (HEADER, DELIMITER ',')
        """)
        obs_count = con.execute("SELECT count(*) FROM de_batch_ingestion_log").fetchone()[0]
        print(f"Exported de_batch_ingestion_log ({obs_count:,} rows) -> {obs_csv}")
    except Exception as e:
        print(f"Notice: de_batch_ingestion_log not yet populated ({e})")

    # Export query performance log
    try:
        perf_csv = export_dir / "query_performance_log.csv"
        con.execute(f"""
            COPY (SELECT * FROM query_performance_log ORDER BY executed_at DESC) 
            TO '{perf_csv.as_posix()}' (HEADER, DELIMITER ',')
        """)
        perf_count = con.execute("SELECT count(*) FROM query_performance_log").fetchone()[0]
        print(f"Exported query_performance_log ({perf_count:,} rows) -> {perf_csv}")
    except Exception as e:
        print(f"Notice: query_performance_log export error: {e}")

    summary_file = export_dir / "dashboard_summary.json"
    with open(summary_file, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, default=str)
    print(f"Exported dashboard summary -> {summary_file}")

    if own_connection:
        con.close()
    return summary

if __name__ == "__main__":
    export_all_bi_views()
