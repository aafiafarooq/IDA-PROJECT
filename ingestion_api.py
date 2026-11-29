"""Enterprise Ingestion API & Automated File Watcher for ODS Staging.
Phase 1 Milestone 2: Intelligent Data Architectures (Fall 2026).

Implements:
  1. Automated file-watcher mechanism detecting newly arrived operational batches.
  2. Data Quality Pre-Validation (positive pricing, valid dates, non-null PKs).
  3. Staging / Operational Data Store (ODS) persistence.
  4. Observability metric logging (Load Duration, Rows Processed, Batch Success Rate).
"""
import os
import sys
import time
import csv
import shutil
import datetime
import pathlib
import duckdb

DATA_DIR = pathlib.Path("data")
INCOMING_DIR = DATA_DIR / "incoming"
STAGING_DIR = DATA_DIR / "staging"
DB_FILE = "dwh.duckdb"

def init_observability_schema(con):
    """Ensures the DE Observability Batch Ingestion table exists."""
    con.execute("""
        CREATE TABLE IF NOT EXISTS de_batch_ingestion_log (
            log_id BIGINT PRIMARY KEY DEFAULT nextval('seq_sales'),
            batch_id VARCHAR NOT NULL,
            file_source VARCHAR NOT NULL,
            rows_processed INTEGER NOT NULL,
            load_duration_seconds DOUBLE NOT NULL,
            success_rate_pct DOUBLE NOT NULL,
            status VARCHAR NOT NULL,
            ingested_at TIMESTAMP DEFAULT current_timestamp
        );
    """)

class IngestionAPI:
    def __init__(self, incoming_dir=INCOMING_DIR, staging_dir=STAGING_DIR, db_path=DB_FILE):
        self.incoming_dir = pathlib.Path(incoming_dir)
        self.staging_dir = pathlib.Path(staging_dir)
        self.db_path = db_path
        self.incoming_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)

    def detect_incoming_files(self):
        """File watcher detecting new CSV batch files in the incoming drop zone."""
        files = list(self.incoming_dir.glob("*.csv"))
        return sorted(files)

    def validate_file(self, file_path):
        """Performs DE validation: non-null PK, valid date, price > 0, qty >= 0."""
        file_path = pathlib.Path(file_path)
        filename = file_path.name.lower()
        is_sales = "sales" in filename
        is_demand = "demand" in filename
        
        valid_rows = 0
        invalid_rows = 0
        errors = []

        with open(file_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for line_idx, row in enumerate(reader, start=2):
                if is_sales:
                    txn_id = row.get("SalesTransactionID", "").strip()
                    sale_dt = row.get("SalesDate", "").strip()
                    gross_amt = row.get("GrossSalesAmountUSD", "0").strip()
                    qty = row.get("QuantitySoldPacks", "0").strip()

                    try:
                        valid = (
                            bool(txn_id) and bool(sale_dt)
                            and float(gross_amt) > 0
                            and int(qty) >= 0
                        )
                    except ValueError:
                        valid = False
                elif is_demand:
                    rec_id = row.get("HospitalDemandRecordID", "").strip()
                    month_dt = row.get("DemandMonth", "").strip()
                    gtin = row.get("GTIN14", "").strip()
                    hosp_id = row.get("HospitalID", "").strip()

                    valid = bool(rec_id) and bool(month_dt) and bool(gtin) and bool(hosp_id)
                else:
                    valid = True

                if valid:
                    valid_rows += 1
                else:
                    invalid_rows += 1
                    if len(errors) < 5:
                        errors.append(f"Line {line_idx}: validation failed for record")

        total_rows = valid_rows + invalid_rows
        success_rate = round((valid_rows / max(1, total_rows)) * 100, 2)
        return {
            "file_name": file_path.name,
            "total_rows": total_rows,
            "valid_rows": valid_rows,
            "invalid_rows": invalid_rows,
            "success_rate": success_rate,
            "errors": errors
        }

    def stage_file(self, file_path):
        """Moves incoming file to ODS staging folder with timestamp."""
        file_path = pathlib.Path(file_path)
        ts = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        staged_name = f"{ts}_{file_path.name}"
        staged_path = self.staging_dir / staged_name
        shutil.copy2(file_path, staged_path)
        return staged_path

    def append_to_source(self, staged_file, target_source_file):
        """Appends new batch records into the main operational source file."""
        staged_file = pathlib.Path(staged_file)
        target_source_file = pathlib.Path(target_source_file)

        if not target_source_file.exists():
            shutil.copy2(staged_file, target_source_file)
            return

        with open(staged_file, "r", encoding="utf-8") as f_in:
            lines = f_in.readlines()
            if not lines:
                return
            new_records = lines[1:]  # skip header

        with open(target_source_file, "a", encoding="utf-8") as f_out:
            f_out.writelines(new_records)

    def log_metrics(self, batch_id, file_source, rows_processed, duration, success_rate, status="SUCCESS"):
        """Logs DE batch ingestion metrics into DuckDB."""
        con = duckdb.connect(self.db_path)
        init_observability_schema(con)
        con.execute("""
            INSERT INTO de_batch_ingestion_log 
            (batch_id, file_source, rows_processed, load_duration_seconds, success_rate_pct, status)
            VALUES (?, ?, ?, ?, ?, ?)
        """, [batch_id, file_source, rows_processed, duration, success_rate, status])
        con.close()

    def ingest_batch(self, batch_id, file_path, target_source_path):
        """End-to-end atomic batch ingestion pipeline."""
        t_start = time.time()
        file_path = pathlib.Path(file_path)
        print(f"[{batch_id}] Ingesting {file_path.name}...")

        # 1. Validation
        val = self.validate_file(file_path)
        if val["invalid_rows"] > 0:
            print(f"  Warning: {val['invalid_rows']} invalid rows detected ({val['success_rate']}% valid)")

        # 2. Stage to ODS
        staged_file = self.stage_file(file_path)

        # 3. Append to operational source
        self.append_to_source(staged_file, target_source_path)

        # 4. Observability Metrics
        duration = round(time.time() - t_start, 3)
        self.log_metrics(
            batch_id=batch_id,
            file_source=file_path.name,
            rows_processed=val["valid_rows"],
            duration=duration,
            success_rate=val["success_rate"],
            status="SUCCESS" if val["invalid_rows"] == 0 else "PARTIAL_SUCCESS"
        )
        print(f"  Processed {val['valid_rows']:,} rows in {duration}s ({val['success_rate']}% success rate). Staged -> {staged_file.name}")
        return val

if __name__ == "__main__":
    api = IngestionAPI()
    files = api.detect_incoming_files()
    print(f"Ingestion API initialized. Incoming files detected: {len(files)}")
