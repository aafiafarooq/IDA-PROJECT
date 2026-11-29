"""Data Oversampling & Live Operational Stream Generator.
Phase 1 Milestone 2: Intelligent Data Architectures (Fall 2026).

Synthesizes new operational batches into 2026 to simulate live data refreshes
without truncating historical DWH records.

Generates:
  - Batch 1 (Refresh 1): Jan 1, 2026 - Feb 28, 2026
      * 15,000 pharmacy sales transactions (SALE-000500001 to SALE-000515000)
      * 1,512 hospital monthly demand records (HDEM-00027217 to HDEM-00028728)
  - Batch 2 (Refresh 2): Mar 1, 2026 - Apr 30, 2026
      * 15,000 pharmacy sales transactions (SALE-000515001 to SALE-000530000)
      * 1,512 hospital monthly demand records (HDEM-00028729 to HDEM-00030240)

Usage:
  python generate_oversample_data.py --all
  python generate_oversample_data.py --batch 1
  python generate_oversample_data.py --batch 2
"""
import sys
import os
import csv
import random
import datetime
import pathlib
import duckdb

RANDOM_SEED = 42
DATA_DIR = pathlib.Path("data")
BATCHES_DIR = DATA_DIR / "batches"
INCOMING_DIR = DATA_DIR / "incoming"

SALES_HEADERS = [
    "SalesTransactionID", "SalesDate", "SalesTimestampUTC", "SalesChannel", "PharmacyID",
    "PharmacyGLN", "PharmacyName", "PharmacyType", "HospitalID", "PharmacyCity",
    "PharmacyState", "CountryCode", "PharmacyOrderID", "PharmacyDeliveryID", "PharmacyDeliveryDate",
    "DeliveryQuantityPacks", "DeliveryOTIFFlag", "WarehouseLotID", "SourceWarehouseID",
    "ProductionBatchID", "MedicineID", "GTIN14", "DiseaseCategory", "GenericName",
    "BatchExpiryDate", "DaysToExpiryAtSale", "QuantitySoldPacks", "UnitRetailPriceUSD",
    "GrossSalesAmountUSD", "DiscountAmountUSD", "NetSalesAmountUSD", "SalesTaxUSD",
    "CostOfGoodsSoldUSD", "GrossMarginUSD", "PromotionCode", "PrescriptionRequiredFlag",
    "PrescriptionID", "CustomerSegment", "PayerType", "PaymentMethod", "EcommerceDeliveryStatus",
    "ReturnFlag", "ReturnedQuantityPacks", "SaleStatus", "SourceSystem"
]

DEMAND_HEADERS = [
    "HospitalDemandRecordID", "DemandMonth", "HospitalID", "HospitalGLN", "HospitalName",
    "HospitalType", "HospitalPharmacyID", "City", "State", "CountryCode", "LicensedBeds",
    "ICUBeds", "AverageOccupancyRatePct", "TraumaLevel", "CatchmentPopulation", "MedicineID",
    "GTIN14", "GenericName", "DiseaseCategory", "ICD10Category", "EstimatedDiseaseCases",
    "DiseaseRelatedAdmissions", "OutpatientEncounters", "ForecastDemandPacks",
    "RequestedQuantityPacks", "ApprovedQuantityPacks", "ReceivedQuantityPacks",
    "EmergencyRequestQuantityPacks", "OpeningStockPacks", "DispensedQuantityPacks",
    "ConsumedQuantityPacks", "WastageQuantityPacks", "ClosingStockPacks", "UnfulfilledDemandPacks",
    "StockoutDays", "ServiceLevelPct", "MedicationRequestStatus", "FormularyStatus",
    "AverageLeadTimeDays", "DemandTrendIndex", "SourceSystem"
]

def load_master_metadata():
    """Extracts reference medicines, hospitals, and pharmacies from existing data/DWH."""
    con = duckdb.connect("dwh.duckdb", read_only=True)
    
    # Medicines (63 SKUs)
    meds = con.execute("""
        SELECT DISTINCT m.MedicineID, m.InternalSKU, m.GTIN14, m.MedName, m.DiseaseCategory,
               m.ICD10Category, m.TherapeuticClass, m.ColdChainFlag,
               TRY_CAST(rm.UnitManufacturingCostUSD AS DOUBLE) AS Cost,
               TRY_CAST(rm.RecommendedRetailPriceUSD AS DOUBLE) AS Price,
               rm.PrescriptionClass
        FROM DimMedicine m
        LEFT JOIN raw_master rm ON rm.MedicineID = m.MedicineID
        WHERE m.IsCurrent
        ORDER BY m.MedicineID
    """).fetchall()
    
    # Hospitals (12 facilities)
    hospitals = con.execute("""
        SELECT DISTINCT HospitalID, HospitalGLN, HospitalName, HospitalType, HospitalPharmacyID,
               City, State, CountryCode, LicensedBeds, ICUBeds, AverageOccupancyRatePct, TraumaLevel, CatchmentPopulation
        FROM raw_demand
        ORDER BY HospitalID
    """).fetchall()
    
    # Pharmacies (60 retail/hospital pharmacies)
    pharmacies = con.execute("""
        SELECT DISTINCT PharmacyID, PharmacyGLN, PharmacyName, PharmacyType, HospitalID,
               PharmacyCity, PharmacyState, CountryCode
        FROM raw_sales
        ORDER BY PharmacyID
    """).fetchall()
    
    con.close()
    return meds, hospitals, pharmacies

def generate_sales_batch(batch_num, start_date, end_date, start_id, num_rows, meds, pharmacies):
    """Generates a batch of synthetic sales transactions for early 2026."""
    rows = []
    days_range = (end_date - start_date).days + 1
    customer_segments = ["Adult chronic care", "General wellness", "Pediatric", "Senior care", "Specialty oncology"]
    payer_types = ["Cash", "Commercial Insurance", "Government program", "Medicare Part D"]
    payment_methods = ["Cash", "Credit Card", "Debit Card", "Mobile Wallet"]
    promo_codes = [None, None, None, "LOYALTY5", "WINTER10", "HEALTH15", "SENIOR5"]

    for i in range(num_rows):
        txn_id = f"SALE-{start_id + i:09d}"
        day_offset = random.randint(0, days_range - 1)
        sale_dt = start_date + datetime.timedelta(days=day_offset)
        hour = random.randint(8, 21)
        minute = random.randint(0, 59)
        sec = random.randint(0, 59)
        ts_utc = f"{sale_dt.isoformat()}T{hour:02d}:{minute:02d}:{sec:02d}Z"

        # Select Pharmacy & Channel
        pharm = random.choice(pharmacies)
        p_id, p_gln, p_name, p_type, p_hosp_id, p_city, p_state, p_country = pharm
        
        # 85% Physical Pharmacy, 15% Ecommerce
        if random.random() < 0.15:
            sales_channel = "Ecommerce"
            ecom_status = random.choice(["Delivered", "In transit", "Shipped"])
        else:
            sales_channel = "Physical Pharmacy"
            ecom_status = "Not applicable"

        # Select Medicine
        med = random.choice(meds)
        m_id, m_sku, m_gtin, m_name, m_disease, m_icd, m_class, m_cold, m_cost, m_price, m_rx = med
        m_cost = m_cost or 2.50
        m_price = m_price or 5.00

        qty = random.choices([1, 2, 3, 4, 5], weights=[60, 25, 9, 4, 2])[0]
        # Slight price jitter (±3%)
        unit_price = round(m_price * random.uniform(0.97, 1.03), 2)
        gross_amt = round(qty * unit_price, 2)
        
        # Discount logic
        promo = random.choice(promo_codes)
        if promo == "LOYALTY5":
            discount = round(gross_amt * 0.05, 2)
        elif promo in ("WINTER10", "SENIOR5"):
            discount = round(gross_amt * 0.10, 2)
        elif promo == "HEALTH15":
            discount = round(gross_amt * 0.15, 2)
        else:
            discount = 0.0

        net_amt = round(gross_amt - discount, 2)
        tax = round(net_amt * 0.06, 2)
        cogs = round(qty * m_cost, 2)
        gross_margin = round(net_amt - cogs, 2)

        days_to_exp = random.randint(380, 820)
        batch_exp = sale_dt + datetime.timedelta(days=days_to_exp)
        otif = "Y" if random.random() < 0.88 else "N"
        rx_req = "Y" if m_rx == "Prescription" else "N"
        rx_id = f"RX-{start_id + i:09d}" if rx_req == "Y" else ""

        rows.append([
            txn_id, sale_dt.isoformat(), ts_utc, sales_channel, p_id,
            p_gln, p_name, p_type, p_hosp_id or "", p_city,
            p_state, p_country, f"PHO-{random.randint(10000, 99999):07d}",
            f"PHD-{random.randint(10000, 99999):07d}", (sale_dt - datetime.timedelta(days=5)).isoformat(),
            random.randint(500, 2000), otif, f"WHLOT-{random.randint(1000, 9999):07d}",
            f"WH{random.randint(1, 6):03d}", f"B26-PLT0{random.randint(1, 3)}-{random.randint(100000, 999999)}",
            m_id, m_gtin, m_disease, m_name, batch_exp.isoformat(),
            days_to_exp, qty, unit_price, gross_amt, discount,
            net_amt, tax, cogs, gross_margin, promo or "None",
            rx_req, rx_id, random.choice(customer_segments),
            random.choice(payer_types), random.choice(payment_methods),
            ecom_status, "N", 0, "Completed", "PHARMACY_POS"
        ])
    return rows

def generate_demand_batch(batch_num, months, start_id, meds, hospitals):
    """Generates monthly hospital demand records (12 hospitals x 63 meds x len(months))."""
    rows = []
    rec_counter = start_id

    for m_dt in months:
        for hosp in hospitals:
            (h_id, h_gln, h_name, h_type, h_pharm_id, h_city, h_state,
             h_country, beds, icu_beds, occ, trauma, pop) = hosp
            
            beds = int(beds or 500)
            icu_beds = int(icu_beds or 50)
            occ = float(occ or 75.0)
            
            for med in meds:
                (m_id, m_sku, m_gtin, m_name, m_disease, m_icd, m_class,
                 m_cold, m_cost, m_price, m_rx) = med
                
                rec_id = f"HDEM-{rec_counter:08d}"
                rec_counter += 1

                # Clinical admissions & encounters
                cases = int(beds * random.uniform(2.8, 4.6))
                admissions = int(cases * random.uniform(0.40, 0.55))
                outpatients = int(cases * random.uniform(1.2, 1.8))

                # Pack forecasting
                forecast = int(random.uniform(120, 380))
                if m_cold == "Y":
                    forecast = int(forecast * 1.15)  # High-demand cold chain
                
                req = int(forecast * random.uniform(0.92, 1.18))
                approved = int(req * random.uniform(0.95, 1.00))
                
                # Introduce occasional supply shortages (5% probability)
                if random.random() < 0.05:
                    received = int(approved * random.uniform(0.65, 0.85))
                else:
                    received = int(approved * random.uniform(0.95, 1.00))
                
                unfulfilled = max(0, req - received)
                emerg_req = int(unfulfilled * 0.5) if unfulfilled > 40 else 0
                
                opening_stock = random.randint(80, 220)
                dispensed = min(opening_stock + received, int(forecast * random.uniform(0.88, 1.05)))
                consumed = int(dispensed * random.uniform(0.96, 1.00))
                wastage = random.choices([0, 1, 2, 4], weights=[80, 14, 5, 1])[0]
                closing_stock = opening_stock + received - consumed - wastage
                
                stockout_days = random.randint(1, 4) if unfulfilled > 35 else 0
                svc_level = round((received / max(1, req)) * 100, 1)
                lead_time = random.randint(8, 14)
                trend_idx = round(random.uniform(0.88, 1.22), 3)

                rows.append([
                    rec_id, m_dt.strftime("%Y-%m-%d"), h_id, h_gln, h_name,
                    h_type, h_pharm_id or "", h_city, h_state, h_country,
                    beds, icu_beds, occ, trauma, pop,
                    m_id, m_gtin, m_name, m_disease, m_icd,
                    cases, admissions, outpatients, forecast,
                    req, approved, received, emerg_req,
                    opening_stock, dispensed, consumed, wastage,
                    closing_stock, unfulfilled, stockout_days, svc_level,
                    "Completed", "Formulary", lead_time, trend_idx,
                    "HOSPITAL_ERP_FHIR_EXPORT"
                ])
    return rows

def write_csv(filepath, headers, rows):
    """Writes tabular data to CSV file."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    print(f"Generated {len(rows):,} rows -> {filepath}")

def generate_all():
    random.seed(RANDOM_SEED)
    print("Loading master dimension metadata from dwh.duckdb...")
    meds, hospitals, pharmacies = load_master_metadata()
    print(f"Loaded {len(meds)} medicines, {len(hospitals)} hospitals, {len(pharmacies)} pharmacies.")

    # -------------------------------------------------------------
    # BATCH 1: Jan - Feb 2026
    # -------------------------------------------------------------
    print("\n--- Generating Batch 1 (Refresh 1: Jan - Feb 2026) ---")
    b1_dir = BATCHES_DIR / "batch_1"
    b1_sales_rows = generate_sales_batch(
        batch_num=1,
        start_date=datetime.date(2026, 1, 1),
        end_date=datetime.date(2026, 2, 28),
        start_id=500001,
        num_rows=15000,
        meds=meds,
        pharmacies=pharmacies
    )
    b1_demand_rows = generate_demand_batch(
        batch_num=1,
        months=[datetime.date(2026, 1, 1), datetime.date(2026, 2, 1)],
        start_id=27217,
        meds=meds,
        hospitals=hospitals
    )
    write_csv(b1_dir / "05_pharmacy_sales_batch1.csv", SALES_HEADERS, b1_sales_rows)
    write_csv(b1_dir / "06_hospital_demand_batch1.csv", DEMAND_HEADERS, b1_demand_rows)

    # -------------------------------------------------------------
    # BATCH 2: Mar - Apr 2026
    # -------------------------------------------------------------
    print("\n--- Generating Batch 2 (Refresh 2: Mar - Apr 2026) ---")
    b2_dir = BATCHES_DIR / "batch_2"
    b2_sales_rows = generate_sales_batch(
        batch_num=2,
        start_date=datetime.date(2026, 3, 1),
        end_date=datetime.date(2026, 4, 30),
        start_id=515001,
        num_rows=15000,
        meds=meds,
        pharmacies=pharmacies
    )
    b2_demand_rows = generate_demand_batch(
        batch_num=2,
        months=[datetime.date(2026, 3, 1), datetime.date(2026, 4, 1)],
        start_id=28729,
        meds=meds,
        hospitals=hospitals
    )
    write_csv(b2_dir / "05_pharmacy_sales_batch2.csv", SALES_HEADERS, b2_sales_rows)
    write_csv(b2_dir / "06_hospital_demand_batch2.csv", DEMAND_HEADERS, b2_demand_rows)

    print("\nData synthesis complete! Total synthesized records:")
    print(f"  * Sales Transactions: 30,000 new rows (15,000 per refresh)")
    print(f"  * Hospital Demand:     3,024 new rows (1,512 per refresh)")
    print(f"Batches are stored safely in: {BATCHES_DIR}")

if __name__ == "__main__":
    generate_all()
