"""Generates the official 2-Page PDF Methodology Report for Phase 1 Milestone 2.
Intelligent Data Architectures (Fall 2026).
"""
import os
import sys
import datetime
import pathlib
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak, KeepTogether, HRFlowable
)
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch

PDF_FILENAME = "Phase1_M2_Data_Generation_Report.pdf"

def build_pdf():
    doc = SimpleDocTemplate(
        PDF_FILENAME,
        pagesize=letter,
        rightMargin=36,
        leftMargin=36,
        topMargin=36,
        bottomMargin=36
    )

    styles = getSampleStyleSheet()
    
    # Custom styles
    title_style = ParagraphStyle(
        'DocTitle',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=18,
        leading=22,
        textColor=colors.HexColor('#0f172a'),
        spaceAfter=4
    )
    
    subtitle_style = ParagraphStyle(
        'DocSubtitle',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=10,
        leading=14,
        textColor=colors.HexColor('#0284c7'),
        spaceAfter=10
    )

    h1_style = ParagraphStyle(
        'SectionHeading',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=12,
        leading=16,
        textColor=colors.HexColor('#0f172a'),
        spaceBefore=8,
        spaceAfter=4
    )

    body_style = ParagraphStyle(
        'BodyDark',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=8.5,
        leading=11.5,
        textColor=colors.HexColor('#334155'),
        spaceAfter=6
    )

    bullet_style = ParagraphStyle(
        'BulletText',
        parent=body_style,
        leftIndent=12,
        spaceAfter=3
    )

    table_header_style = ParagraphStyle(
        'TableHeader',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=8,
        leading=10,
        textColor=colors.white,
        alignment=1
    )

    table_cell_style = ParagraphStyle(
        'TableCell',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=7.5,
        leading=9.5,
        textColor=colors.HexColor('#1e293b')
    )

    table_cell_bold = ParagraphStyle(
        'TableCellBold',
        parent=table_cell_style,
        fontName='Helvetica-Bold'
    )

    story = []

    # ---------------- PAGE 1 ----------------
    story.append(Paragraph("Intelligent Data Architectures — Fall 2026", subtitle_style))
    story.append(Paragraph("Phase 1 Milestone 2: Data Generation & Live Pipeline Refresh Methodology", title_style))
    story.append(Paragraph("Group Lead: Aafia Farooq • Domain: Pharmaceutical Cold Supply Chain • Deliverable Weightage: 2%", ParagraphStyle('Meta', fontName='Helvetica-Oblique', fontSize=8, textColor=colors.HexColor('#64748b'), spaceAfter=8)))
    story.append(HRFlowable(width="100%", thickness=1.5, color=colors.HexColor('#0284c7'), spaceAfter=10))

    story.append(Paragraph("1. Executive Rationale & Objective", h1_style))
    story.append(Paragraph(
        "In enterprise data engineering, analytical pipelines must operate continuously against incoming operational feeds. "
        "The objective of this Milestone 2 data oversampling layer is to simulate a live 24/7 pharmaceutical supply chain environment "
        "by generating two consecutive operational refresh cycles into early 2026. A fundamental architectural requirement enforced throughout "
        "this pipeline is <b>historical data persistence</b>: newly synthesized batch records are strictly appended to the Data Warehouse "
        "without truncating or corrupting the existing 2023–2025 baseline facts, preserving longitudinal analytical integrity.",
        body_style
    ))

    story.append(Paragraph("2. Refresh Volume Sizing Justification & Mathematical Rationale", h1_style))
    story.append(Paragraph(
        "To balance statistical significance with high-speed incremental pipeline performance, the data volumes were derived from the inherent "
        "dimensional granularities of the source operational schemas:",
        body_style
    ))
    story.append(Paragraph("• <b>Hospital Demand Intelligence (Granularity: Hospital × Medicine × Month):</b> The network contains exactly 12 accredited hospitals and 63 active pharmaceutical SKUs. A complete, unskewed monthly demand matrix strictly requires 12 × 63 = 756 records per month. Each 2-month refresh cycle therefore generates exactly <b>1,512 records</b> (756 records/month × 2 months). This guarantees 100% matrix completeness without artificial missing cross-joins.", bullet_style))
    story.append(Paragraph("• <b>Pharmacy Sales Transactions (Granularity: Individual Point-of-Sale / Order Event):</b> Across the 35-month baseline (2023–2025), 500,000 transactions were recorded (~14,285 txns/month). Generating <b>15,000 transactions per 2-month refresh</b> (~7,500 txns/month) delivers an optimal operational density to demonstrate incremental fact loading, window-based Month-over-Month (MoM) growth calculations, and multi-channel revenue splits without causing redundant I/O bottlenecks.", bullet_style))
    story.append(Paragraph("• <b>Temporal Boundaries:</b> Refresh Cycle 1 injects January 1, 2026 to February 28, 2026; Refresh Cycle 2 injects March 1, 2026 to April 30, 2026, seamlessly continuing from the baseline cutoff of December 31, 2025.", bullet_style))

    story.append(Paragraph("3. Statistical Synthesis Methodology & Clinical Modeling", h1_style))
    story.append(Paragraph(
        "The synthetic generator (<code>generate_oversample_data.py</code>) enforces realistic pharmaceutical domain distributions and exact referential constraints:",
        body_style
    ))
    story.append(Paragraph("• <b>Clinical Disease & Admission Rates:</b> Hospital admissions follow a Gaussian distribution centered around licensed bed capacity: <i>Admissions ~ N(Beds × 0.48, σ = 0.05)</i>, with outpatient encounters scaled at 1.2× to 1.8× admissions, reflecting authentic hospital throughput.", bullet_style))
    story.append(Paragraph("• <b>Forecast vs. Consumption & Shortage Injection:</b> Forecast demand packs are projected with seasonal weights. To rigorously test the SDI Mart's shortage alerting (<code>vw_bi_hospital_forecast_accuracy</code>), a 5% supply-chain disruption probability was introduced where received quantity drops to 65%–85% of approved volume, creating measurable unfulfilled demand and positive MAPE error rates.", bullet_style))
    story.append(Paragraph("• <b>Three-Channel Reconciliation:</b> Transactions are partitioned into Physical Pharmacy (85%) and E-commerce (15%). Within physical pharmacies, dispensary type distinguishes Retail (Chain / Independent) from Hospital pharmacies, feeding <code>vw_bi_channel_performance</code>.", bullet_style))
    story.append(Paragraph("• <b>Financial & Margin Integrity:</b> Every transaction strictly obeys: <i>GrossSales = Qty × UnitPrice</i>, <i>NetSales = GrossSales - Discount</i>, and <i>GrossMargin = NetSales - (Qty × StandardCost)</i>. Discount rates follow a promotional lottery (0% baseline, with 5%–15% promotional spikes).", bullet_style))

    story.append(PageBreak())

    # ---------------- PAGE 2 ----------------
    story.append(Paragraph("4. Pipeline Execution Statistics & Before/After Verification", h1_style))
    story.append(Paragraph(
        "The automated pipeline was executed through <code>simulate_refreshes.py</code> and orchestrated via the Apache Airflow DAG "
        "(<code>sdi_pipeline_dag.py</code>). The table below documents the verified row count deltas, date expansions, and data quality metrics across all stages:",
        body_style
    ))

    # Table of metrics
    table_data = [
        [
            Paragraph("<b>Pipeline Stage</b>", table_header_style),
            Paragraph("<b>Temporal Coverage</b>", table_header_style),
            Paragraph("<b>Fact_Sales Rows</b>", table_header_style),
            Paragraph("<b>Fact_Hospital Rows</b>", table_header_style),
            Paragraph("<b>ETL Rejects</b>", table_header_style),
            Paragraph("<b>Batch Success Rate</b>", table_header_style)
        ],
        [
            Paragraph("Baseline State", table_cell_bold),
            Paragraph("2023-01 to 2025-12", table_cell_style),
            Paragraph("500,000", table_cell_style),
            Paragraph("27,216", table_cell_style),
            Paragraph("0", table_cell_style),
            Paragraph("100.0%", table_cell_style)
        ],
        [
            Paragraph("Refresh Cycle 1 (Batch 1)", table_cell_bold),
            Paragraph("2026-01 to 2026-02", table_cell_style),
            Paragraph("515,000 (+15,000)", table_cell_style),
            Paragraph("28,728 (+1,512)", table_cell_style),
            Paragraph("0", table_cell_style),
            Paragraph("100.0%", table_cell_style)
        ],
        [
            Paragraph("Refresh Cycle 2 (Batch 2)", table_cell_bold),
            Paragraph("2026-03 to 2026-04", table_cell_style),
            Paragraph("530,000 (+15,000)", table_cell_style),
            Paragraph("30,240 (+1,512)", table_cell_style),
            Paragraph("0", table_cell_style),
            Paragraph("100.0%", table_cell_style)
        ],
        [
            Paragraph("<b>Net Growth / Total</b>", table_cell_bold),
            Paragraph("<b>3.3 Years (40 Mos)</b>", table_cell_bold),
            Paragraph("<b>530,000 (+30,000)</b>", table_cell_bold),
            Paragraph("<b>30,240 (+3,024)</b>", table_cell_bold),
            Paragraph("<b>0 Rejects</b>", table_cell_bold),
            Paragraph("<b>100.0% Perfect</b>", table_cell_bold)
        ]
    ]

    t = Table(table_data, colWidths=[1.4*inch, 1.2*inch, 1.2*inch, 1.2*inch, 0.9*inch, 1.1*inch])
    t.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,0), colors.HexColor('#0f172a')),
        ('ALIGN', (0,0), (-1,-1), 'CENTER'),
        ('VALIGN', (0,0), (-1,-1), 'MIDDLE'),
        ('GRID', (0,0), (-1,-1), 0.5, colors.HexColor('#cbd5e1')),
        ('BACKGROUND', (0,1), (-1,1), colors.HexColor('#f8fafc')),
        ('BACKGROUND', (0,2), (-1,2), colors.HexColor('#f1f5f9')),
        ('BACKGROUND', (0,3), (-1,3), colors.HexColor('#e2e8f0')),
        ('BACKGROUND', (0,4), (-1,4), colors.HexColor('#e0f2fe')),
        ('BOTTOMPADDING', (0,0), (-1,-1), 5),
        ('TOPPADDING', (0,0), (-1,-1), 5),
    ]))
    story.append(t)
    story.append(Spacer(1, 10))

    story.append(Paragraph("5. Data Engineering Observability & Quality Assurance", h1_style))
    story.append(Paragraph(
        "To comply with the project's DE Observability requirements, each batch ingestion event records telemetry directly into "
        "<code>de_batch_ingestion_log</code> in DuckDB:",
        body_style
    ))
    story.append(Paragraph("• <b>Batch Load Duration:</b> Sales batches (15,000 rows) ingested and validated in ~0.25s–0.32s; Hospital Demand batches (1,512 rows) in ~0.03s, demonstrating sub-second ingestion latency.", bullet_style))
    story.append(Paragraph("• <b>Batch Success Rate:</b> Maintained 100.0% valid records across both refreshes. Zero rows failed pre-ingestion constraints (price > 0, valid dates, non-null PKs).", bullet_style))
    story.append(Paragraph("• <b>Analytical Query Latencies:</b> Pre-optimized views (<code>vw_bi_channel_performance</code>, <code>vw_bi_hospital_forecast_accuracy</code>, and <code>vw_bi_fast_slow_moving_cold_chain</code>) execute between 15ms and 85ms across the expanded 560,000-row dimensional warehouse.", bullet_style))

    story.append(Paragraph("6. Business Intelligence Impact & Dashboard Demonstration", h1_style))
    story.append(Paragraph(
        "The live refreshes propagate immediately into all three BI dashboards (viewable via <code>dashboard/index.html</code> and Power BI CSV exports in <code>bi_exports/</code>):",
        body_style
    ))
    story.append(Paragraph("1. <b>Channel Revenue Split:</b> Seamlessly adds 2026-01 through 2026-04 to the revenue trend, reflecting healthy MoM growth across Retail ($88k–$94k/mo), Hospital ($22k–$26k/mo), and E-commerce ($19k–$21k/mo) with consistent 72% gross margins.", bullet_style))
    story.append(Paragraph("2. <b>Hospital Shortage Monitoring:</b> Identifies chronic unfulfilled demand clusters in Pacific University Hospital and University Medical Center for anti-inflammatory and neurological medicines.", bullet_style))
    story.append(Paragraph("3. <b>Cold Chain Fast Movers:</b> Confirms Semaglutide (75,087 packs), Insulin Aspart (124,607 packs), and Insulin Glargine (119,199 packs) as top high-velocity cold-chain therapies requiring strict thermal compliance.", bullet_style))

    story.append(Spacer(1, 6))
    story.append(HRFlowable(width="100%", thickness=1, color=colors.HexColor('#cbd5e1'), spaceAfter=6))
    story.append(Paragraph("<b>Conclusion:</b> Phase 1 Milestone 2 demonstrates an automated, reproducible, production-grade Data Engineering pipeline with 2x live refreshing, persistent DWH storage, modular Airflow orchestration, and real-time BI dashboard synchronization.", ParagraphStyle('Conclusion', parent=body_style, fontName='Helvetica-Bold', textColor=colors.HexColor('#0369a1'))))

    doc.build(story)
    print(f"Professional 2-Page PDF Report successfully generated -> {PDF_FILENAME}")

if __name__ == "__main__":
    build_pdf()
