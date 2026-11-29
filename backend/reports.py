"""
Estate Intelligence - Bounded CSV & Excel Report Generator
Generates formatted multi-sheet Excel summary workbooks (using OpenPyXL)
and bounded/streaming CSV exports without exhausting driver memory.
"""
import csv
from io import BytesIO, StringIO
from typing import Any, Dict, List

from openpyxl import Workbook
from openpyxl.chart import BarChart, Reference
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

import config
from backend.spark_engine import spark_engine
from backend.storage import storage


def build_excel_summary_report() -> BytesIO:
    """
    Create a professional multi-sheet Excel report from persisted analytical summaries
    and a bounded sample of clustered properties (max EXCEL_MAX_SAMPLE_ROWS).
    """
    analytics = storage.get_json("analytics_bundle") or {}
    clusters = storage.get_json("cluster_summary") or {}
    quality = storage.get_json("quality_report") or {}
    benchmarks = storage.get_benchmark_history(limit=15)

    overview = analytics.get("overview", {})
    cities = analytics.get("cities", [])
    cluster_list = clusters.get("clusters", [])
    insights = analytics.get("insights", [])

    wb = Workbook()

    # 1. Executive Summary
    ws_exec = wb.active
    ws_exec.title = "Executive Summary"
    ws_exec.append(["Metric", "Value"])
    exec_rows = [
        ("Total Valid Properties", overview.get("total_properties", 0)),
        ("Original Raw Records", overview.get("original_records", 0)),
        ("Average Property Price (INR)", overview.get("average_price", 0)),
        ("Median Property Price (INR)", overview.get("median_price", 0)),
        ("Minimum Property Price (INR)", overview.get("min_price", 0)),
        ("Maximum Property Price (INR)", overview.get("max_price", 0)),
        ("Average Price/Sqft (INR)", overview.get("avg_price_per_sqft") or 0),
        ("Cities Covered", overview.get("cities_covered", 0)),
        ("Active K-Means Clusters (K)", overview.get("active_clusters", 0)),
        ("K-Means WSSSE", clusters.get("wssse", 0)),
        ("Silhouette Score (Sampled)", clusters.get("silhouette_score") or 0),
    ]
    for r in exec_rows:
        ws_exec.append(list(r))

    # 2. City Analysis
    ws_city = wb.create_sheet("City Analysis")
    ws_city.append(["City", "Properties", "Average Price (INR)", "Min Price (INR)", "Max Price (INR)", "Avg Price/Sqft (INR)", "Avg Area (Sqft)"])
    for c in cities:
        ws_city.append([
            c.get("city_display"),
            c.get("properties"),
            c.get("average_price"),
            c.get("min_price"),
            c.get("max_price"),
            c.get("avg_price_per_sqft") or "",
            c.get("avg_area_sqft") or "",
        ])

    # 3. Cluster Analysis
    ws_clu = wb.create_sheet("Cluster Analysis")
    ws_clu.append(["Cluster ID", "Segment Label", "Properties", "Share (%)", "Average Price (INR)", "Avg Area (Sqft)", "Avg Price/Sqft (INR)"])
    for cl in cluster_list:
        ws_clu.append([
            cl.get("cluster_id"),
            cl.get("label"),
            cl.get("count"),
            cl.get("percentage"),
            cl.get("avg_price"),
            cl.get("avg_area") or "",
            cl.get("avg_price_per_sqft") or "",
        ])

    # 4. Data Quality
    ws_qual = wb.create_sheet("Data Quality")
    ws_qual.append(["Metric", "Value"])
    for k_lbl, val in [
        ("Dataset Name", quality.get("dataset_name", "")),
        ("Source Label", quality.get("source_label", "")),
        ("Original Records", quality.get("original_records", 0)),
        ("Invalid Records Removed", quality.get("invalid_records", 0)),
        ("Duplicate Records Removed", quality.get("duplicate_records", 0)),
        ("Cleaned Records Retained", quality.get("cleaned_records", 0)),
        ("Retention Rate (%)", quality.get("retention_pct", 0)),
        ("Spark Partitions", quality.get("partitions", 0)),
        ("Cleaning Duration (sec)", quality.get("cleaning_duration_sec", 0)),
    ]:
        ws_qual.append([k_lbl, val])

    # 5. Market Insights
    ws_ins = wb.create_sheet("Market Insights")
    ws_ins.append(["Category", "Insight", "Detail"])
    for ins in insights:
        ws_ins.append([ins.get("category"), ins.get("title"), ins.get("detail")])

    # 6. Performance Benchmarks
    ws_bench = wb.create_sheet("Benchmarks")
    ws_bench.append(["Dataset Size", "Partitions", "Python Sequential (ms)", "Spark Uncached (ms)", "Spark Cached (ms)", "Cache Speedup"])
    for b in benchmarks:
        ws_bench.append([
            b.get("dataset_size"),
            b.get("partitions"),
            b.get("python_ms"),
            b.get("spark_uncached_ms"),
            b.get("spark_cached_ms"),
            b.get("cache_speedup"),
        ])

    # 7. Bounded Property Sample
    ws_sample = wb.create_sheet("Property Sample")
    ws_sample.append(["Title", "City", "Property Type", "BHK", "Bathrooms", "Area (Sqft)", "Price/Sqft (INR)", "Total Price (INR)", "Cluster Segment"])
    clustered_rdd = spark_engine.get_cached_rdd("clustered_properties")
    if clustered_rdd is not None:
        sample_rows = clustered_rdd.take(config.EXCEL_MAX_SAMPLE_ROWS)
        for p in sample_rows:
            ws_sample.append([
                p.get("title", "")[:80],
                p.get("city_display", ""),
                p.get("property_type", ""),
                p.get("bhk") or "",
                p.get("bathrooms") or "",
                p.get("area_sqft") or "",
                p.get("price_per_sqft") or "",
                p.get("total_price_rupees", 0),
                p.get("cluster_label", ""),
            ])

    # Style all sheets cleanly
    header_fill = PatternFill(fill_type="solid", fgColor="101827")
    header_font = Font(bold=True, color="38BDF8", size=11)
    for ws in wb.worksheets:
        ws.freeze_panes = "A2"
        ws.sheet_view.showGridLines = True
        for cell in ws[1]:
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="center", vertical="center")
        ws.row_dimensions[1].height = 24
        for col_cells in ws.columns:
            col_letter = get_column_letter(col_cells[0].column)
            max_len = max((len(str(c.value or "")) for c in col_cells[:200]), default=10)
            ws.column_dimensions[col_letter].width = min(max(max_len + 3, 14), 48)

    # Add Cluster Bar Chart
    if ws_clu.max_row >= 2:
        chart = BarChart()
        chart.type = "col"
        chart.title = "Properties by K-Means Cluster"
        chart.y_axis.title = "Properties"
        data_ref = Reference(ws_clu, min_col=3, min_row=1, max_row=ws_clu.max_row)
        cats_ref = Reference(ws_clu, min_col=2, min_row=2, max_row=ws_clu.max_row)
        chart.add_data(data_ref, titles_from_data=True)
        chart.set_categories(cats_ref)
        chart.height = 10
        chart.width = 16
        ws_clu.add_chart(chart, "I2")

    buf = BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf


def generate_csv_report(report_type: str) -> BytesIO:
    """Generate CSV bytes for cities, clusters, insights, benchmarks, or bounded/full RDD exports."""
    buf = StringIO()
    writer = csv.writer(buf)

    if report_type == "cities":
        cities = (storage.get_json("analytics_bundle") or {}).get("cities", [])
        writer.writerow(["City", "Properties", "Average_Price_INR", "Min_Price_INR", "Max_Price_INR", "Avg_Price_Per_Sqft", "Avg_Area_Sqft"])
        for c in cities:
            writer.writerow([
                c.get("city_display"), c.get("properties"), c.get("average_price"),
                c.get("min_price"), c.get("max_price"), c.get("avg_price_per_sqft") or "",
                c.get("avg_area_sqft") or "",
            ])
    elif report_type == "clusters":
        clusters = (storage.get_json("cluster_summary") or {}).get("clusters", [])
        writer.writerow(["Cluster_ID", "Label", "Properties", "Share_Pct", "Avg_Price_INR", "Avg_Area_Sqft", "Avg_Price_Per_Sqft"])
        for cl in clusters:
            writer.writerow([
                cl.get("cluster_id"), cl.get("label"), cl.get("count"),
                cl.get("percentage"), cl.get("avg_price"), cl.get("avg_area") or "",
                cl.get("avg_price_per_sqft") or "",
            ])
    elif report_type == "insights":
        insights = (storage.get_json("analytics_bundle") or {}).get("insights", [])
        writer.writerow(["Category", "Title", "Detail"])
        for ins in insights:
            writer.writerow([ins.get("category"), ins.get("title"), ins.get("detail")])
    elif report_type == "benchmarks":
        benchmarks = storage.get_benchmark_history(limit=50)
        writer.writerow(["Dataset_Size", "Partitions", "Python_ms", "Spark_Uncached_ms", "Spark_Cached_ms", "Cache_Speedup"])
        for b in benchmarks:
            writer.writerow([
                b.get("dataset_size"), b.get("partitions"), b.get("python_ms"),
                b.get("spark_uncached_ms"), b.get("spark_cached_ms"), b.get("cache_speedup"),
            ])
    elif report_type in {"cleaned", "clustered"}:
        rdd_name = "clustered_properties" if report_type == "clustered" else "cleaned_properties"
        rdd = spark_engine.get_cached_rdd(rdd_name)
        cols = [
            "title", "city_display", "property_type", "bhk", "bathrooms",
            "area_sqft", "price_per_sqft", "total_price_rupees", "furnishing", "transaction", "status",
        ]
        if report_type == "clustered":
            cols.extend(["cluster_id", "cluster_label"])
        writer.writerow(cols)
        if rdd is not None:
            # Bounded to 25,000 rows per HTTP download for fast, safe browser download
            for row in rdd.take(25000):
                writer.writerow([row.get(c, "") for c in cols])
    else:
        raise ValueError(f"Unknown report type: {report_type}")

    out = BytesIO(buf.getvalue().encode("utf-8"))
    out.seek(0)
    return out
