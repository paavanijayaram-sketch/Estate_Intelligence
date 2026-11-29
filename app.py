from flask import Flask, render_template, jsonify, request, send_file
from pathlib import Path
from io import BytesIO
import pandas as pd
import math

from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.chart import BarChart, Reference
from openpyxl.worksheet.table import Table, TableStyleInfo
from openpyxl.utils import get_column_letter

# ==========================================
# ESTATE INTELLIGENCE - FLASK APPLICATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent

DATA_PATH = BASE_DIR / "output" / "clustered_properties.csv"

app = Flask(
    __name__,
    template_folder="frontend/templates",
    static_folder="frontend/static"
)

# ==========================================
# DATA MANAGEMENT
# ==========================================

data_cache = {
    "data": None,
    "modified": None
}


def load_data():

    if not DATA_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATA_PATH}"
        )

    modified_time = DATA_PATH.stat().st_mtime

    if (
        data_cache["data"] is not None
        and data_cache["modified"] == modified_time
    ):
        return data_cache["data"]

    df = pd.read_csv(DATA_PATH)

    required_columns = [
        "location",
        "Total_Price_Rupees",
        "Cluster",
        "Cluster_Label"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    df["Total_Price_Rupees"] = pd.to_numeric(
        df["Total_Price_Rupees"],
        errors="coerce"
    )

    df = df.dropna(
        subset=["location", "Total_Price_Rupees"]
    )

    data_cache["data"] = df
    data_cache["modified"] = modified_time

    return df


def clean_value(value):

    if pd.isna(value):
        return None

    if hasattr(value, "item"):
        value = value.item()

    if isinstance(value, float) and not math.isfinite(value):
        return None

    return value


# ==========================================
# HOME DASHBOARD
# ==========================================

@app.route("/")
def home():
    return render_template("index.html")


# ==========================================
# PROPERTY EXPLORER PAGE
# ==========================================

@app.route("/property-explorer")
def property_explorer():
    return render_template("property_explorer.html")


# ==========================================
# DASHBOARD API
# ==========================================

@app.route("/api/dashboard")
def dashboard_api():

    try:
        df = load_data()

        return jsonify({
            "success": True,
            "total_properties": int(len(df)),
            "average_price": float(
                df["Total_Price_Rupees"].mean()
            ),
            "total_cities": int(
                df["location"].nunique()
            ),
            "total_clusters": int(
                df["Cluster_Label"].nunique()
            ),
            "clusters": {
                str(k): int(v)
                for k, v in df["Cluster_Label"]
                .value_counts().items()
            }
        })

    except Exception as e:

        return jsonify({
            "success": False,
            "error": str(e)
        }), 500


# ==========================================
# CITY-WISE ANALYSIS API
# ==========================================

@app.route("/api/city-analysis")
def city_analysis_api():

    try:
        df = load_data()

        city_data = (
            df.groupby("location")
            .agg(
                properties=("Total_Price_Rupees", "count"),
                average_price=("Total_Price_Rupees", "mean"),
                median_price=("Total_Price_Rupees", "median")
            )
            .reset_index()
            .sort_values(
                by="properties",
                ascending=False
            )
        )

        cities = []

        for _, row in city_data.iterrows():

            cities.append({
                "city": str(row["location"]),
                "properties": int(row["properties"]),
                "average_price": float(row["average_price"]),
                "median_price": float(row["median_price"])
            })

        return jsonify({
            "success": True,
            "cities": cities
        })

    except Exception as e:

        return jsonify({
            "success": False,
            "error": str(e)
        }), 500


# ==========================================
# CLUSTER ANALYSIS API
# ==========================================

@app.route("/api/cluster-analysis")
def cluster_analysis_api():

    try:
        df = load_data()

        cluster_data = (
            df.groupby("Cluster_Label")
            .agg(
                properties=("Total_Price_Rupees", "count"),
                average_price=("Total_Price_Rupees", "mean"),
                median_price=("Total_Price_Rupees", "median")
            )
            .reset_index()
        )

        clusters = []

        for _, row in cluster_data.iterrows():

            clusters.append({
                "cluster": str(row["Cluster_Label"]),
                "properties": int(row["properties"]),
                "average_price": float(row["average_price"]),
                "median_price": float(row["median_price"])
            })

        return jsonify({
            "success": True,
            "clusters": clusters
        })

    except Exception as e:

        return jsonify({
            "success": False,
            "error": str(e)
        }), 500


# ==========================================
# PROPERTY EXPLORER API
# ==========================================

@app.route("/api/properties")
def properties_api():

    try:
        df = load_data().copy()

        location = request.args.get("location", "").strip()
        cluster = request.args.get("cluster", "").strip()
        furnishing = request.args.get("furnishing", "").strip()
        min_price = request.args.get("min_price", "").strip()
        max_price = request.args.get("max_price", "").strip()

        page = max(1, request.args.get("page", 1, type=int))
        per_page = max(
            1,
            min(request.args.get("per_page", 20, type=int), 100)
        )

        if location:
            df = df[
                df["location"].astype(str).str.contains(
                    location,
                    case=False,
                    na=False,
                    regex=False
                )
            ]

        if cluster:
            df = df[
                df["Cluster_Label"].astype(str).str.lower()
                == cluster.lower()
            ]

        if furnishing and "Furnishing" in df.columns:
            df = df[
                df["Furnishing"].astype(str).str.contains(
                    furnishing,
                    case=False,
                    na=False,
                    regex=False
                )
            ]

        if min_price:
            df = df[
                df["Total_Price_Rupees"] >= float(min_price)
            ]

        if max_price:
            df = df[
                df["Total_Price_Rupees"] <= float(max_price)
            ]

        total_results = len(df)
        total_pages = math.ceil(total_results / per_page)

        start = (page - 1) * per_page
        page_data = df.iloc[start:start + per_page].copy()

        display_columns = [
            "Title",
            "location",
            "Total_Price_Rupees",
            "Carpet Area",
            "Status",
            "Furnishing",
            "Bathroom",
            "Cluster_Label"
        ]

        available_columns = [
            col for col in display_columns
            if col in page_data.columns
        ]

        page_data = page_data[available_columns]

        properties = []

        for record in page_data.to_dict(orient="records"):

            properties.append({
                key: clean_value(value)
                for key, value in record.items()
            })

        return jsonify({
            "success": True,
            "page": page,
            "per_page": per_page,
            "total_results": total_results,
            "total_pages": total_pages,
            "properties": properties
        })

    except ValueError as e:

        return jsonify({
            "success": False,
            "error": f"Invalid filter value: {str(e)}"
        }), 400

    except Exception as e:

        return jsonify({
            "success": False,
            "error": str(e)
        }), 500


# ==========================================
# EXCEL REPORT GENERATOR
# ==========================================

@app.route("/download-report")
def download_report():

    try:

        print("Generating Estate Intelligence Excel Report...")

        df = load_data().copy()

        price = df["Total_Price_Rupees"]

        total_properties = len(df)
        average_price = price.mean()
        median_price = price.median()

        # ==================================
        # 1. EXECUTIVE SUMMARY
        # ==================================

        summary = pd.DataFrame({
            "Metric": [
                "Total Properties",
                "Average Property Price (INR)",
                "Median Property Price (INR)",
                "Minimum Property Price (INR)",
                "Maximum Property Price (INR)",
                "Locations Covered",
                "Property Clusters"
            ],
            "Value": [
                total_properties,
                average_price,
                median_price,
                price.min(),
                price.max(),
                df["location"].nunique(),
                df["Cluster_Label"].nunique()
            ]
        })

        # ==================================
        # 2. CITY ANALYSIS
        # ==================================

        city_analysis = (
            df.groupby("location")
            .agg(
                Property_Count=("Total_Price_Rupees", "count"),
                Average_Price=("Total_Price_Rupees", "mean"),
                Median_Price=("Total_Price_Rupees", "median"),
                Minimum_Price=("Total_Price_Rupees", "min"),
                Maximum_Price=("Total_Price_Rupees", "max")
            )
            .reset_index()
            .rename(columns={"location": "Location"})
            .sort_values(
                "Property_Count",
                ascending=False
            )
        )

        # ==================================
        # 3. CLUSTER ANALYSIS
        # ==================================

        cluster_analysis = (
            df.groupby("Cluster_Label")
            .agg(
                Property_Count=("Total_Price_Rupees", "count"),
                Average_Price=("Total_Price_Rupees", "mean"),
                Median_Price=("Total_Price_Rupees", "median"),
                Minimum_Price=("Total_Price_Rupees", "min"),
                Maximum_Price=("Total_Price_Rupees", "max")
            )
            .reset_index()
            .rename(columns={"Cluster_Label": "Cluster"})
        )

        cluster_analysis["Percentage_of_Properties"] = (
            cluster_analysis["Property_Count"]
            / total_properties * 100
        )

        # ==================================
        # 4. PRICE INSIGHTS
        # ==================================

        price_insights = pd.DataFrame({
            "Insight": [
                "Minimum Property Price",
                "Maximum Property Price",
                "Average Property Price",
                "Median Property Price",
                "25th Percentile",
                "50th Percentile",
                "75th Percentile",
                "90th Percentile",
                "95th Percentile",
                "99th Percentile",
                "Price Standard Deviation"
            ],
            "Value_INR": [
                price.min(),
                price.max(),
                price.mean(),
                price.median(),
                price.quantile(0.25),
                price.quantile(0.50),
                price.quantile(0.75),
                price.quantile(0.90),
                price.quantile(0.95),
                price.quantile(0.99),
                price.std()
            ]
        })

        # ==================================
        # 5. DATA QUALITY
        # ==================================

        # These figures come from the project's
        # previously recorded cleaning results.

        original_records = 187531
        cleaned_records = total_properties
        removed_records = max(
            0,
            original_records - cleaned_records
        )

        data_quality = pd.DataFrame({
            "Data Quality Metric": [
                "Original Dataset Records",
                "Records After Cleaning and Clustering",
                "Records Removed During Cleaning",
                "Locations Covered",
                "Missing Location Values After Cleaning",
                "Missing Property Price Values After Cleaning"
            ],
            "Value": [
                original_records,
                cleaned_records,
                removed_records,
                df["location"].nunique(),
                int(df["location"].isna().sum()),
                int(df["Total_Price_Rupees"].isna().sum())
            ]
        })

        # ==================================
        # 6. TOP LOCATIONS
        # ==================================

        top_locations = (
            city_analysis
            .sort_values(
                "Average_Price",
                ascending=False
            )
            .head(20)
            .reset_index(drop=True)
        )

        # ==================================
        # CREATE EXCEL WORKBOOK
        # ==================================

        output = BytesIO()

        with pd.ExcelWriter(
            output,
            engine="openpyxl"
        ) as writer:

            summary.to_excel(
                writer,
                sheet_name="Executive Summary",
                index=False
            )

            # ALL PROPERTY RECORDS
            df.to_excel(
                writer,
                sheet_name="All Properties",
                index=False
            )

            city_analysis.to_excel(
                writer,
                sheet_name="City Analysis",
                index=False
            )

            cluster_analysis.to_excel(
                writer,
                sheet_name="Cluster Analysis",
                index=False
            )

            price_insights.to_excel(
                writer,
                sheet_name="Price Insights",
                index=False
            )

            data_quality.to_excel(
                writer,
                sheet_name="Data Quality",
                index=False
            )

            top_locations.to_excel(
                writer,
                sheet_name="Top Locations",
                index=False
            )

            workbook = writer.book

            # ==================================
            # PROFESSIONAL FORMATTING
            # ==================================

            header_fill = PatternFill(
                fill_type="solid",
                fgColor="142D4E"
            )

            header_font = Font(
                bold=True,
                color="FFFFFF",
                size=11
            )

            for worksheet in workbook.worksheets:

                worksheet.freeze_panes = "A2"
                worksheet.sheet_view.showGridLines = False

                if worksheet.max_row >= 2:
                    worksheet.auto_filter.ref = worksheet.dimensions

                # Format headings
                for cell in worksheet[1]:

                    cell.fill = header_fill
                    cell.font = header_font
                    cell.alignment = Alignment(
                        horizontal="center",
                        vertical="center"
                    )

                worksheet.row_dimensions[1].height = 25

                # Automatically adjust column widths
                for column_cells in worksheet.columns:

                    column_letter = get_column_letter(
                        column_cells[0].column
                    )

                    max_length = 0

                    for cell in column_cells[:min(
                        worksheet.max_row, 500
                    )]:

                        if cell.value is not None:

                            max_length = max(
                                max_length,
                                len(str(cell.value))
                            )

                    worksheet.column_dimensions[
                        column_letter
                    ].width = min(max(max_length + 3, 15), 45)

                # Currency formatting
                for cell in worksheet[1]:

                    heading = str(cell.value).lower()

                    if (
                        "price" in heading
                        or "value_inr" in heading
                        or "standard deviation" in heading
                    ):

                        column_index = cell.column

                        for row in range(2, worksheet.max_row + 1):

                            worksheet.cell(
                                row=row,
                                column=column_index
                            ).number_format = '₹#,##0.00'

                # Percentage formatting
                for cell in worksheet[1]:

                    if "percentage" in str(cell.value).lower():

                        for row in range(2, worksheet.max_row + 1):

                            worksheet.cell(
                                row=row,
                                column=cell.column
                            ).number_format = '0.00"%"'

            # ==================================
            # EXCEL TABLES
            # ==================================

            table_sheets = [
                "All Properties",
                "City Analysis",
                "Cluster Analysis",
                "Price Insights",
                "Top Locations"
            ]

            for sheet_name in table_sheets:

                ws = workbook[sheet_name]

                if ws.max_row >= 2 and ws.max_column >= 1:

                    table = Table(
                        displayName=(
                            "Table_"
                            + sheet_name.replace(" ", "")
                        ),
                        ref=ws.dimensions
                    )

                    style = TableStyleInfo(
                        name="TableStyleMedium2",
                        showFirstColumn=False,
                        showLastColumn=False,
                        showRowStripes=True,
                        showColumnStripes=False
                    )

                    table.tableStyleInfo = style
                    ws.add_table(table)

            # ==================================
            # CITY ANALYSIS CHART
            # ==================================

            city_ws = workbook["City Analysis"]

            city_chart = BarChart()
            city_chart.type = "bar"
            city_chart.style = 10
            city_chart.title = "Top Locations by Property Count"
            city_chart.y_axis.title = "Location"
            city_chart.x_axis.title = "Number of Properties"
            city_chart.height = 9
            city_chart.width = 18

            city_data_ref = Reference(
                city_ws,
                min_col=2,
                min_row=1,
                max_row=min(city_ws.max_row, 11)
            )

            city_categories = Reference(
                city_ws,
                min_col=1,
                min_row=2,
                max_row=min(city_ws.max_row, 11)
            )

            city_chart.add_data(
                city_data_ref,
                titles_from_data=True
            )

            city_chart.set_categories(city_categories)

            summary_ws = workbook["Executive Summary"]
            summary_ws.add_chart(city_chart, "D2")

            # ==================================
            # CLUSTER ANALYSIS CHART
            # ==================================

            cluster_ws = workbook["Cluster Analysis"]

            cluster_chart = BarChart()
            cluster_chart.type = "col"
            cluster_chart.style = 11
            cluster_chart.title = "Properties by Cluster"
            cluster_chart.y_axis.title = "Number of Properties"
            cluster_chart.x_axis.title = "Cluster"
            cluster_chart.height = 9
            cluster_chart.width = 16

            cluster_data_ref = Reference(
                cluster_ws,
                min_col=2,
                min_row=1,
                max_row=cluster_ws.max_row
            )

            cluster_categories = Reference(
                cluster_ws,
                min_col=1,
                min_row=2,
                max_row=cluster_ws.max_row
            )

            cluster_chart.add_data(
                cluster_data_ref,
                titles_from_data=True
            )

            cluster_chart.set_categories(cluster_categories)

            cluster_ws.add_chart(cluster_chart, "H2")

        output.seek(0)

        print("Excel report generated successfully!")

        return send_file(
            output,
            as_attachment=True,
            download_name="Estate_Intelligence_Complete_Report.xlsx",
            mimetype=(
                "application/vnd.openxmlformats-officedocument."
                "spreadsheetml.sheet"
            )
        )

    except Exception as e:

        print("REPORT GENERATION ERROR:", str(e))

        return jsonify({
            "success": False,
            "error": str(e)
        }), 500


# ==========================================
# RUN APPLICATION
# ==========================================

if __name__ == "__main__":

    print("\n======================================")
    print("       ESTATE INTELLIGENCE")
    print("  BIG DATA ANALYTICS PLATFORM")
    print("======================================")
    print("Dashboard: http://127.0.0.1:5000")
    print("Property Explorer: http://127.0.0.1:5000/property-explorer")
    print("Excel Report: http://127.0.0.1:5000/download-report")
    print("======================================\n")

    app.run(
        host="127.0.0.1",
        port=5000,
        debug=True
    )
