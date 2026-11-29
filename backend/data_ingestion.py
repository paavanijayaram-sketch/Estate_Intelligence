"""
Estate Intelligence - Spark RDD Data Ingestion & Schema Validation
Reads CSV files via SparkContext.textFile() and parses rows in parallel
across RDD partitions using Python's csv.reader.
"""
import csv
import io
import random
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import config
from backend.spark_engine import spark_engine


EXPECTED_CORE_FIELDS = ["location", "Amount(in rupees)"]


def _parse_csv_partition(header: List[str], lines_iter):
    """Parse a partition of raw CSV lines into dicts, skipping header row."""
    reader = csv.reader(lines_iter)
    num_cols = len(header)
    for row in reader:
        if not row:
            continue
        # Skip header if it appears in partition
        if row[:2] == header[:2]:
            continue
        if len(row) < num_cols:
            row = row + [""] * (num_cols - len(row))
        yield {header[i]: row[i] for i in range(num_cols)}


def validate_csv_file(file_path: Path) -> Dict[str, Any]:
    """Validate uploaded or local CSV file before ingesting into active pipeline."""
    if not file_path.exists():
        return {"valid": False, "error": f"File not found: {file_path}"}
    if file_path.suffix.lower() != ".csv":
        return {"valid": False, "error": "Only .csv files are supported."}

    size_mb = file_path.stat().st_size / (1024 * 1024)
    if size_mb > config.MAX_UPLOAD_SIZE_MB:
        return {
            "valid": False,
            "error": f"File size ({size_mb:.1f} MB) exceeds limit of {config.MAX_UPLOAD_SIZE_MB} MB.",
        }
    if file_path.stat().st_size == 0:
        return {"valid": False, "error": "Uploaded CSV file is empty."}

    try:
        with open(file_path, "r", encoding="utf-8", errors="replace", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if not header or len(header) < 2:
                return {"valid": False, "error": "CSV file has no valid header columns."}
            sample_rows = []
            for _ in range(5):
                r = next(reader, None)
                if r is None:
                    break
                sample_rows.append(r)
            if not sample_rows:
                return {"valid": False, "error": "CSV file contains header only and no data rows."}

        # Check column mapping flexibility
        header_lower = {c.strip().lower(): c.strip() for c in header}
        has_location = any(k in header_lower for k in ["location", "city", "locality"])
        has_price = any(
            k in header_lower
            for k in ["amount(in rupees)", "total_price_rupees", "price", "amount"]
        )
        if not has_location or not has_price:
            return {
                "valid": False,
                "error": (
                    "CSV must include at least a location/city column and a price/amount column "
                    "(e.g., 'location' and 'Amount(in rupees)' or 'Total_Price_Rupees')."
                ),
            }

        return {
            "valid": True,
            "columns": header,
            "size_mb": round(size_mb, 2),
        }
    except Exception as exc:
        return {"valid": False, "error": f"Failed to parse CSV: {exc}"}


def ingest_csv_to_rdd(
    file_path: Path, min_partitions: int = config.SPARK_DEFAULT_PARTITIONS
) -> Tuple[Any, List[str]]:
    """
    Ingest CSV file directly into a Spark RDD using sc.textFile() + mapPartitions().
    Returns (parsed_records_rdd, header_columns).
    """
    sc = spark_engine.sc
    raw_lines_rdd = sc.textFile(str(file_path), minPartitions=min_partitions)

    # Extract header using first() action
    header_line = raw_lines_rdd.first()
    header = next(csv.reader([header_line]))
    header = [c.strip() for c in header]

    # Broadcast header to all worker partitions
    bc_header = sc.broadcast(header)

    # Parse CSV records in parallel across partitions
    records_rdd = raw_lines_rdd.mapPartitions(
        lambda lines: _parse_csv_partition(bc_header.value, lines)
    )
    return records_rdd, header


def get_csv_preview(file_path: Path, limit: int = 15) -> Dict[str, Any]:
    """Read bounded preview rows directly from CSV without loading full file."""
    if not file_path.exists():
        return {"columns": [], "rows": [], "error": "Dataset file not found."}
    columns: List[str] = []
    rows: List[Dict[str, str]] = []
    with open(file_path, "r", encoding="utf-8", errors="replace", newline="") as f:
        reader = csv.DictReader(f)
        columns = list(reader.fieldnames or [])
        for idx, row in enumerate(reader):
            if idx >= limit:
                break
            rows.append({k: (v if v is not None else "") for k, v in row.items()})
    return {"columns": columns, "rows": rows}


def generate_sample_dataset(
    output_path: Path = config.SAMPLE_DATASET, num_rows: int = 2500, seed: int = 42
) -> Path:
    """
    Create a deterministic sample dataset (clearly marked for quick smoke testing).
    If the authentic raw dataset exists, samples deterministically from it so
    sample records match authentic schema and distributions.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if config.DEFAULT_RAW_DATASET.exists():
        rng = random.Random(seed)
        with open(config.DEFAULT_RAW_DATASET, "r", encoding="utf-8", errors="replace", newline="") as fin:
            lines = fin.readlines()
        header = lines[0]
        body = lines[1:]
        k = min(num_rows, len(body))
        sampled = rng.sample(body, k)
        with open(output_path, "w", encoding="utf-8", newline="") as fout:
            fout.write(header)
            fout.writelines(sampled)
        return output_path

    # Fallback deterministic synthetic sample if raw CSV is absent
    rng = random.Random(seed)
    cities = ["thane", "bangalore", "new-delhi", "hyderabad", "chennai", "kolkata", "gurgaon", "ahmedabad"]
    furnishings = ["Unfurnished", "Semi-Furnished", "Furnished"]
    transactions = ["Resale", "New Property"]
    statuses = ["Ready to Move", "Under Construction"]
    fieldnames = [
        "Index", "Title", "Description", "Amount(in rupees)", "Price (in rupees)",
        "location", "Carpet Area", "Status", "Floor", "Transaction", "Furnishing",
        "facing", "overlooking", "Society", "Bathroom", "Balcony", "Car Parking",
        "Ownership", "Super Area", "Dimensions", "Plot Area",
    ]
    with open(output_path, "w", encoding="utf-8", newline="") as fout:
        writer = csv.DictWriter(fout, fieldnames=fieldnames)
        writer.writeheader()
        for i in range(num_rows):
            city = rng.choice(cities)
            bhk = rng.choice([1, 2, 2, 3, 3, 4])
            area = rng.randint(450, 2600)
            ppsf = rng.randint(4500, 18000)
            total_rs = area * ppsf
            amt_str = f"{total_rs / 1e7:.2f} Cr" if total_rs >= 1e7 else f"{total_rs / 1e5:.0f} Lac"
            writer.writerow({
                "Index": i,
                "Title": f"{bhk} BHK Flat for sale in {city.title()}",
                "Description": f"Synthetic sample listing {i}",
                "Amount(in rupees)": amt_str,
                "Price (in rupees)": str(ppsf),
                "location": city,
                "Carpet Area": f"{area} sqft",
                "Status": rng.choice(statuses),
                "Floor": "3 out of 10",
                "Transaction": rng.choice(transactions),
                "Furnishing": rng.choice(furnishings),
                "facing": "East",
                "overlooking": "Main Road",
                "Society": "",
                "Bathroom": str(max(1, bhk)),
                "Balcony": "1",
                "Car Parking": "1 Covered",
                "Ownership": "Freehold",
                "Super Area": "",
                "Dimensions": "",
                "Plot Area": "",
            })
    return output_path
