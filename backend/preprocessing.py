"""
Estate Intelligence - Distributed Spark RDD Data Cleaning & Feature Extraction
Performs parsing, unit standardization, missing-value analysis, deduplication,
normalization preparation, and quality reporting using Spark RDD operations.
"""
import math
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import config
from backend.data_ingestion import ingest_csv_to_rdd
from backend.spark_engine import spark_engine

_PRICE_NUM_RE = re.compile(r"(\d+(?:\.\d+)?)")
_BHK_RE = re.compile(r"(\d+)\s*BHK", re.IGNORECASE)


def parse_indian_price(value: Any) -> Optional[float]:
    """Convert Indian real estate price strings ('42 Lac', '1.40 Cr', numeric) to INR."""
    if value is None:
        return None
    s = str(value).strip().lower().replace(",", "")
    if not s or s in {"nan", "none", "call for price", "price on request"}:
        return None
    match = _PRICE_NUM_RE.search(s)
    if not match:
        return None
    num = float(match.group(1))
    if num <= 0:
        return None
    if "cr" in s:
        return num * 10_000_000.0
    if "lac" in s or "lakh" in s:
        return num * 100_000.0
    return num


def parse_area_sqft(value: Any) -> Optional[float]:
    """Convert area strings ('500 sqft', '120 sqyrd', '100 sqm') to square feet."""
    if value is None:
        return None
    s = str(value).strip().lower().replace(",", "")
    if not s or s in {"nan", "none"}:
        return None
    match = _PRICE_NUM_RE.search(s)
    if not match:
        return None
    num = float(match.group(1))
    if num <= 0:
        return None
    if "sqyrd" in s or "sq.yd" in s or "sq yd" in s:
        return num * 9.0
    if "sqm" in s or "sq.m" in s or "sq m" in s:
        return num * 10.7639
    if "acre" in s:
        return num * 43560.0
    if "ground" in s:
        return num * 2400.0
    if "marla" in s:
        return num * 272.25
    return num


def parse_int_safe(value: Any) -> Optional[int]:
    if value is None:
        return None
    s = str(value).strip()
    if not s or s.lower() in {"nan", "none"}:
        return None
    match = _PRICE_NUM_RE.search(s)
    if not match:
        return None
    try:
        val = int(float(match.group(1)))
        return val if val >= 0 else None
    except ValueError:
        return None


def extract_property_type(title: str) -> str:
    t = title.lower()
    if "villa" in t:
        return "Villa"
    if "penthouse" in t:
        return "Penthouse"
    if "studio" in t:
        return "Studio"
    if "house" in t or "bungalow" in t or "independent" in t:
        return "House"
    if "plot" in t or "land" in t:
        return "Plot"
    if "flat" in t or "apartment" in t or "bhk" in t:
        return "Flat"
    return "Other"


def extract_bhk(title: str) -> Optional[int]:
    if not title:
        return None
    m = _BHK_RE.search(title)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 15:
            return val
    if "studio" in title.lower():
        return 1
    return None


def clean_record(raw: Dict[str, Any]) -> Tuple[bool, Optional[Dict[str, Any]], str]:
    """
    Clean and standardize a single raw property dictionary.
    Returns (is_valid, cleaned_dict_or_None, reason_if_invalid).
    """
    # Flexible column lookup for uploaded or standard datasets
    location_raw = (
        raw.get("location")
        or raw.get("city")
        or raw.get("City")
        or raw.get("Location")
        or ""
    ).strip().lower()

    if not location_raw or location_raw in {"nan", "none", "null"}:
        return False, None, "missing_location"

    price_raw = (
        raw.get("Amount(in rupees)")
        or raw.get("Total_Price_Rupees")
        or raw.get("total_price_rupees")
        or raw.get("Price")
        or raw.get("price")
    )
    total_price = parse_indian_price(price_raw)
    if total_price is None or total_price <= 10_000 or total_price > 5_000_000_000:
        return False, None, "invalid_price"

    title = (raw.get("Title") or raw.get("title") or "").strip()
    carpet_area = parse_area_sqft(raw.get("Carpet Area") or raw.get("Carpet_Area_Sqft"))
    super_area = parse_area_sqft(raw.get("Super Area") or raw.get("Super_Area_Sqft"))
    area_sqft = carpet_area or super_area

    listed_ppsf = parse_indian_price(raw.get("Price (in rupees)") or raw.get("price_per_sqft"))
    if listed_ppsf is not None and (listed_ppsf < 100 or listed_ppsf > 500_000):
        listed_ppsf = None

    # Derive area from price / ppsf if area missing, or ppsf from price / area
    if area_sqft is None and listed_ppsf is not None and listed_ppsf > 0:
        est_area = total_price / listed_ppsf
        if 80 <= est_area <= 50_000:
            area_sqft = round(est_area, 1)

    if area_sqft is not None and (area_sqft < 50 or area_sqft > 100_000):
        area_sqft = None

    if listed_ppsf is not None:
        price_per_sqft = round(listed_ppsf, 2)
    elif area_sqft is not None and area_sqft > 0:
        price_per_sqft = round(total_price / area_sqft, 2)
    else:
        price_per_sqft = None

    bhk = extract_bhk(title) or parse_int_safe(raw.get("bhk") or raw.get("BHK"))
    bathrooms = parse_int_safe(raw.get("Bathroom") or raw.get("bathrooms"))
    if bathrooms is not None and bathrooms > 15:
        bathrooms = None
    balconies = parse_int_safe(raw.get("Balcony") or raw.get("balconies"))

    prop_type = extract_property_type(title) if title else "Other"
    furnishing = (raw.get("Furnishing") or raw.get("furnishing") or "Unspecified").strip() or "Unspecified"
    transaction = (raw.get("Transaction") or raw.get("transaction") or "Unspecified").strip() or "Unspecified"
    status = (raw.get("Status") or raw.get("status") or "Unspecified").strip() or "Unspecified"
    society = (raw.get("Society") or "").strip()

    cleaned = {
        "index": raw.get("Index", ""),
        "title": title or f"{prop_type} in {location_raw.replace('-', ' ').title()}",
        "city": location_raw,
        "city_display": location_raw.replace("-", " ").title(),
        "total_price_rupees": round(total_price, 2),
        "area_sqft": round(area_sqft, 2) if area_sqft is not None else None,
        "price_per_sqft": price_per_sqft,
        "bhk": bhk,
        "bathrooms": bathrooms,
        "balconies": balconies,
        "property_type": prop_type,
        "furnishing": furnishing,
        "transaction": transaction,
        "status": status,
        "society": society,
    }
    return True, cleaned, "ok"


def _dedup_key(rec: Dict[str, Any]) -> Tuple[Any, ...]:
    """Deterministic key for RDD deduplication via reduceByKey."""
    return (
        rec["city"],
        rec["title"].lower(),
        rec["total_price_rupees"],
        rec["area_sqft"],
        rec["bathrooms"],
    )


def run_rdd_cleaning_pipeline(
    dataset_path,
    partitions: int = config.SPARK_DEFAULT_PARTITIONS,
    source_label: str = "Authentic Historical Dataset",
) -> Tuple[Any, Dict[str, Any]]:
    """
    Execute full Spark RDD ingestion, missing-value profiling, cleaning,
    deduplication, repartitioning, and caching.
    Returns (cleaned_rdd, quality_report_dict).
    """
    t0 = time.perf_counter()
    raw_rdd, columns = ingest_csv_to_rdd(dataset_path, min_partitions=partitions)

    # 1. Distributed missing-value & original record count using aggregate()
    bc_cols = spark_engine.sc.broadcast(columns)

    def seq_op(acc, row):
        acc[0] += 1
        miss = acc[1]
        for c in bc_cols.value:
            val = row.get(c, "")
            if val is None or str(val).strip() == "":
                miss[c] = miss.get(c, 0) + 1
        return acc

    def comb_op(a, b):
        a[0] += b[0]
        for k, v in b[1].items():
            a[1][k] = a[1].get(k, 0) + v
        return a

    original_count, missing_counts = raw_rdd.aggregate([0, {}], seq_op, comb_op)

    # 2. Map to (is_valid, cleaned_record, reason)
    parsed_rdd = raw_rdd.map(clean_record)

    # Count invalid reasons via reduceByKey
    invalid_reasons_list = (
        parsed_rdd.filter(lambda x: not x[0])
        .map(lambda x: (x[2], 1))
        .reduceByKey(lambda a, b: a + b)
        .collect()
    )
    invalid_reasons = dict(invalid_reasons_list)
    invalid_count = sum(invalid_reasons.values())

    # 3. Filter valid records
    valid_rdd = parsed_rdd.filter(lambda x: x[0]).map(lambda x: x[1])

    # 4. Deduplicate using reduceByKey (tracks duplicate count in same shuffle)
    dedup_rdd = (
        valid_rdd.map(lambda rec: (_dedup_key(rec), (rec, 1)))
        .reduceByKey(lambda a, b: (a[0], a[1] + b[1]))
    )

    # Cache deduplicated pair RDD briefly to compute both counts & clean RDD
    dedup_rdd.cache()
    total_valid_before_dedup = dedup_rdd.map(lambda kv: kv[1][1]).sum()
    cleaned_rdd = dedup_rdd.map(lambda kv: kv[1][0]).repartition(partitions)
    spark_engine.register_cached_rdd("cleaned_properties", cleaned_rdd)

    cleaned_count = cleaned_rdd.count()
    dedup_rdd.unpersist(blocking=False)

    duplicate_count = int(total_valid_before_dedup - cleaned_count)
    duration_sec = round(time.perf_counter() - t0, 3)

    missing_summary = [
        {
            "column": col,
            "missing_count": missing_counts.get(col, 0),
            "missing_pct": round((missing_counts.get(col, 0) / original_count * 100.0), 2)
            if original_count > 0
            else 0.0,
        }
        for col in columns
    ]

    quality_report = {
        "dataset_path": str(dataset_path),
        "dataset_name": dataset_path.name,
        "source_label": source_label,
        "columns": columns,
        "original_records": int(original_count),
        "valid_records_before_dedup": int(total_valid_before_dedup),
        "invalid_records": int(invalid_count),
        "invalid_reasons": invalid_reasons,
        "duplicate_records": int(duplicate_count),
        "cleaned_records": int(cleaned_count),
        "retention_pct": round((cleaned_count / original_count * 100.0), 2)
        if original_count > 0
        else 0.0,
        "missing_values": missing_summary,
        "partitions": cleaned_rdd.getNumPartitions(),
        "cleaning_duration_sec": duration_sec,
        "lineage": spark_engine.get_lineage("cleaned_properties"),
    }

    return cleaned_rdd, quality_report
