"""
Estate Intelligence - Distributed Spark RDD Market Analytics
Computes overview KPIs, city-wise summaries, property type distributions,
deterministic market insights, relative affordability, and paginated property search.
"""
import math
import time
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

import config
from backend.spark_engine import spark_engine
from backend.storage import storage

# City-level coordinates (used strictly for city-level map aggregation, never claimed as property GPS)
INDIAN_CITY_COORDS: Dict[str, Tuple[float, float]] = {
    "new-delhi": (28.6139, 77.2090),
    "delhi": (28.6139, 77.2090),
    "bangalore": (12.9716, 77.5946),
    "bengaluru": (12.9716, 77.5946),
    "mumbai": (19.0760, 72.8777),
    "thane": (19.2183, 72.9781),
    "navi-mumbai": (19.0330, 73.0297),
    "pune": (18.5204, 73.8567),
    "kolkata": (22.5726, 88.3639),
    "gurgaon": (28.4595, 77.0266),
    "gurugram": (28.4595, 77.0266),
    "noida": (28.5355, 77.3910),
    "greater-noida": (28.4744, 77.5040),
    "faridabad": (28.4089, 77.3178),
    "ghaziabad": (28.6692, 77.4538),
    "ahmedabad": (23.0225, 72.5714),
    "hyderabad": (17.3850, 78.4867),
    "chennai": (13.0827, 80.2707),
    "jaipur": (26.9124, 75.7873),
    "lucknow": (26.8467, 80.9462),
    "chandigarh": (30.7333, 76.7794),
    "surat": (21.1702, 72.8311),
    "vadodara": (22.3072, 73.1812),
    "indore": (22.7196, 75.8577),
    "bhopal": (23.2599, 77.4126),
    "nagpur": (21.1458, 79.0882),
    "kochi": (9.9312, 76.2673),
    "coimbatore": (11.0168, 76.9558),
    "visakhapatnam": (17.6868, 83.2185),
    "bhubaneswar": (20.2961, 85.8245),
    "patna": (25.5941, 85.1376),
    "mohali": (30.7046, 76.7179),
    "zirakpur": (30.6425, 76.8173),
    "dehradun": (30.3165, 78.0322),
    "nashik": (19.9975, 73.7898),
    "guwahati": (26.1445, 91.7362),
    "mysore": (12.2958, 76.6394),
    "thiruvananthapuram": (8.5241, 76.9366),
    "mangalore": (12.9141, 74.8560),
    "vijayawada": (16.5062, 80.6480),
    "raipur": (21.2514, 81.6296),
    "ranchi": (23.3441, 85.3096),
    "jodhpur": (26.2389, 73.0243),
    "udaipur": (24.5854, 73.7125),
    "agra": (27.1767, 78.0081),
    "kanpur": (26.4499, 80.3319),
    "varanasi": (25.3176, 82.9739),
    "aurangabad": (19.8762, 75.3433),
    "rajkot": (22.3039, 70.8022),
    "ludhiana": (30.9010, 75.8573),
    "amritsar": (31.6340, 74.8723),
}


def _generate_insights(
    overview: Dict[str, Any],
    cities: List[Dict[str, Any]],
    prop_types: List[Dict[str, Any]],
    clusters: List[Dict[str, Any]],
) -> List[Dict[str, str]]:
    """Generate deterministic market insights from actual calculated RDD summaries."""
    insights: List[Dict[str, str]] = []
    if not cities or not clusters:
        return insights

    # 1. Highest average price city (minimum 20 listings to avoid tiny-sample noise)
    major_cities = [c for c in cities if c["properties"] >= 20] or cities
    priciest_city = max(major_cities, key=lambda c: c["average_price"])
    insights.append({
        "category": "Market Leader",
        "title": f"Highest Average Price: {priciest_city['city_display']}",
        "detail": (
            f"{priciest_city['city_display']} leads major markets with an average listing price of "
            f"₹{priciest_city['average_price'] / 1e5:,.2f} Lac across {priciest_city['properties']:,} properties."
        ),
    })

    # 2. Lowest average price/sqft city
    cities_with_ppsf = [c for c in major_cities if c.get("avg_price_per_sqft")]
    if cities_with_ppsf:
        most_affordable_city = min(cities_with_ppsf, key=lambda c: c["avg_price_per_sqft"])
        insights.append({
            "category": "Relative Affordability",
            "title": f"Lowest Avg Price/Sqft: {most_affordable_city['city_display']}",
            "detail": (
                f"{most_affordable_city['city_display']} records the lowest average rate among major cities at "
                f"₹{most_affordable_city['avg_price_per_sqft']:,.0f}/sqft."
            ),
        })

    # 3. Largest property segment
    largest_cluster = max(clusters, key=lambda c: c["count"])
    insights.append({
        "category": "ML Segmentation",
        "title": f"Dominant Segment: {largest_cluster['label']}",
        "detail": (
            f"The {largest_cluster['label']} cluster accounts for {largest_cluster['percentage']}% "
            f"({largest_cluster['count']:,} properties) with an average price of "
            f"₹{largest_cluster['avg_price'] / 1e5:,.2f} Lac."
        ),
    })

    # 4. Most common property type
    if prop_types:
        top_type = prop_types[0]
        insights.append({
            "category": "Inventory Mix",
            "title": f"Most Common Type: {top_type['property_type']}",
            "detail": (
                f"{top_type['property_type']} listings represent {top_type['percentage']}% "
                f"({top_type['count']:,} properties) of the cleaned dataset."
            ),
        })

    # 5. Market spread
    if overview.get("median_price") and overview.get("average_price"):
        ratio = overview["average_price"] / max(1.0, overview["median_price"])
        skew_note = "right-skewed by high-value luxury listings" if ratio > 1.2 else "relatively balanced"
        insights.append({
            "category": "Price Distribution",
            "title": f"Mean-to-Median Ratio: {ratio:.2f}x",
            "detail": (
                f"Average price (₹{overview['average_price'] / 1e5:,.2f} Lac) vs median "
                f"(₹{overview['median_price'] / 1e5:,.2f} Lac) indicates the market is {skew_note}."
            ),
        })

    return insights


def compute_all_analytics(clustered_rdd, cluster_summary: Dict[str, Any], quality_report: Dict[str, Any]) -> Dict[str, Any]:
    """Compute all distributed market analytics via Spark RDDs and persist summary."""
    t0 = time.perf_counter()

    # 1. Global KPIs via RDD aggregate()
    def seq_global(acc, r):
        acc[0] += 1
        acc[1] += r["total_price_rupees"]
        acc[2] = min(acc[2], r["total_price_rupees"])
        acc[3] = max(acc[3], r["total_price_rupees"])
        if r.get("price_per_sqft"):
            acc[4] += r["price_per_sqft"]
            acc[5] += 1
        if r.get("area_sqft"):
            acc[6] += r["area_sqft"]
            acc[7] += 1
        return acc

    def comb_global(a, b):
        return [
            a[0] + b[0],
            a[1] + b[1],
            min(a[2], b[2]),
            max(a[3], b[3]),
            a[4] + b[4],
            a[5] + b[5],
            a[6] + b[6],
            a[7] + b[7],
        ]

    g_cnt, g_sum_p, g_min_p, g_max_p, g_sum_ppsf, g_cnt_ppsf, g_sum_a, g_cnt_a = clustered_rdd.aggregate(
        [0, 0.0, float("inf"), 0.0, 0.0, 0, 0.0, 0], seq_global, comb_global
    )

    # Sample up to 25,000 records for percentiles & histogram without full collect
    sample_frac = min(1.0, 25_000 / max(1, g_cnt))
    sampled_prices = (
        clustered_rdd.map(lambda r: r["total_price_rupees"])
        .sample(False, sample_frac, seed=config.KMEANS_SEED)
        .collect()
    )
    median_price = float(np.median(sampled_prices)) if sampled_prices else 0.0
    percentiles = (
        {
            "p25": round(float(np.percentile(sampled_prices, 25)), 2),
            "p50": round(median_price, 2),
            "p75": round(float(np.percentile(sampled_prices, 75)), 2),
            "p90": round(float(np.percentile(sampled_prices, 90)), 2),
            "p95": round(float(np.percentile(sampled_prices, 95)), 2),
            "std": round(float(np.std(sampled_prices)), 2),
        }
        if sampled_prices
        else {}
    )

    # Price distribution histogram (capped at 95th percentile for readable chart)
    p95_val = percentiles.get("p95", g_max_p)
    trimmed = [p for p in sampled_prices if p <= p95_val]
    hist_counts, hist_edges = np.histogram(trimmed, bins=20) if trimmed else ([], [])
    price_histogram = [
        {
            "bin_start": round(float(hist_edges[i]), 2),
            "bin_end": round(float(hist_edges[i + 1]), 2),
            "count": int(hist_counts[i]),
        }
        for i in range(len(hist_counts))
    ]

    # 2. City-wise aggregation via aggregateByKey()
    def seq_city(acc, r):
        acc[0] += 1
        acc[1] += r["total_price_rupees"]
        acc[2] = min(acc[2], r["total_price_rupees"])
        acc[3] = max(acc[3], r["total_price_rupees"])
        if r.get("price_per_sqft"):
            acc[4] += r["price_per_sqft"]
            acc[5] += 1
        if r.get("area_sqft"):
            acc[6] += r["area_sqft"]
            acc[7] += 1
        return acc

    def comb_city(a, b):
        return [
            a[0] + b[0],
            a[1] + b[1],
            min(a[2], b[2]),
            max(a[3], b[3]),
            a[4] + b[4],
            a[5] + b[5],
            a[6] + b[6],
            a[7] + b[7],
        ]

    city_agg = (
        clustered_rdd.map(lambda r: ((r["city"], r["city_display"]), r))
        .aggregateByKey([0, 0.0, float("inf"), 0.0, 0.0, 0, 0.0, 0], seq_city, comb_city)
        .sortBy(lambda kv: kv[1][0], ascending=False)
        .collect()
    )

    cities = []
    for (city_slug, city_disp), vals in city_agg:
        cnt, sum_p, min_p, max_p, sum_ppsf, cnt_ppsf, sum_a, cnt_a = vals
        coords = INDIAN_CITY_COORDS.get(city_slug)
        cities.append({
            "city": city_slug,
            "city_display": city_disp,
            "properties": int(cnt),
            "average_price": round(sum_p / max(1, cnt), 2),
            "min_price": round(min_p, 2) if min_p != float("inf") else 0.0,
            "max_price": round(max_p, 2),
            "avg_price_per_sqft": round(sum_ppsf / cnt_ppsf, 2) if cnt_ppsf > 0 else None,
            "avg_area_sqft": round(sum_a / cnt_a, 2) if cnt_a > 0 else None,
            "lat": coords[0] if coords else None,
            "lon": coords[1] if coords else None,
        })

    # 3. Property type distribution via aggregateByKey()
    ptype_agg = (
        clustered_rdd.map(lambda r: (r["property_type"], (1, r["total_price_rupees"])))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .sortBy(lambda kv: kv[1][0], ascending=False)
        .collect()
    )
    prop_types = [
        {
            "property_type": ptype,
            "count": int(cnt),
            "percentage": round(cnt / max(1, g_cnt) * 100.0, 2),
            "avg_price": round(sum_p / max(1, cnt), 2),
        }
        for ptype, (cnt, sum_p) in ptype_agg
    ]

    # 4. BHK distribution via aggregateByKey()
    bhk_agg = (
        clustered_rdd.filter(lambda r: r.get("bhk") is not None)
        .map(lambda r: (int(r["bhk"]), (1, r["total_price_rupees"])))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .sortBy(lambda kv: kv[0], ascending=True)
        .collect()
    )
    bhk_dist = [
        {
            "bhk": bhk,
            "count": int(cnt),
            "avg_price": round(sum_p / max(1, cnt), 2),
        }
        for bhk, (cnt, sum_p) in bhk_agg
    ]

    overview = {
        "total_properties": int(g_cnt),
        "original_records": quality_report.get("original_records", int(g_cnt)),
        "average_price": round(g_sum_p / max(1, g_cnt), 2),
        "median_price": round(median_price, 2),
        "min_price": round(g_min_p, 2) if g_min_p != float("inf") else 0.0,
        "max_price": round(g_max_p, 2),
        "avg_price_per_sqft": round(g_sum_ppsf / g_cnt_ppsf, 2) if g_cnt_ppsf > 0 else None,
        "avg_area_sqft": round(g_sum_a / g_cnt_a, 2) if g_cnt_a > 0 else None,
        "cities_covered": len(cities),
        "active_clusters": cluster_summary.get("k", 0),
        "percentiles": percentiles,
        "computed_at": time.time(),
        "analytics_duration_sec": round(time.perf_counter() - t0, 3),
    }

    insights = _generate_insights(
        overview, cities, prop_types, cluster_summary.get("clusters", [])
    )

    bundle = {
        "overview": overview,
        "cities": cities,
        "property_types": prop_types,
        "bhk_distribution": bhk_dist,
        "price_histogram": price_histogram,
        "insights": insights,
    }
    storage.set_json("analytics_bundle", bundle)
    return bundle


def search_properties(
    clustered_rdd,
    location: str = "",
    cluster: str = "",
    property_type: str = "",
    furnishing: str = "",
    min_price: Optional[float] = None,
    max_price: Optional[float] = None,
    sort_by: str = "price_desc",
    page: int = 1,
    per_page: int = 18,
) -> Dict[str, Any]:
    """
    Filter, sort, and paginate properties using Spark RDD transformations.
    Uses zipWithIndex() + bounded slice filter so the full dataset is never collected.
    """
    loc_q = location.strip().lower()
    clu_q = cluster.strip().lower()
    ptype_q = property_type.strip().lower()
    furn_q = furnishing.strip().lower()

    def matches(r: Dict[str, Any]) -> bool:
        if loc_q and loc_q not in r["city"] and loc_q not in r["city_display"].lower():
            return False
        if clu_q and r.get("cluster_label", "").lower() != clu_q:
            return False
        if ptype_q and r.get("property_type", "").lower() != ptype_q:
            return False
        if furn_q and furn_q not in r.get("furnishing", "").lower():
            return False
        if min_price is not None and r["total_price_rupees"] < min_price:
            return False
        if max_price is not None and r["total_price_rupees"] > max_price:
            return False
        return True

    filtered_rdd = clustered_rdd.filter(matches)
    total_results = filtered_rdd.count()
    total_pages = max(1, math.ceil(total_results / per_page)) if total_results > 0 else 0
    page = max(1, min(page, max(1, total_pages)))

    if total_results == 0:
        return {
            "page": 1,
            "per_page": per_page,
            "total_results": 0,
            "total_pages": 0,
            "properties": [],
        }

    if sort_by == "price_asc":
        sorted_rdd = filtered_rdd.sortBy(lambda r: r["total_price_rupees"], ascending=True)
    elif sort_by == "area_desc":
        sorted_rdd = filtered_rdd.sortBy(lambda r: r.get("area_sqft") or 0.0, ascending=False)
    else:
        sorted_rdd = filtered_rdd.sortBy(lambda r: r["total_price_rupees"], ascending=False)

    start_idx = (page - 1) * per_page
    end_idx = start_idx + per_page

    page_items = (
        sorted_rdd.zipWithIndex()
        .filter(lambda kv: start_idx <= kv[1] < end_idx)
        .map(lambda kv: kv[0])
        .collect()
    )

    return {
        "page": page,
        "per_page": per_page,
        "total_results": int(total_results),
        "total_pages": total_pages,
        "properties": page_items,
    }


def compute_affordability(
    clustered_rdd,
    city: str,
    price_per_sqft: float,
    bhk: Optional[int] = None,
    property_type: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Compare a property's price/sqft against comparable properties in the same city.
    Requires at least MIN_COMPARABLES_FOR_AFFORDABILITY (10) records.
    """
    city_slug = city.strip().lower().replace(" ", "-")
    base_rdd = clustered_rdd.filter(
        lambda r: (r["city"] == city_slug or r["city_display"].lower() == city.strip().lower())
        and r.get("price_per_sqft") is not None
        and r["price_per_sqft"] > 0
    )

    # Try narrowest comparable group first
    comparables_rdd = base_rdd
    scope = f"All properties in {city.title()}"
    if bhk:
        bhk_rdd = base_rdd.filter(lambda r: r.get("bhk") == int(bhk))
        if bhk_rdd.count() >= config.MIN_COMPARABLES_FOR_AFFORDABILITY:
            comparables_rdd = bhk_rdd
            scope = f"{bhk} BHK properties in {city.title()}"

    # Take bounded sample (up to 5,000 comparables) for percentile calculation
    comp_ppsf = (
        comparables_rdd.map(lambda r: float(r["price_per_sqft"]))
        .take(5000)
    )
    n_comp = len(comp_ppsf)
    if n_comp < config.MIN_COMPARABLES_FOR_AFFORDABILITY:
        return {
            "sufficient_data": False,
            "comparable_count": n_comp,
            "minimum_required": config.MIN_COMPARABLES_FOR_AFFORDABILITY,
            "message": (
                f"Insufficient comparable records ({n_comp} found, minimum {config.MIN_COMPARABLES_FOR_AFFORDABILITY} required) "
                f"in {city.title()} to compute a reliable relative affordability comparison."
            ),
        }

    arr = np.array(comp_ppsf, dtype=np.float64)
    median_ppsf = float(np.median(arr))
    mean_ppsf = float(np.mean(arr))
    pct_diff = ((price_per_sqft - median_ppsf) / median_ppsf) * 100.0
    cheaper_pct = float(np.mean(arr >= price_per_sqft) * 100.0)

    if pct_diff <= -15:
        tier = "More Affordable than Market Median"
    elif pct_diff >= 15:
        tier = "Above Market Median (Premium Pricing)"
    else:
        tier = "Aligned with Market Median"

    return {
        "sufficient_data": True,
        "scope": scope,
        "comparable_count": n_comp,
        "input_price_per_sqft": round(price_per_sqft, 2),
        "comparable_median_ppsf": round(median_ppsf, 2),
        "comparable_mean_ppsf": round(mean_ppsf, 2),
        "diff_from_median_pct": round(pct_diff, 2),
        "percentile_affordability": round(cheaper_pct, 1),
        "assessment": tier,
        "explanation": (
            f"Compared against {n_comp:,} {scope}. Your rate of ₹{price_per_sqft:,.0f}/sqft is "
            f"{abs(pct_diff):.1f}% {'below' if pct_diff < 0 else 'above'} the comparable median "
            f"(₹{median_ppsf:,.0f}/sqft). This is a descriptive price comparison, not investment advice."
        ),
    }
