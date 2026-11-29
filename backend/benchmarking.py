"""
Estate Intelligence - Big Data Performance Lab
Runs genuine, fair benchmarks comparing:
1. Python sequential processing vs Spark RDD parallel processing
2. Cached vs Uncached Spark RDD repeated aggregations
3. Partition count scaling
"""
import random
import time
from typing import Any, Dict, List

import config
from backend.spark_engine import spark_engine
from backend.storage import storage


def _generate_benchmark_records(size: int, seed: int = 42) -> List[Dict[str, Any]]:
    """Generate deterministic synthetic records clearly labeled for benchmarking."""
    rng = random.Random(seed)
    cities = ["new-delhi", "bangalore", "mumbai", "hyderabad", "chennai", "pune", "kolkata", "thane"]
    return [
        {
            "city": rng.choice(cities),
            "price": rng.uniform(2_500_000, 45_000_000),
            "area": rng.uniform(450, 3200),
        }
        for _ in range(size)
    ]


def _python_sequential_workload(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Identical analytical workload in pure single-threaded Python."""
    filtered = [r for r in records if r["price"] > 3_000_000 and r["area"] > 500]
    city_agg: Dict[str, List[float]] = {}
    for r in filtered:
        c = r["city"]
        if c not in city_agg:
            city_agg[c] = [0.0, 0]
        city_agg[c][0] += r["price"]
        city_agg[c][1] += 1
    city_avg = {c: vals[0] / vals[1] for c, vals in city_agg.items()}
    total_ppsf = sum(r["price"] / r["area"] for r in filtered)
    return {"count": len(filtered), "cities": len(city_avg), "avg_ppsf": total_ppsf / max(1, len(filtered))}


def _spark_rdd_workload(rdd) -> Dict[str, Any]:
    """Identical analytical workload using Spark RDD transformations & actions."""
    filtered = rdd.filter(lambda r: r["price"] > 3_000_000 and r["area"] > 500)
    city_avg = (
        filtered.map(lambda r: (r["city"], (r["price"], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .mapValues(lambda v: v[0] / v[1])
        .collect()
    )
    ppsf_sum, ppsf_cnt = filtered.map(lambda r: (r["price"] / r["area"], 1)).reduce(
        lambda a, b: (a[0] + b[0], a[1] + b[1])
    )
    return {"count": ppsf_cnt, "cities": len(city_avg), "avg_ppsf": ppsf_sum / max(1, ppsf_cnt)}


def run_benchmark(dataset_size: int = 10_000, partitions: int = 8) -> Dict[str, Any]:
    """
    Execute controlled benchmark for given synthetic dataset size and partition count.
    Returns actual measured timings without fabrication.
    """
    dataset_size = max(1_000, min(150_000, int(dataset_size)))
    partitions = max(1, min(32, int(partitions)))

    sc = spark_engine.sc
    # Warm-up Spark JVM/Python workers with tiny job so startup overhead doesn't skew first run
    _ = sc.parallelize([1, 2, 3, 4], 2).sum()

    records = _generate_benchmark_records(dataset_size)

    # 1. Python sequential timing (best of 2 or average of 2)
    py_times = []
    for _ in range(2):
        t0 = time.perf_counter()
        _ = _python_sequential_workload(records)
        py_times.append((time.perf_counter() - t0) * 1000.0)
    python_ms = round(sum(py_times) / len(py_times), 2)

    # 2. Spark RDD Uncached (2 repeated analytical passes)
    rdd_uncached = sc.parallelize(records, partitions)
    t0 = time.perf_counter()
    _ = _spark_rdd_workload(rdd_uncached)
    spark_uncached_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    # 3. Spark RDD Cached (materializes cache on pass 1, measures pass 2)
    rdd_cached = sc.parallelize(records, partitions).cache()
    _ = rdd_cached.count()  # materialize cache
    t0 = time.perf_counter()
    _ = _spark_rdd_workload(rdd_cached)
    spark_cached_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    # Measure partition distribution
    part_sizes = rdd_cached.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()
    rdd_cached.unpersist(blocking=False)

    speedup = round(python_ms / max(0.01, spark_cached_ms), 2)

    result = {
        "dataset_label": f"Synthetic Benchmark ({dataset_size:,} records)",
        "dataset_size": dataset_size,
        "partitions": partitions,
        "records_per_partition": part_sizes,
        "python_ms": python_ms,
        "spark_uncached_ms": spark_uncached_ms,
        "spark_cached_ms": spark_cached_ms,
        "cache_speedup": round(spark_uncached_ms / max(0.01, spark_cached_ms), 2),
        "speedup_vs_python": speedup,
        "observation": (
            f"At {dataset_size:,} records in local mode, Spark cached execution took {spark_cached_ms} ms "
            f"vs Python sequential {python_ms} ms. "
            + (
                "For small datasets, JVM task scheduling and IPC serialization overhead make Spark slower than in-process Python."
                if spark_cached_ms > python_ms
                else "Parallel partition execution outpaced single-threaded Python."
            )
        ),
    }

    storage.save_benchmark_run(result)
    return result
