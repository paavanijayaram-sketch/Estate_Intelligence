"""
Estate Intelligence - Spark RDD K-Means Clustering Engine
Uses pyspark.mllib.clustering.KMeans on distributed RDDs of normalized
multi-feature vectors, with dynamic K selection, Elbow analysis,
bounded-sample Silhouette score, and What-If prediction.
"""
import math
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
from pyspark.mllib.clustering import KMeans
from pyspark.mllib.linalg import Vectors

import config
from backend.spark_engine import spark_engine
from backend.storage import storage

FEATURE_NAMES = [
    "log_price",
    "log_area",
    "log_price_per_sqft",
    "bhk",
    "bathrooms",
]


def _generate_cluster_labels(sorted_cluster_ids: List[int]) -> Dict[int, str]:
    """
    Assign meaningful segment names ordered from lowest to highest average price.
    Never assumes cluster ID 0 == Affordable.
    """
    k = len(sorted_cluster_ids)
    presets = {
        2: ["Affordable", "Premium"],
        3: ["Affordable", "Mid-Range", "Premium"],
        4: ["Budget", "Mid-Range", "Upper Mid-Range", "Premium"],
        5: ["Budget", "Economy", "Mid-Range", "Upper Mid-Range", "Premium"],
        6: ["Budget", "Economy", "Mid-Range", "Upper Mid-Range", "Premium", "Luxury"],
        7: ["Budget", "Economy", "Lower Mid-Range", "Mid-Range", "Upper Mid-Range", "Premium", "Luxury"],
    }
    names = presets.get(k) or [f"Segment {i + 1}" for i in range(k)]
    return {cid: names[idx] for idx, cid in enumerate(sorted_cluster_ids)}


def _compute_feature_stats(cleaned_rdd) -> Dict[str, Any]:
    """Compute distributed price cap (99.5th percentile approx) and feature means via RDD."""
    # Sample up to 20,000 prices to estimate 99.5th percentile cap without full collect
    total = cleaned_rdd.count()
    frac = min(1.0, 20_000 / max(1, total))
    price_sample = cleaned_rdd.map(lambda r: r["total_price_rupees"]).sample(False, frac, seed=config.KMEANS_SEED).collect()
    price_cap = float(np.percentile(price_sample, 99.5)) if price_sample else 100_000_000.0

    # Distributed sums & counts for secondary features (never treat missing as 0)
    def seq_op(acc, r):
        for idx, key in enumerate(["area_sqft", "price_per_sqft", "bhk", "bathrooms"]):
            val = r.get(key)
            if val is not None and val > 0:
                acc[idx][0] += float(val)
                acc[idx][1] += 1
        return acc

    def comb_op(a, b):
        for idx in range(4):
            a[idx][0] += b[idx][0]
            a[idx][1] += b[idx][1]
        return a

    sums_counts = cleaned_rdd.aggregate([[0.0, 0], [0.0, 0], [0.0, 0], [0.0, 0]], seq_op, comb_op)
    defaults = [1000.0, 6000.0, 2.0, 2.0]
    keys = ["area_sqft", "price_per_sqft", "bhk", "bathrooms"]
    fill_means = {}
    for idx, key in enumerate(keys):
        s, c = sums_counts[idx]
        fill_means[key] = round(s / c, 2) if c > 0 else defaults[idx]

    return {"price_cap": price_cap, "fill_means": fill_means}


def _extract_raw_vector(rec: Dict[str, Any], price_cap: float, fill_means: Dict[str, float]) -> List[float]:
    capped_price = min(float(rec["total_price_rupees"]), price_cap)
    area = float(rec["area_sqft"]) if rec.get("area_sqft") and rec["area_sqft"] > 0 else fill_means["area_sqft"]
    ppsf = float(rec["price_per_sqft"]) if rec.get("price_per_sqft") and rec["price_per_sqft"] > 0 else fill_means["price_per_sqft"]
    bhk = float(rec["bhk"]) if rec.get("bhk") and rec["bhk"] > 0 else fill_means["bhk"]
    bath = float(rec["bathrooms"]) if rec.get("bathrooms") and rec["bathrooms"] > 0 else fill_means["bathrooms"]
    return [
        math.log1p(capped_price),
        math.log1p(area),
        math.log1p(ppsf),
        bhk,
        bath,
    ]


def _compute_silhouette_sample(vectors: List[List[float]], labels: List[int]) -> Optional[float]:
    """Compute Silhouette score on a bounded sample of feature vectors using NumPy."""
    n = len(vectors)
    if n < 10 or len(set(labels)) < 2:
        return None
    X = np.array(vectors, dtype=np.float64)
    y = np.array(labels, dtype=np.int32)
    unique_labels = np.unique(y)

    # Pairwise Euclidean distances (n <= 1500 -> <= 2.25M floats, ~18MB)
    diff = X[:, None, :] - X[None, :, :]
    dist_matrix = np.sqrt(np.sum(diff * diff, axis=2))

    scores = np.zeros(n, dtype=np.float64)
    for i in range(n):
        own_label = y[i]
        own_mask = (y == own_label)
        own_count = int(np.sum(own_mask))
        if own_count <= 1:
            scores[i] = 0.0
            continue
        a_i = float(np.sum(dist_matrix[i, own_mask]) / (own_count - 1))
        b_i = float("inf")
        for lbl in unique_labels:
            if lbl == own_label:
                continue
            other_mask = (y == lbl)
            if np.any(other_mask):
                mean_d = float(np.mean(dist_matrix[i, other_mask]))
                if mean_d < b_i:
                    b_i = mean_d
        denom = max(a_i, b_i)
        scores[i] = (b_i - a_i) / denom if denom > 0 else 0.0
    return round(float(np.mean(scores)), 4)


class ClusteringService:
    """Thread-safe service managing RDD K-Means training, evaluation, and inference."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.model_meta: Optional[Dict[str, Any]] = storage.get_json("kmeans_model_meta")
        self.cluster_summary: Optional[Dict[str, Any]] = storage.get_json("cluster_summary")
        self.is_training: bool = False
        self.last_error: Optional[str] = None

    def _prepare_normalized_rdd(self, cleaned_rdd):
        """Extract features, compute distributed mean/std, and return cached normalized RDD + params."""
        stats = _compute_feature_stats(cleaned_rdd)
        sc = spark_engine.sc
        bc_cap = sc.broadcast(stats["price_cap"])
        bc_fill = sc.broadcast(stats["fill_means"])

        raw_vec_rdd = cleaned_rdd.map(
            lambda r: (r, _extract_raw_vector(r, bc_cap.value, bc_fill.value))
        )

        # Distributed mean & std via RDD aggregate
        dim = len(FEATURE_NAMES)

        def seq_stat(acc, item):
            vec = item[1]
            acc[0] += 1
            for j in range(dim):
                acc[1][j] += vec[j]
                acc[2][j] += vec[j] * vec[j]
            return acc

        def comb_stat(a, b):
            a[0] += b[0]
            for j in range(dim):
                a[1][j] += b[1][j]
                a[2][j] += b[2][j]
            return a

        count, sums, sq_sums = raw_vec_rdd.aggregate(
            [0, [0.0] * dim, [0.0] * dim], seq_stat, comb_stat
        )

        means = [s / max(1, count) for s in sums]
        stds = []
        for j in range(dim):
            var = max(0.0, (sq_sums[j] / max(1, count)) - (means[j] ** 2))
            sd = math.sqrt(var)
            stds.append(sd if sd > 1e-8 else 1.0)

        bc_means = sc.broadcast(means)
        bc_stds = sc.broadcast(stds)

        paired_rdd = raw_vec_rdd.map(
            lambda item: (
                item[0],
                Vectors.dense(
                    [(item[1][j] - bc_means.value[j]) / bc_stds.value[j] for j in range(dim)]
                ),
            )
        )
        spark_engine.register_cached_rdd("normalized_features", paired_rdd)
        vec_only_rdd = paired_rdd.map(lambda x: x[1])
        spark_engine.register_cached_rdd("kmeans_vectors", vec_only_rdd)

        norm_params = {
            "features": FEATURE_NAMES,
            "price_cap": stats["price_cap"],
            "fill_means": stats["fill_means"],
            "means": means,
            "stds": stds,
        }
        return paired_rdd, vec_only_rdd, norm_params

    def train(self, cleaned_rdd, k: int = config.DEFAULT_K) -> Dict[str, Any]:
        """Train Spark MLlib K-Means on cached normalized RDD and attach labels."""
        k = max(config.MIN_K, min(config.MAX_K, int(k)))
        with self._lock:
            self.is_training = True
            self.last_error = None
            t0 = time.perf_counter()
            try:
                paired_rdd, vec_only_rdd, norm_params = self._prepare_normalized_rdd(cleaned_rdd)

                model = KMeans.train(
                    vec_only_rdd,
                    k=k,
                    maxIterations=config.KMEANS_MAX_ITERATIONS,
                    initializationMode="k-means||",
                    seed=config.KMEANS_SEED,
                )

                wssse = float(model.computeCost(vec_only_rdd))
                centers = [c.tolist() for c in model.clusterCenters]
                sc = spark_engine.sc
                bc_centers = sc.broadcast(centers)

                def assign_nearest(item):
                    rec, vec = item
                    arr = vec.toArray()
                    best_cid = 0
                    best_dist = float("inf")
                    for cid, center in enumerate(bc_centers.value):
                        d = sum((arr[j] - center[j]) ** 2 for j in range(len(center)))
                        if d < best_dist:
                            best_dist = d
                            best_cid = cid
                    return (best_cid, (rec, arr.tolist()))

                assigned_rdd = paired_rdd.map(assign_nearest)
                assigned_rdd.cache()

                # Compute cluster-wise stats via reduceByKey to determine price-ordered labels
                def seq_c(acc, item):
                    rec = item[0]
                    acc[0] += 1
                    acc[1] += rec["total_price_rupees"]
                    if rec.get("area_sqft"):
                        acc[2] += rec["area_sqft"]
                        acc[3] += 1
                    if rec.get("price_per_sqft"):
                        acc[4] += rec["price_per_sqft"]
                        acc[5] += 1
                    return acc

                def comb_c(a, b):
                    return [a[i] + b[i] for i in range(6)]

                raw_stats = (
                    assigned_rdd.aggregateByKey([0, 0.0, 0.0, 0, 0.0, 0], seq_c, comb_c)
                    .collect()
                )

                # Sort clusters by average price ascending
                sorted_stats = sorted(
                    raw_stats,
                    key=lambda kv: (kv[1][1] / max(1, kv[1][0])),
                )
                sorted_cids = [kv[0] for kv in sorted_stats]
                labels_map = _generate_cluster_labels(sorted_cids)

                bc_labels = sc.broadcast(labels_map)

                # Build final clustered_properties RDD with Cluster & Cluster_Label
                def attach_label(kv):
                    cid, (rec, _) = kv
                    out = dict(rec)
                    out["cluster_id"] = int(cid)
                    out["cluster_label"] = bc_labels.value[int(cid)]
                    return out

                clustered_rdd = assigned_rdd.map(attach_label)
                spark_engine.register_cached_rdd("clustered_properties", clustered_rdd)
                total_clustered = clustered_rdd.count()

                # Bounded sample for Silhouette score & scatter plot
                sample_frac = min(1.0, config.SCATTER_SAMPLE_SIZE / max(1, total_clustered))
                sampled_items = (
                    assigned_rdd.sample(False, sample_frac, seed=config.KMEANS_SEED)
                    .take(config.SCATTER_SAMPLE_SIZE)
                )
                assigned_rdd.unpersist(blocking=False)

                sil_vectors = [item[1][1] for item in sampled_items]
                sil_labels = [item[0] for item in sampled_items]
                silhouette = _compute_silhouette_sample(sil_vectors, sil_labels)

                scatter_points = []
                for cid, (rec, _) in sampled_items:
                    scatter_points.append({
                        "cluster_id": int(cid),
                        "cluster_label": labels_map[int(cid)],
                        "city": rec["city_display"],
                        "title": rec["title"][:60],
                        "total_price_rupees": rec["total_price_rupees"],
                        "area_sqft": rec.get("area_sqft") or norm_params["fill_means"]["area_sqft"],
                        "price_per_sqft": rec.get("price_per_sqft") or norm_params["fill_means"]["price_per_sqft"],
                        "bhk": rec.get("bhk") or int(round(norm_params["fill_means"]["bhk"])),
                    })

                # City-wise cluster distribution via RDD reduceByKey
                city_cluster_counts = (
                    clustered_rdd.map(lambda r: ((r["city_display"], r["cluster_label"]), 1))
                    .reduceByKey(lambda a, b: a + b)
                    .collect()
                )
                city_dist: Dict[str, Dict[str, int]] = {}
                for (city, lbl), cnt in city_cluster_counts:
                    city_dist.setdefault(city, {})[lbl] = int(cnt)

                clusters_info = []
                for cid, agg_vals in sorted_stats:
                    cnt, sum_p, sum_a, cnt_a, sum_ppsf, cnt_ppsf = agg_vals
                    clusters_info.append({
                        "cluster_id": int(cid),
                        "label": labels_map[int(cid)],
                        "count": int(cnt),
                        "percentage": round(cnt / max(1, total_clustered) * 100.0, 2),
                        "avg_price": round(sum_p / max(1, cnt), 2),
                        "avg_area": round(sum_a / cnt_a, 2) if cnt_a > 0 else None,
                        "avg_price_per_sqft": round(sum_ppsf / cnt_ppsf, 2) if cnt_ppsf > 0 else None,
                    })

                duration_sec = round(time.perf_counter() - t0, 3)

                self.model_meta = {
                    "k": k,
                    "centers": centers,
                    "labels_map": {str(key): val for key, val in labels_map.items()},
                    "norm_params": norm_params,
                    "wssse": round(wssse, 2),
                    "silhouette_score": silhouette,
                    "training_duration_sec": duration_sec,
                    "trained_records": int(total_clustered),
                    "trained_at": time.time(),
                    "algorithm": "Spark MLlib K-Means (k-means||)",
                }
                self.cluster_summary = {
                    "k": k,
                    "wssse": round(wssse, 2),
                    "silhouette_score": silhouette,
                    "training_duration_sec": duration_sec,
                    "total_records": int(total_clustered),
                    "features": FEATURE_NAMES,
                    "clusters": clusters_info,
                    "scatter_sample": scatter_points,
                    "city_distribution": city_dist,
                    "algorithm": "Spark MLlib K-Means (k-means||)",
                    "lineage": spark_engine.get_lineage("clustered_properties"),
                }

                storage.set_json("kmeans_model_meta", self.model_meta)
                storage.set_json("cluster_summary", self.cluster_summary)
                return self.cluster_summary
            except Exception as exc:
                self.last_error = str(exc)
                raise
            finally:
                self.is_training = False

    def run_elbow_analysis(self, cleaned_rdd, k_min: int = config.MIN_K, k_max: int = config.MAX_K) -> List[Dict[str, Any]]:
        """Run Elbow method across K values on cached normalized vector RDD."""
        vec_only_rdd = spark_engine.get_cached_rdd("kmeans_vectors")
        if vec_only_rdd is None:
            _, vec_only_rdd, _ = self._prepare_normalized_rdd(cleaned_rdd)

        results = []
        for k in range(k_min, k_max + 1):
            t0 = time.perf_counter()
            model = KMeans.train(
                vec_only_rdd,
                k=k,
                maxIterations=30,
                initializationMode="k-means||",
                seed=config.KMEANS_SEED,
            )
            wssse = float(model.computeCost(vec_only_rdd))
            results.append({
                "k": k,
                "wssse": round(wssse, 2),
                "duration_sec": round(time.perf_counter() - t0, 3),
            })
        storage.set_json("elbow_analysis", results)
        return results

    def predict_property(self, prop: Dict[str, Any]) -> Dict[str, Any]:
        """Classify a single property or What-If input using stored normalization & centroids."""
        if not self.model_meta:
            raise RuntimeError("K-Means model is not trained yet.")

        norm = self.model_meta["norm_params"]
        price = float(prop.get("total_price_rupees", 0))
        if price <= 0:
            raise ValueError("Property price must be greater than 0.")

        area = prop.get("area_sqft")
        area = float(area) if area is not None and float(area) > 0 else norm["fill_means"]["area_sqft"]
        ppsf = prop.get("price_per_sqft")
        if ppsf is not None and float(ppsf) > 0:
            ppsf = float(ppsf)
        else:
            ppsf = round(price / area, 2) if area > 0 else norm["fill_means"]["price_per_sqft"]

        bhk = float(prop.get("bhk")) if prop.get("bhk") else norm["fill_means"]["bhk"]
        bath = float(prop.get("bathrooms")) if prop.get("bathrooms") else norm["fill_means"]["bathrooms"]

        capped_price = min(price, norm["price_cap"])
        raw_vec = [
            math.log1p(capped_price),
            math.log1p(area),
            math.log1p(ppsf),
            bhk,
            bath,
        ]
        means = norm["means"]
        stds = norm["stds"]
        z_vec = [(raw_vec[j] - means[j]) / stds[j] for j in range(len(raw_vec))]

        centers = self.model_meta["centers"]
        best_cid = 0
        best_dist = float("inf")
        for cid, center in enumerate(centers):
            dist = math.sqrt(sum((z_vec[j] - center[j]) ** 2 for j in range(len(center))))
            if dist < best_dist:
                best_dist = dist
                best_cid = cid

        label = self.model_meta["labels_map"].get(str(best_cid), f"Cluster {best_cid}")

        # Find cluster averages for comparison
        cluster_avg = None
        if self.cluster_summary:
            for c in self.cluster_summary.get("clusters", []):
                if c["cluster_id"] == best_cid:
                    cluster_avg = c
                    break

        return {
            "cluster_id": best_cid,
            "cluster_label": label,
            "distance_to_centroid": round(best_dist, 4),
            "computed_price_per_sqft": round(ppsf, 2),
            "area_sqft_used": round(area, 2),
            "cluster_averages": cluster_avg,
        }


clustering_service = ClusteringService()
