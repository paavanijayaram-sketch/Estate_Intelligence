"""
Estate Intelligence - Modular Flask REST API Routes
Covers all 6 dashboard modules, streaming controls, benchmarking, and reports.
"""
import uuid
from pathlib import Path
from flask import Blueprint, jsonify, request, send_file

import config
from backend.analytics import compute_affordability, search_properties
from backend.benchmarking import run_benchmark
from backend.clustering import clustering_service
from backend.data_ingestion import get_csv_preview, validate_csv_file
from backend.pipeline import pipeline
from backend.reports import build_excel_summary_report, generate_csv_report
from backend.spark_engine import spark_engine
from backend.storage import storage
from backend.streaming import streamer

api_bp = Blueprint("api", __name__, url_prefix="/api")


def _error(msg: str, code: int = 400):
    return jsonify({"success": False, "error": msg}), code


# ==========================================
# MODULE 1: HEALTH & COMMAND CENTER
# ==========================================

@api_bp.route("/health")
def health():
    return jsonify({
        "success": True,
        "pipeline": pipeline.get_status(),
        "spark": spark_engine.get_status(),
    })


@api_bp.route("/dashboard")
def dashboard_overview():
    analytics = storage.get_json("analytics_bundle")
    clusters = storage.get_json("cluster_summary")
    quality = storage.get_json("quality_report")
    return jsonify({
        "success": True,
        "pipeline": pipeline.get_status(),
        "spark": spark_engine.get_status(),
        "stream": streamer.get_status(),
        "overview": (analytics or {}).get("overview"),
        "cities": (analytics or {}).get("cities", [])[:15],
        "property_types": (analytics or {}).get("property_types", []),
        "clusters": (clusters or {}).get("clusters", []),
        "insights": (analytics or {}).get("insights", []),
        "quality": quality,
    })


# ==========================================
# MODULE 2: CLUSTERING INTELLIGENCE
# ==========================================

@api_bp.route("/clusters")
def get_clusters():
    clusters = storage.get_json("cluster_summary")
    elbow = storage.get_json("elbow_analysis")
    return jsonify({
        "success": True,
        "is_training": clustering_service.is_training,
        "cluster_summary": clusters,
        "elbow_analysis": elbow,
    })


@api_bp.route("/clusters/train", methods=["POST"])
def train_clusters():
    body = request.get_json(silent=True) or {}
    try:
        k = int(body.get("k", config.DEFAULT_K))
    except (TypeError, ValueError):
        return _error("Invalid value for k. Must be an integer.")
    if not (config.MIN_K <= k <= config.MAX_K):
        return _error(f"K must be between {config.MIN_K} and {config.MAX_K}.")

    try:
        result = pipeline.retrain_clustering(k=k)
        return jsonify({"success": True, "cluster_summary": result["clusters"]})
    except Exception as exc:
        return _error(str(exc), 500)


@api_bp.route("/clusters/elbow", methods=["POST"])
def compute_elbow():
    cleaned_rdd = spark_engine.get_cached_rdd("cleaned_properties")
    if cleaned_rdd is None:
        return _error("Cleaned RDD is not loaded yet. Please wait for pipeline initialization.", 503)
    try:
        results = clustering_service.run_elbow_analysis(cleaned_rdd)
        return jsonify({"success": True, "elbow": results})
    except Exception as exc:
        return _error(str(exc), 500)


@api_bp.route("/clusters/predict", methods=["POST"])
def predict_cluster():
    body = request.get_json(silent=True) or {}
    try:
        price = float(body.get("total_price_rupees", 0))
        if price <= 0:
            return _error("Property price must be greater than 0.")
        area = body.get("area_sqft")
        area = float(area) if area not in (None, "") else None
        bhk = body.get("bhk")
        bhk = int(bhk) if bhk not in (None, "") else None
        bathrooms = body.get("bathrooms")
        bathrooms = int(bathrooms) if bathrooms not in (None, "") else None

        prediction = clustering_service.predict_property({
            "total_price_rupees": price,
            "area_sqft": area,
            "bhk": bhk,
            "bathrooms": bathrooms,
        })

        # Optional affordability check if city provided
        city = (body.get("city") or "").strip()
        affordability = None
        clustered_rdd = spark_engine.get_cached_rdd("clustered_properties")
        if city and clustered_rdd is not None and prediction.get("computed_price_per_sqft"):
            affordability = compute_affordability(
                clustered_rdd,
                city=city,
                price_per_sqft=prediction["computed_price_per_sqft"],
                bhk=bhk,
            )

        return jsonify({
            "success": True,
            "prediction": prediction,
            "affordability": affordability,
        })
    except ValueError as exc:
        return _error(f"Invalid numeric input: {exc}", 400)
    except Exception as exc:
        return _error(str(exc), 500)


# ==========================================
# MODULE 3: LIVE MARKET PULSE (STREAMING)
# ==========================================

@api_bp.route("/stream/status")
def stream_status():
    return jsonify({"success": True, "stream": streamer.get_status()})


@api_bp.route("/stream/start", methods=["POST"])
def stream_start():
    body = request.get_json(silent=True) or {}
    source_mode = body.get("source_mode", "historical_replay")
    speed = body.get("speed")
    return jsonify({"success": True, "stream": streamer.start(source_mode=source_mode, speed=speed)})


@api_bp.route("/stream/pause", methods=["POST"])
def stream_pause():
    return jsonify({"success": True, "stream": streamer.pause()})


@api_bp.route("/stream/resume", methods=["POST"])
def stream_resume():
    return jsonify({"success": True, "stream": streamer.resume()})


@api_bp.route("/stream/stop", methods=["POST"])
def stream_stop():
    return jsonify({"success": True, "stream": streamer.stop()})


@api_bp.route("/stream/reset", methods=["POST"])
def stream_reset():
    return jsonify({"success": True, "stream": streamer.reset()})


@api_bp.route("/stream/speed", methods=["POST"])
def stream_speed():
    body = request.get_json(silent=True) or {}
    try:
        speed = int(body.get("speed", config.STREAM_DEFAULT_SPEED))
        interval = body.get("interval_sec")
        return jsonify({"success": True, "stream": streamer.set_speed(speed, interval)})
    except (TypeError, ValueError):
        return _error("Invalid speed parameter.")


@api_bp.route("/stream/submit", methods=["POST"])
def stream_submit():
    body = request.get_json(silent=True) or {}
    if not body.get("city") or not body.get("total_price_rupees"):
        return _error("City and total_price_rupees are required.")
    try:
        res = streamer.submit_manual_event(body)
        return jsonify({"success": True, **res})
    except Exception as exc:
        return _error(str(exc), 400)


# ==========================================
# MODULE 4: MARKET EXPLORER
# ==========================================

@api_bp.route("/market/overview")
def market_overview():
    analytics = storage.get_json("analytics_bundle") or {}
    clusters = storage.get_json("cluster_summary") or {}
    return jsonify({
        "success": True,
        "cities": analytics.get("cities", []),
        "property_types": analytics.get("property_types", []),
        "bhk_distribution": analytics.get("bhk_distribution", []),
        "price_histogram": analytics.get("price_histogram", []),
        "city_cluster_distribution": clusters.get("city_distribution", {}),
        "scatter_sample": clusters.get("scatter_sample", [])[:800],
    })


@api_bp.route("/market/properties")
def market_properties():
    clustered_rdd = spark_engine.get_cached_rdd("clustered_properties")
    if clustered_rdd is None:
        return _error("Dataset is still loading in Spark. Please wait a moment.", 503)

    try:
        location = request.args.get("location", "")
        cluster = request.args.get("cluster", "")
        property_type = request.args.get("property_type", "")
        furnishing = request.args.get("furnishing", "")
        sort_by = request.args.get("sort_by", "price_desc")
        min_p = request.args.get("min_price", "").strip()
        max_p = request.args.get("max_price", "").strip()
        min_price = float(min_p) if min_p else None
        max_price = float(max_p) if max_p else None
        page = max(1, request.args.get("page", 1, type=int))
        per_page = max(1, min(60, request.args.get("per_page", 18, type=int)))

        res = search_properties(
            clustered_rdd,
            location=location,
            cluster=cluster,
            property_type=property_type,
            furnishing=furnishing,
            min_price=min_price,
            max_price=max_price,
            sort_by=sort_by,
            page=page,
            per_page=per_page,
        )
        return jsonify({"success": True, **res})
    except ValueError as exc:
        return _error(f"Invalid filter value: {exc}", 400)
    except Exception as exc:
        return _error(str(exc), 500)


@api_bp.route("/market/affordability", methods=["POST"])
def market_affordability():
    clustered_rdd = spark_engine.get_cached_rdd("clustered_properties")
    if clustered_rdd is None:
        return _error("Dataset is not loaded yet.", 503)
    body = request.get_json(silent=True) or {}
    city = (body.get("city") or "").strip()
    try:
        ppsf = float(body.get("price_per_sqft", 0))
    except (TypeError, ValueError):
        return _error("Invalid price_per_sqft.")
    if not city or ppsf <= 0:
        return _error("Valid city and price_per_sqft are required.")
    bhk = body.get("bhk")
    bhk = int(bhk) if bhk not in (None, "") else None
    res = compute_affordability(clustered_rdd, city=city, price_per_sqft=ppsf, bhk=bhk)
    return jsonify({"success": True, "affordability": res})


# ==========================================
# MODULE 5: BIG DATA PERFORMANCE LAB
# ==========================================

@api_bp.route("/lab/status")
def lab_status():
    quality = storage.get_json("quality_report") or {}
    clusters = storage.get_json("cluster_summary") or {}
    return jsonify({
        "success": True,
        "spark": spark_engine.get_status(),
        "cleaned_lineage": spark_engine.get_lineage("cleaned_properties"),
        "clustered_lineage": spark_engine.get_lineage("clustered_properties"),
        "cleaning_duration_sec": quality.get("cleaning_duration_sec"),
        "clustering_duration_sec": clusters.get("training_duration_sec"),
        "stream": streamer.get_status(),
        "benchmark_history": storage.get_benchmark_history(limit=15),
    })


@api_bp.route("/lab/run-benchmark", methods=["POST"])
def lab_run_benchmark():
    body = request.get_json(silent=True) or {}
    try:
        size = int(body.get("dataset_size", 10000))
        partitions = int(body.get("partitions", 8))
        res = run_benchmark(dataset_size=size, partitions=partitions)
        return jsonify({
            "success": True,
            "result": res,
            "benchmark_history": storage.get_benchmark_history(limit=15),
        })
    except Exception as exc:
        return _error(str(exc), 500)


# ==========================================
# MODULE 6: DATA MANAGEMENT & REPORTS
# ==========================================

@api_bp.route("/data/summary")
def data_summary():
    quality = storage.get_json("quality_report") or {}
    preview = get_csv_preview(pipeline.active_dataset_path, limit=12)
    return jsonify({
        "success": True,
        "pipeline": pipeline.get_status(),
        "quality": quality,
        "preview": preview,
    })


@api_bp.route("/data/upload", methods=["POST"])
def data_upload():
    if "file" not in request.files:
        return _error("No file part in request.")
    f = request.files["file"]
    if not f or not f.filename:
        return _error("No file selected.")
    if not f.filename.lower().endswith(".csv"):
        return _error("Only .csv files are allowed.")

    safe_name = f"{uuid.uuid4().hex[:8]}_{Path(f.filename).name}"
    dest = config.UPLOADS_DIR / safe_name
    try:
        f.save(str(dest))
        validation = validate_csv_file(dest)
        if not validation["valid"]:
            dest.unlink(missing_ok=True)
            return _error(validation["error"], 400)

        started = pipeline.start_background_pipeline(
            dataset_path=dest,
            source_label=f"Uploaded Dataset ({Path(f.filename).name})",
        )
        return jsonify({
            "success": True,
            "started": started,
            "validation": validation,
            "message": "Dataset validated. Spark RDD pipeline started.",
        })
    except Exception as exc:
        dest.unlink(missing_ok=True)
        return _error(f"Upload failed: {exc}", 500)


@api_bp.route("/data/reprocess", methods=["POST"])
def data_reprocess():
    body = request.get_json(silent=True) or {}
    use_default = body.get("use_default", False)
    use_sample = body.get("use_sample", False)
    target_path = None
    label = None
    if use_default and config.DEFAULT_RAW_DATASET.exists():
        target_path = config.DEFAULT_RAW_DATASET
        label = "Authentic Historical Dataset (house_price_india.csv)"
    elif use_sample:
        from backend.data_ingestion import generate_sample_dataset
        target_path = generate_sample_dataset()
        label = "Deterministic Sample Dataset (2,500 rows)"

    started = pipeline.start_background_pipeline(dataset_path=target_path, source_label=label)
    return jsonify({
        "success": True,
        "started": started,
        "pipeline": pipeline.get_status(),
    })


@api_bp.route("/reports/download/<report_type>")
def download_report(report_type: str):
    try:
        if report_type == "excel":
            buf = build_excel_summary_report()
            return send_file(
                buf,
                as_attachment=True,
                download_name="Estate_Intelligence_Report.xlsx",
                mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
        buf = generate_csv_report(report_type)
        return send_file(
            buf,
            as_attachment=True,
            download_name=f"estate_intelligence_{report_type}.csv",
            mimetype="text/csv",
        )
    except ValueError as exc:
        return _error(str(exc), 400)
    except Exception as exc:
        return _error(f"Report generation failed: {exc}", 500)
