"""
Automated End-to-End Test Suite for Estate Intelligence.
Tests Spark RDD engine, cleaning, K-Means clustering, analytics, streaming,
benchmarking, and Flask REST APIs.
"""
import time
import pytest

from app import create_app
from backend.benchmarking import run_benchmark
from backend.clustering import clustering_service
from backend.data_ingestion import generate_sample_dataset, validate_csv_file
from backend.pipeline import pipeline
from backend.spark_engine import spark_engine
from backend.streaming import streamer


@pytest.fixture(scope="module")
def sample_pipeline():
    """Initialize Spark and run full pipeline on deterministic 2,500-row sample."""
    sample_path = generate_sample_dataset(num_rows=1500, seed=42)
    res = pipeline.run_full_pipeline(
        dataset_path=sample_path,
        source_label="Pytest Deterministic Sample",
        k=3,
        partitions=4,
    )
    yield res
    streamer.stop()


@pytest.fixture(scope="module")
def client(sample_pipeline):
    flask_app = create_app(auto_start_pipeline=False)
    flask_app.config["TESTING"] = True
    with flask_app.test_client() as c:
        yield c


def test_spark_singleton():
    s1 = spark_engine.start()
    s2 = spark_engine.start()
    assert s1 is s2
    status = spark_engine.get_status()
    assert status["active"] is True
    assert status["is_local_mode"] is True


def test_cleaning_and_quality_report(sample_pipeline):
    q = sample_pipeline["quality"]
    assert q["original_records"] == 1500
    assert q["cleaned_records"] > 0
    assert q["cleaned_records"] + q["invalid_records"] + q["duplicate_records"] == q["original_records"]
    assert q["partitions"] == 4
    assert "ShuffledRDD" in (q["lineage"] or "") or "PythonRDD" in (q["lineage"] or "")


def test_kmeans_clustering_and_prediction(sample_pipeline):
    cs = sample_pipeline["clusters"]
    assert cs["k"] == 3
    labels = [c["label"] for c in cs["clusters"]]
    assert labels == ["Affordable", "Mid-Range", "Premium"]
    # Verify price ordering
    avgs = [c["avg_price"] for c in cs["clusters"]]
    assert avgs[0] <= avgs[1] <= avgs[2]
    assert cs["wssse"] > 0

    pred = clustering_service.predict_property({
        "total_price_rupees": 9_500_000,
        "area_sqft": 1100,
        "bhk": 2,
        "bathrooms": 2,
    })
    assert pred["cluster_label"] in labels
    assert pred["computed_price_per_sqft"] > 0


def test_dynamic_k_and_elbow(client):
    res = client.post("/api/clusters/train", json={"k": 4})
    assert res.status_code == 200
    data = res.get_json()
    assert data["cluster_summary"]["k"] == 4
    assert len(data["cluster_summary"]["clusters"]) == 4

    # Restore K=3
    res3 = client.post("/api/clusters/train", json={"k": 3})
    assert res3.status_code == 200

    elbow_res = client.post("/api/clusters/elbow")
    assert elbow_res.status_code == 200
    elbow = elbow_res.get_json()["elbow"]
    assert len(elbow) >= 5
    # WSSSE generally decreases as K increases
    assert elbow[0]["wssse"] >= elbow[-1]["wssse"]


def test_market_explorer_pagination_and_affordability(client):
    res = client.get("/api/market/properties?page=1&per_page=10&sort_by=price_desc")
    assert res.status_code == 200
    data = res.get_json()
    assert data["success"] is True
    assert len(data["properties"]) <= 10
    assert data["total_results"] > 0

    # Invalid filter returns 400
    bad = client.get("/api/market/properties?min_price=notanumber")
    assert bad.status_code == 400


def test_streaming_lifecycle(client):
    streamer.reset()
    r1 = client.post("/api/stream/start", json={"source_mode": "synthetic", "speed": 4})
    assert r1.status_code == 200
    assert r1.get_json()["stream"]["state"] == "RUNNING"

    time.sleep(2.2)

    r_pause = client.post("/api/stream/pause")
    assert r_pause.get_json()["stream"]["state"] == "PAUSED"

    r_resume = client.post("/api/stream/resume")
    assert r_resume.get_json()["stream"]["state"] == "RUNNING"

    r_sub = client.post("/api/stream/submit", json={
        "city": "thane",
        "total_price_rupees": 7500000,
        "area_sqft": 950,
        "bhk": 2,
    })
    assert r_sub.status_code == 200

    r_stop = client.post("/api/stream/stop")
    st = r_stop.get_json()["stream"]
    assert st["state"] == "STOPPED"
    assert st["events_processed"] >= 1
    assert st["micro_batches_processed"] >= 1


def test_benchmark_and_reports(client):
    bench = run_benchmark(dataset_size=1000, partitions=4)
    assert bench["python_ms"] > 0
    assert bench["spark_uncached_ms"] > 0
    assert bench["spark_cached_ms"] > 0

    for endpoint in [
        "/api/dashboard",
        "/api/lab/status",
        "/api/data/summary",
        "/api/reports/download/excel",
        "/api/reports/download/cities",
        "/api/reports/download/clusters",
    ]:
        resp = client.get(endpoint)
        assert resp.status_code == 200
