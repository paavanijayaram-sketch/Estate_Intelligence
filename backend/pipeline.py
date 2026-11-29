"""
Estate Intelligence - End-to-End Spark Pipeline Coordinator
Coordinates batch ingestion, RDD cleaning, K-Means clustering, and analytics
without blocking Flask request threads or creating duplicate SparkContexts.
"""
import threading
import time
from pathlib import Path
from typing import Any, Dict, Optional

import config
from backend.analytics import compute_all_analytics
from backend.clustering import clustering_service
from backend.data_ingestion import generate_sample_dataset
from backend.preprocessing import run_rdd_cleaning_pipeline
from backend.spark_engine import spark_engine
from backend.storage import check_hdfs_availability, storage


class PipelineCoordinator:
    """Manages active dataset state, background pipeline execution, and status."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.status: str = "IDLE"  # IDLE | RUNNING | READY | ERROR
        self.stage: str = "Not initialized"
        self.last_error: Optional[str] = None
        self.active_dataset_path: Path = (
            config.DEFAULT_RAW_DATASET
            if config.DEFAULT_RAW_DATASET.exists()
            else generate_sample_dataset()
        )
        self.active_source_label: str = (
            "Authentic Historical Dataset (house_price_india.csv)"
            if config.DEFAULT_RAW_DATASET.exists()
            else "Deterministic Sample Dataset"
        )
        self.last_run_at: Optional[float] = None

    def get_status(self) -> Dict[str, Any]:
        return {
            "status": self.status,
            "stage": self.stage,
            "last_error": self.last_error,
            "active_dataset": self.active_dataset_path.name,
            "source_label": self.active_source_label,
            "last_run_at": self.last_run_at,
            "hdfs": check_hdfs_availability(),
        }

    def run_full_pipeline(
        self,
        dataset_path: Optional[Path] = None,
        source_label: Optional[str] = None,
        k: int = config.DEFAULT_K,
        partitions: int = config.SPARK_DEFAULT_PARTITIONS,
    ) -> Dict[str, Any]:
        """Execute full Spark RDD pipeline synchronously (called either on startup or in background thread)."""
        with self._lock:
            self.status = "RUNNING"
            self.last_error = None
            target_path = dataset_path or self.active_dataset_path
            target_label = source_label or self.active_source_label

            try:
                self.stage = "Initializing Apache Spark RDD Engine..."
                spark_engine.start()

                self.stage = f"Ingesting & Cleaning {target_path.name} via Spark RDDs..."
                cleaned_rdd, quality_report = run_rdd_cleaning_pipeline(
                    target_path, partitions=partitions, source_label=target_label
                )
                storage.set_json("quality_report", quality_report)

                self.stage = f"Training Spark MLlib K-Means (K={k})..."
                cluster_summary = clustering_service.train(cleaned_rdd, k=k)

                self.stage = "Computing Distributed Market Analytics & Insights..."
                clustered_rdd = spark_engine.get_cached_rdd("clustered_properties")
                analytics_bundle = compute_all_analytics(
                    clustered_rdd, cluster_summary, quality_report
                )

                self.active_dataset_path = target_path
                self.active_source_label = target_label
                self.status = "READY"
                self.stage = "Pipeline Ready"
                self.last_run_at = time.time()

                return {
                    "quality": quality_report,
                    "clusters": cluster_summary,
                    "analytics": analytics_bundle,
                }
            except Exception as exc:
                self.status = "ERROR"
                self.stage = "Pipeline Failed"
                self.last_error = str(exc)
                raise

    def start_background_pipeline(
        self,
        dataset_path: Optional[Path] = None,
        source_label: Optional[str] = None,
        k: int = config.DEFAULT_K,
        partitions: int = config.SPARK_DEFAULT_PARTITIONS,
    ) -> bool:
        """Trigger pipeline in a daemon thread if not already running."""
        if self.status == "RUNNING":
            return False

        def _worker():
            try:
                self.run_full_pipeline(
                    dataset_path=dataset_path,
                    source_label=source_label,
                    k=k,
                    partitions=partitions,
                )
            except Exception:
                pass

        t = threading.Thread(target=_worker, name="SparkPipelineWorker", daemon=True)
        t.start()
        return True

    def retrain_clustering(self, k: int) -> Dict[str, Any]:
        """Retrain K-Means on currently cached cleaned_properties RDD without re-ingesting CSV."""
        with self._lock:
            cleaned_rdd = spark_engine.get_cached_rdd("cleaned_properties")
            if cleaned_rdd is None:
                raise RuntimeError("No cleaned dataset RDD in memory. Please run data processing first.")
            self.status = "RUNNING"
            self.stage = f"Retraining K-Means (K={k})..."
            try:
                cluster_summary = clustering_service.train(cleaned_rdd, k=k)
                clustered_rdd = spark_engine.get_cached_rdd("clustered_properties")
                quality_report = storage.get_json("quality_report") or {}
                analytics_bundle = compute_all_analytics(
                    clustered_rdd, cluster_summary, quality_report
                )
                self.status = "READY"
                self.stage = "Pipeline Ready"
                self.last_run_at = time.time()
                return {"clusters": cluster_summary, "analytics": analytics_bundle}
            except Exception as exc:
                self.status = "ERROR"
                self.last_error = str(exc)
                raise


pipeline = PipelineCoordinator()
