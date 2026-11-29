"""
Estate Intelligence - Singleton Apache Spark RDD Engine
Manages a single SparkSession / SparkContext per application process,
tracks cached RDDs, exposes Spark Web UI, lineage, and partition metadata.
"""
import atexit
import os
import sys
import threading
import time
from typing import Any, Dict, List, Optional

from pyspark import SparkConf
from pyspark.sql import SparkSession

import config


class SparkEngine:
    """Thread-safe singleton wrapper around SparkSession & SparkContext."""

    _instance: Optional["SparkEngine"] = None
    _lock = threading.Lock()

    def __new__(cls) -> "SparkEngine":
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self) -> None:
        if self._initialized:
            return
        self._init_lock = threading.Lock()
        self._spark: Optional[SparkSession] = None
        self._cached_rdds: Dict[str, Any] = {}
        self._started_at: Optional[float] = None
        self._initialized = True
        atexit.register(self.stop)

    def start(self) -> SparkSession:
        """Start or return the active SparkSession."""
        with self._init_lock:
            if self._spark is not None:
                try:
                    # Verify context is still alive
                    _ = self._spark.sparkContext.defaultParallelism
                    return self._spark
                except Exception:
                    self._spark = None

            if "JAVA_HOME" in os.environ:
                os.environ["JAVA_HOME"] = os.environ["JAVA_HOME"]

            os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
            os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

            conf = (
                SparkConf()
                .setAppName(config.SPARK_APP_NAME)
                .setMaster(config.SPARK_MASTER)
                .set("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
                .set("spark.ui.enabled", "true")
                .set("spark.ui.port", str(config.SPARK_UI_PORT))
                .set("spark.ui.showConsoleProgress", "false")
                .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .set("spark.sql.shuffle.partitions", str(config.SPARK_DEFAULT_PARTITIONS))
                .set("spark.python.worker.reuse", "true")
            )

            self._spark = SparkSession.builder.config(conf=conf).getOrCreate()
            self._spark.sparkContext.setLogLevel("ERROR")
            self._started_at = time.time()
            return self._spark

    @property
    def spark(self) -> SparkSession:
        return self.start()

    @property
    def sc(self):
        return self.start().sparkContext

    def register_cached_rdd(self, name: str, rdd: Any) -> Any:
        """Unpersist any previous RDD under `name` and cache the new one."""
        with self._init_lock:
            old = self._cached_rdds.get(name)
            if old is not None and old is not rdd:
                try:
                    old.unpersist(blocking=False)
                except Exception:
                    pass
            rdd.cache()
            self._cached_rdds[name] = rdd
            return rdd

    def unpersist_rdd(self, name: str) -> None:
        with self._init_lock:
            old = self._cached_rdds.pop(name, None)
            if old is not None:
                try:
                    old.unpersist(blocking=False)
                except Exception:
                    pass

    def get_cached_rdd(self, name: str) -> Optional[Any]:
        return self._cached_rdds.get(name)

    def get_lineage(self, name: str) -> Optional[str]:
        """Return actual RDD lineage via toDebugString()."""
        rdd = self._cached_rdds.get(name)
        if rdd is None:
            return None
        try:
            raw = rdd.toDebugString()
            return raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
        except Exception as exc:
            return f"Lineage unavailable: {exc}"

    def get_status(self) -> Dict[str, Any]:
        """Return actual Spark runtime status and execution metadata."""
        spark = self.start()
        sc = spark.sparkContext

        ui_url = None
        try:
            ui_url = sc.uiWebUrl
        except Exception:
            ui_url = None

        cached_info: List[Dict[str, Any]] = []
        for name, rdd in list(self._cached_rdds.items()):
            try:
                parts = rdd.getNumPartitions()
                is_cached = rdd.is_cached
            except Exception:
                parts = 0
                is_cached = False
            cached_info.append({
                "name": name,
                "partitions": parts,
                "is_cached": is_cached,
            })

        master_str = sc.master
        is_local = master_str.startswith("local")
        execution_mode = (
            f"Local Parallel Mode ({master_str}) — Single-JVM multi-core execution"
            if is_local
            else f"Cluster Mode ({master_str})"
        )

        return {
            "active": True,
            "app_name": sc.appName,
            "app_id": sc.applicationId,
            "spark_version": spark.version,
            "master": master_str,
            "execution_mode": execution_mode,
            "is_local_mode": is_local,
            "default_parallelism": sc.defaultParallelism,
            "spark_ui_url": ui_url,
            "uptime_seconds": round(time.time() - self._started_at, 1) if self._started_at else 0.0,
            "cached_rdds": cached_info,
        }

    def stop(self) -> None:
        with self._init_lock:
            for name in list(self._cached_rdds.keys()):
                try:
                    self._cached_rdds[name].unpersist(blocking=False)
                except Exception:
                    pass
            self._cached_rdds.clear()
            if self._spark is not None:
                try:
                    self._spark.stop()
                except Exception:
                    pass
                self._spark = None


spark_engine = SparkEngine()
