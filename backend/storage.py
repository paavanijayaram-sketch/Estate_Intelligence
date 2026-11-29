"""
Estate Intelligence - Lightweight Persistence & Storage Adapter
Manages SQLite metadata/summaries and optional HDFS availability detection.
"""
import json
import shutil
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import config


class StorageManager:
    """Thread-safe SQLite metadata store for summaries, model state, and benchmarks."""

    def __init__(self, db_path: Path = config.SQLITE_DB_PATH) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS kv_store (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS benchmark_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at REAL NOT NULL,
                    dataset_size INTEGER NOT NULL,
                    partitions INTEGER NOT NULL,
                    python_ms REAL NOT NULL,
                    spark_uncached_ms REAL NOT NULL,
                    spark_cached_ms REAL NOT NULL,
                    speedup_vs_python REAL NOT NULL,
                    details_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS stream_events_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT,
                    city TEXT,
                    property_type TEXT,
                    total_price_rupees REAL,
                    area_sqft REAL,
                    price_per_sqft REAL,
                    bhk INTEGER,
                    cluster_id INTEGER,
                    cluster_label TEXT,
                    source TEXT,
                    processed_at REAL
                );
                """
            )

    def set_json(self, key: str, data: Any) -> None:
        payload = json.dumps(data, default=str)
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO kv_store (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at
                """,
                (key, payload, time.time()),
            )

    def get_json(self, key: str, default: Any = None) -> Any:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT value FROM kv_store WHERE key = ?", (key,)).fetchone()
            if row is None:
                return default
            try:
                return json.loads(row["value"])
            except Exception:
                return default

    def save_benchmark_run(self, result: Dict[str, Any]) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO benchmark_runs (
                    created_at, dataset_size, partitions, python_ms,
                    spark_uncached_ms, spark_cached_ms, speedup_vs_python, details_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    time.time(),
                    int(result.get("dataset_size", 0)),
                    int(result.get("partitions", 0)),
                    float(result.get("python_ms", 0.0)),
                    float(result.get("spark_uncached_ms", 0.0)),
                    float(result.get("spark_cached_ms", 0.0)),
                    float(result.get("speedup_vs_python", 0.0)),
                    json.dumps(result, default=str),
                ),
            )

    def get_benchmark_history(self, limit: int = 20) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT details_json, created_at FROM benchmark_runs ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            out = []
            for r in rows:
                try:
                    d = json.loads(r["details_json"])
                    d["created_at"] = r["created_at"]
                    out.append(d)
                except Exception:
                    pass
            return out

    def log_stream_events(self, events: List[Dict[str, Any]]) -> None:
        if not events:
            return
        with self._lock, self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO stream_events_log (
                    event_id, city, property_type, total_price_rupees,
                    area_sqft, price_per_sqft, bhk, cluster_id,
                    cluster_label, source, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        e.get("event_id"),
                        e.get("city"),
                        e.get("property_type"),
                        e.get("total_price_rupees"),
                        e.get("area_sqft"),
                        e.get("price_per_sqft"),
                        e.get("bhk"),
                        e.get("cluster_id"),
                        e.get("cluster_label"),
                        e.get("source"),
                        e.get("processed_at", time.time()),
                    )
                    for e in events
                ],
            )
            # Keep table bounded to latest 5000 events
            conn.execute(
                """
                DELETE FROM stream_events_log
                WHERE id NOT IN (
                    SELECT id FROM stream_events_log ORDER BY id DESC LIMIT 5000
                )
                """
            )

    def clear_stream_events(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("DELETE FROM stream_events_log")


def check_hdfs_availability() -> Dict[str, Any]:
    """Optional HDFS adapter check: detects if Hadoop HDFS CLI is configured."""
    hdfs_bin = shutil.which("hdfs")
    return {
        "available": hdfs_bin is not None,
        "hdfs_binary": hdfs_bin,
        "active_storage": "Local Filesystem (Default)",
        "note": (
            "Hadoop HDFS CLI detected; local filesystem used by default for portability."
            if hdfs_bin
            else "Hadoop HDFS not installed; using local filesystem storage adapter."
        ),
    }


storage = StorageManager()
