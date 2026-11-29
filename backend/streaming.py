"""
Estate Intelligence - Near-Real-Time Spark RDD Micro-Batch Streaming Pipeline
Processes incoming property events (historical replay, synthetic generator, or manual submission)
through a bounded thread-safe queue and genuine Spark RDD micro-batches.
"""
import csv
import queue
import random
import threading
import time
import uuid
from collections import deque
from typing import Any, Deque, Dict, List, Optional

import config
from backend.clustering import clustering_service
from backend.preprocessing import clean_record
from backend.spark_engine import spark_engine
from backend.storage import storage


class MicroBatchStreamer:
    """Thread-safe near-real-time Spark RDD micro-batch event processor."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._state = "STOPPED"  # STOPPED | RUNNING | PAUSED
        self._source_mode = "historical_replay"  # historical_replay | synthetic
        self._batch_size = config.STREAM_DEFAULT_SPEED
        self._interval_sec = config.STREAM_DEFAULT_INTERVAL
        self._queue: queue.Queue = queue.Queue(maxsize=config.STREAM_QUEUE_MAXSIZE)
        self._worker_thread: Optional[threading.Thread] = None
        self._producer_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        # Deduplication set of seen event keys in this stream session
        self._seen_keys: set = set()
        self._replay_cursor = 0

        # Real execution metrics
        self.events_received = 0
        self.events_processed = 0
        self.events_rejected = 0
        self.duplicate_events = 0
        self.new_unique_records = 0
        self.micro_batches_processed = 0
        self.last_batch_latency_ms = 0.0
        self.throughput_eps = 0.0
        self.latest_timestamp: Optional[float] = None
        self.cluster_counts: Dict[str, int] = {}
        self.recent_events: Deque[Dict[str, Any]] = deque(maxlen=40)
        self.metrics_history: Deque[Dict[str, Any]] = deque(maxlen=config.STREAM_HISTORY_LIMIT)

    def start(self, source_mode: str = "historical_replay", speed: Optional[int] = None) -> Dict[str, Any]:
        with self._lock:
            if source_mode in {"historical_replay", "synthetic"}:
                self._source_mode = source_mode
            if speed is not None:
                self._batch_size = max(1, min(50, int(speed)))

            if self._state == "RUNNING":
                return self.get_status()

            if self._state == "PAUSED":
                self._state = "RUNNING"
                return self.get_status()

            self._stop_event.clear()
            self._state = "RUNNING"

            self._producer_thread = threading.Thread(
                target=self._producer_loop, name="StreamProducer", daemon=True
            )
            self._worker_thread = threading.Thread(
                target=self._microbatch_worker_loop, name="SparkMicroBatchWorker", daemon=True
            )
            self._producer_thread.start()
            self._worker_thread.start()
            return self.get_status()

    def pause(self) -> Dict[str, Any]:
        with self._lock:
            if self._state == "RUNNING":
                self._state = "PAUSED"
            return self.get_status()

    def resume(self) -> Dict[str, Any]:
        with self._lock:
            if self._state == "PAUSED":
                self._state = "RUNNING"
            return self.get_status()

    def stop(self) -> Dict[str, Any]:
        with self._lock:
            self._state = "STOPPED"
            self._stop_event.set()
        if self._producer_thread and self._producer_thread.is_alive():
            self._producer_thread.join(timeout=2.0)
        if self._worker_thread and self._worker_thread.is_alive():
            self._worker_thread.join(timeout=3.0)
        return self.get_status()

    def reset(self) -> Dict[str, Any]:
        self.stop()
        with self._lock:
            while not self._queue.empty():
                try:
                    self._queue.get_nowait()
                except queue.Empty:
                    break
            self._seen_keys.clear()
            self._replay_cursor = 0
            self.events_received = 0
            self.events_processed = 0
            self.events_rejected = 0
            self.duplicate_events = 0
            self.new_unique_records = 0
            self.micro_batches_processed = 0
            self.last_batch_latency_ms = 0.0
            self.throughput_eps = 0.0
            self.latest_timestamp = None
            self.cluster_counts.clear()
            self.recent_events.clear()
            self.metrics_history.clear()
        storage.clear_stream_events()
        return self.get_status()

    def set_speed(self, speed: int, interval_sec: Optional[float] = None) -> Dict[str, Any]:
        with self._lock:
            self._batch_size = max(1, min(50, int(speed)))
            if interval_sec is not None:
                self._interval_sec = max(0.5, min(5.0, float(interval_sec)))
            return self.get_status()

    def submit_manual_event(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Submit a manual property event into the micro-batch queue."""
        event = {
            "event_id": f"MAN-{uuid.uuid4().hex[:8].upper()}",
            "source": "Manual Submission",
            "raw": {
                "Title": payload.get("title") or f"{payload.get('bhk', 2)} BHK Flat in {payload.get('city', 'thane')}",
                "location": payload.get("city", ""),
                "Amount(in rupees)": str(payload.get("total_price_rupees", "")),
                "Carpet Area": f"{payload.get('area_sqft', '')} sqft" if payload.get("area_sqft") else "",
                "Bathroom": str(payload.get("bathrooms", "")),
                "Furnishing": payload.get("furnishing", "Semi-Furnished"),
                "Transaction": payload.get("transaction", "Resale"),
                "Status": payload.get("status", "Ready to Move"),
            },
        }
        try:
            self._queue.put(event, timeout=1.0)
            with self._lock:
                self.events_received += 1
        except queue.Full:
            raise RuntimeError("Event queue is full (backpressure limit reached).")

        # If stream is stopped, process this single micro-batch immediately so manual submit always responds
        if self._state != "RUNNING":
            self._process_microbatch([self._queue.get_nowait()])

        return {"accepted_to_queue": True, "event_id": event["event_id"], "status": self.get_status()}

    def _generate_synthetic_event(self) -> Dict[str, Any]:
        cities = ["thane", "bangalore", "new-delhi", "hyderabad", "chennai", "pune", "kolkata", "gurgaon", "ahmedabad"]
        city = random.choice(cities)
        bhk = random.choice([1, 2, 2, 3, 3, 4])
        area = random.randint(480, 2800)
        ppsf = random.randint(4200, 22000)
        total_rs = area * ppsf
        # Inject occasional invalid/duplicate events (~8%) to demonstrate validation & dedup
        roll = random.random()
        if roll < 0.04:
            amt = "-500"  # invalid price
        elif roll < 0.08 and self.recent_events:
            prev = random.choice(list(self.recent_events))
            return {
                "event_id": f"SYN-DUP-{uuid.uuid4().hex[:6].upper()}",
                "source": "Synthetic Generator (Labeled)",
                "raw": {
                    "Title": prev["title"],
                    "location": prev["city"],
                    "Amount(in rupees)": str(prev["total_price_rupees"]),
                    "Carpet Area": f"{prev.get('area_sqft', '')} sqft",
                    "Bathroom": str(prev.get("bathrooms", "")),
                },
            }
        else:
            amt = f"{total_rs / 1e7:.2f} Cr" if total_rs >= 1e7 else f"{total_rs / 1e5:.1f} Lac"

        return {
            "event_id": f"SYN-{uuid.uuid4().hex[:8].upper()}",
            "source": "Synthetic Generator (Labeled)",
            "raw": {
                "Title": f"{bhk} BHK Flat for sale in {city.replace('-', ' ').title()}",
                "location": city,
                "Amount(in rupees)": amt,
                "Price (in rupees)": str(ppsf),
                "Carpet Area": f"{area} sqft",
                "Bathroom": str(max(1, bhk)),
                "Furnishing": random.choice(["Unfurnished", "Semi-Furnished", "Furnished"]),
                "Transaction": random.choice(["Resale", "New Property"]),
                "Status": "Ready to Move",
            },
        }

    def _producer_loop(self) -> None:
        """Produces events from historical replay or synthetic generator into bounded queue."""
        replay_rows: List[Dict[str, str]] = []
        if self._source_mode == "historical_replay":
            src_path = config.DEFAULT_RAW_DATASET if config.DEFAULT_RAW_DATASET.exists() else config.SAMPLE_DATASET
            if src_path.exists():
                with open(src_path, "r", encoding="utf-8", errors="replace", newline="") as f:
                    reader = csv.DictReader(f)
                    for idx, row in enumerate(reader):
                        if idx >= 5000:
                            break
                        replay_rows.append(row)

        while not self._stop_event.is_set():
            if self._state != "RUNNING":
                time.sleep(0.25)
                continue

            with self._lock:
                batch_n = self._batch_size
                mode = self._source_mode
                interval = self._interval_sec

            for _ in range(batch_n):
                if self._stop_event.is_set() or self._state != "RUNNING":
                    break
                if mode == "historical_replay" and replay_rows:
                    row = replay_rows[self._replay_cursor % len(replay_rows)]
                    self._replay_cursor += 1
                    ev = {
                        "event_id": f"REP-{self._replay_cursor:06d}",
                        "source": "Historical Dataset Replay",
                        "raw": row,
                    }
                else:
                    ev = self._generate_synthetic_event()

                try:
                    self._queue.put(ev, timeout=0.5)
                    with self._lock:
                        self.events_received += 1
                except queue.Full:
                    break

            time.sleep(interval)

    def _microbatch_worker_loop(self) -> None:
        """Drains queue into Spark RDD micro-batches and processes them."""
        while not self._stop_event.is_set():
            if self._state != "RUNNING":
                time.sleep(0.25)
                continue

            batch: List[Dict[str, Any]] = []
            with self._lock:
                max_take = self._batch_size
            for _ in range(max_take):
                try:
                    batch.append(self._queue.get_nowait())
                except queue.Empty:
                    break

            if batch:
                try:
                    self._process_microbatch(batch)
                except Exception:
                    pass
            time.sleep(0.5)

    def _process_microbatch(self, batch: List[Dict[str, Any]]) -> None:
        """
        Genuine Spark RDD micro-batch processing:
        1. Parallelize batch into Spark RDD
        2. Validate & clean records via RDD map()
        3. Filter valid vs rejected
        4. Deduplicate & classify using stored K-Means centroids
        5. Distributed reduceByKey() cluster aggregation
        """
        t0 = time.perf_counter()
        sc = spark_engine.sc

        batch_rdd = sc.parallelize(batch, min(4, max(1, len(batch))))

        def _validate_map(ev):
            ok, cleaned, reason = clean_record(ev["raw"])
            return (ev["event_id"], ev["source"], ok, cleaned, reason)

        validated = batch_rdd.map(_validate_map).collect()

        accepted_records = []
        rejected_count = 0
        dup_count = 0

        for ev_id, source, ok, cleaned, reason in validated:
            if not ok or cleaned is None:
                rejected_count += 1
                continue
            dedup_key = (
                cleaned["city"],
                cleaned["title"].lower(),
                cleaned["total_price_rupees"],
                cleaned.get("area_sqft"),
            )
            if dedup_key in self._seen_keys:
                dup_count += 1
                continue
            self._seen_keys.add(dedup_key)

            # Classify via trained K-Means model if available
            if clustering_service.model_meta:
                pred = clustering_service.predict_property(cleaned)
                cleaned["cluster_id"] = pred["cluster_id"]
                cleaned["cluster_label"] = pred["cluster_label"]
            else:
                cleaned["cluster_id"] = -1
                cleaned["cluster_label"] = "Unassigned"

            cleaned["event_id"] = ev_id
            cleaned["source"] = source
            cleaned["processed_at"] = time.time()
            accepted_records.append(cleaned)

        # Distributed aggregation on accepted micro-batch via RDD reduceByKey
        if accepted_records:
            acc_rdd = sc.parallelize(accepted_records, min(2, len(accepted_records)))
            batch_cluster_counts = (
                acc_rdd.map(lambda r: (r["cluster_label"], 1))
                .reduceByKey(lambda a, b: a + b)
                .collect()
            )
        else:
            batch_cluster_counts = []

        latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        throughput = round(len(batch) / max(0.001, latency_ms / 1000.0), 2)
        now_ts = time.time()

        with self._lock:
            self.micro_batches_processed += 1
            self.events_processed += len(accepted_records)
            self.events_rejected += rejected_count
            self.duplicate_events += dup_count
            if self._source_mode != "historical_replay":
                self.new_unique_records += len(accepted_records)
            self.last_batch_latency_ms = latency_ms
            self.throughput_eps = throughput
            self.latest_timestamp = now_ts

            for lbl, cnt in batch_cluster_counts:
                self.cluster_counts[lbl] = self.cluster_counts.get(lbl, 0) + int(cnt)

            for rec in accepted_records:
                self.recent_events.appendleft(rec)

            self.metrics_history.append({
                "timestamp": now_ts,
                "batch_num": self.micro_batches_processed,
                "latency_ms": latency_ms,
                "throughput_eps": throughput,
                "accepted": len(accepted_records),
                "rejected": rejected_count,
                "duplicates": dup_count,
            })

        storage.log_stream_events(accepted_records)

    def get_status(self) -> Dict[str, Any]:
        return {
            "state": self._state,
            "source_mode": self._source_mode,
            "source_label": (
                "Historical Dataset Replay (Non-Live)"
                if self._source_mode == "historical_replay"
                else "Synthetic Property Event Generator (Labeled)"
            ),
            "speed_events_per_batch": self._batch_size,
            "interval_sec": self._interval_sec,
            "queue_size": self._queue.qsize(),
            "queue_maxsize": config.STREAM_QUEUE_MAXSIZE,
            "events_received": self.events_received,
            "events_processed": self.events_processed,
            "events_rejected": self.events_rejected,
            "duplicate_events": self.duplicate_events,
            "new_unique_records": self.new_unique_records,
            "micro_batches_processed": self.micro_batches_processed,
            "last_batch_latency_ms": self.last_batch_latency_ms,
            "throughput_eps": self.throughput_eps,
            "latest_timestamp": self.latest_timestamp,
            "cluster_counts": dict(self.cluster_counts),
            "recent_events": list(self.recent_events)[:20],
            "metrics_history": list(self.metrics_history),
        }


streamer = MicroBatchStreamer()
