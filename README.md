# ESTATE INTELLIGENCE

**Official Academic Title:** Spark RDD-Based Clustering Analysis System for Real Estate  
**Tagline:** *Transforming Massive Property Data into Actionable Market Intelligence.*

An engineering Big Data Technology (BDT) mini-project built around **Apache Spark Resilient Distributed Datasets (RDDs)**, **Spark MLlib K-Means clustering**, **near-real-time Spark RDD micro-batch streaming**, and an interactive **Plotly + Flask** financial analytics dashboard.

---

## 1. Problem Statement & Objectives

Real estate portals generate hundreds of thousands of unstructured property listings with inconsistent price formats (`42 Lac`, `1.40 Cr`), mixed area units (`sqft`, `sqyrd`, `sqm`), missing attributes, and duplicate entries. Traditional single-threaded scripts struggle to clean, segment, and serve analytics interactively at scale.

**Objectives:**
- Ingest, validate, clean, and deduplicate 187,000+ Indian real estate records using **Apache Spark RDDs** (`sc.textFile`, `mapPartitions`, `filter`, `reduceByKey`, `aggregateByKey`, `repartition`, `cache`).
- Perform **RDD-based K-Means clustering** (`pyspark.mllib.clustering.KMeans`) on normalized multi-feature property vectors with dynamic `K` selection, Elbow analysis, Silhouette scoring, and What-If segment classification.
- Process incoming property events (historical replay, synthetic generator, or manual submission) via a **near-real-time Spark RDD micro-batch pipeline**.
- Benchmark **Python sequential execution vs. Spark RDD uncached & cached execution** in an interactive Performance Lab.
- Deliver a responsive, offline-capable dark-mode analytics dashboard with 6 consolidated modules and Excel/CSV reporting.

---

## 2. System Architecture

```
Historical Dataset (house_price_india.csv) / Incoming Events
        │
        ▼
[Data Ingestion & Schema Validation]  (sc.textFile + mapPartitions csv.reader)
        │
        ▼
[Local Storage / Optional HDFS Check] (pathlib cross-platform adapter)
        │
        ▼
[Apache Spark RDD Cleaning Engine]    (Indian price/area standardization, reduceByKey dedup)
        │
        ▼
[Feature Extraction & Z-Score Norm]   (distributed aggregate mean/std + broadcast vars)
        │
        ▼
[Spark MLlib K-Means Clustering]      (k-means||, price-ordered labels, WSSSE, Silhouette)
        │
        ├──► [Distributed Market Analytics] (aggregateByKey city/type/BHK stats + Insights)
        ├──► [Micro-Batch Stream Worker]    (bounded queue + Spark RDD micro-batches)
        └──► [SQLite Metadata & Summaries]  (lightweight persistence)
        │
        ▼
[Modular Flask REST APIs] ──► [Interactive 6-Module Dashboard (Plotly.js)]
```

---

## 3. Six Consolidated Modules

1. **Command Center:** Real-time Spark RDD KPIs, top cities comparison, cluster population donut, property type mix, deterministic market insights, and Spark engine status.
2. **Clustering Intelligence:** Interactive cluster scatter plot with centroids, dynamic `K` retraining (`K=2..7`), Elbow curve (`WSSSE vs K`), Silhouette score, and **What-If Property Segment Analyzer**.
3. **Live Market Pulse:** Near-real-time Spark RDD micro-batch streaming with Start/Pause/Resume/Stop/Reset, speed control, manual event submission, throughput/latency charts, and duplicate/rejection tracking.
4. **Market Explorer:** City-level India market map (clearly labeled as city-center coordinates), city price/sqft rankings, price histogram, BHK comparison, and server-side paginated property search with relative affordability comparison.
5. **Big Data Performance Lab:** Spark runtime metadata, Spark Web UI link, actual RDD lineage (`toDebugString()`), and live Python Sequential vs. Spark Uncached/Cached benchmarks across 1k–100k records and 2–16 partitions.
6. **Data Management & Reports:** CSV upload & validation, raw dataset preview, missing-value profile, cleaning quality report, and bounded Excel (`.xlsx`) & CSV report downloads.

---

## 4. Technology Stack

- **Big Data Engine:** Apache Spark 3.5.3 (`pyspark.rdd`, `pyspark.mllib.clustering.KMeans`)
- **Language & Runtime:** Python 3.11 + OpenJDK 21 (or Java 17)
- **Backend:** Flask 3.x (modular Blueprints, `use_reloader=False` for single SparkContext)
- **Numerical & Reporting:** NumPy, OpenPyXL, Pandas (supporting only), SQLite3
- **Frontend:** HTML5, CSS3, Vanilla JavaScript, local Plotly.js (offline-ready)

---

## 5. Installation & Setup

### Prerequisites
- **Python 3.11**
- **Java 17 or Java 21** (`JAVA_HOME` configured; auto-detected on standard Linux paths)
- **Git LFS** (for `data/house_price_india.csv`)

### Setup Commands
```bash
# 1. Pull LFS datasets if needed
git lfs pull

# 2. Create Python 3.11 virtual environment
python3.11 -m venv .venv

# On Linux/macOS:
source .venv/bin/activate
# On Windows (PowerShell):
# .venv\Scripts\Activate.ps1

# 3. Install dependencies
pip install --upgrade pip
pip install -r requirements.txt
```

### Run the Application
```bash
python app.py
```
Then open `http://127.0.0.1:5000` in your browser.  
*(Note: On first startup, Spark initializes and processes the 187,531-row dataset in the background; the dashboard automatically polls and refreshes as soon as the pipeline is `READY`.)*

### Run Automated Tests
```bash
python -m pytest -v tests/test_pipeline.py
```

---

## 6. Known Limitations & Honest Scope

- **Local Parallel Mode:** By default, Spark runs in `local[*]` mode (multi-core single-JVM parallelism on one machine), not a multi-node physical cluster.
- **Storage & Messaging:** Uses local filesystem + SQLite + a thread-safe bounded `queue.Queue` for micro-batching. Hadoop HDFS is detected optionally; Apache Kafka is intentionally omitted to keep the mini-project portable without external broker setup.
- **City-Level Map:** The raw dataset provides city names (`location`), not property-level GPS coordinates; therefore, the Market Explorer map plots city-level aggregates.
- **Descriptive Clustering:** K-Means segments properties by current listing characteristics (`log(price)`, `log(area)`, `log(price/sqft)`, `BHK`, `bathrooms`) and does not predict future property prices.
