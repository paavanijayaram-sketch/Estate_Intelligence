"""
Estate Intelligence - Central Configuration
Uses pathlib for cross-platform (Windows & Linux) compatibility.
"""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

# Data directories
DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
SAMPLE_DATA_DIR = DATA_DIR / "sample"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
UPLOADS_DIR = DATA_DIR / "uploads"
OUTPUT_DIR = BASE_DIR / "output"
REPORTS_DIR = BASE_DIR / "reports"

# Ensure runtime directories exist
for _dir in [
    RAW_DATA_DIR,
    SAMPLE_DATA_DIR,
    PROCESSED_DATA_DIR,
    UPLOADS_DIR,
    OUTPUT_DIR,
    REPORTS_DIR,
]:
    _dir.mkdir(parents=True, exist_ok=True)

# Default dataset paths (preserve original house_price_india.csv in data/)
DEFAULT_RAW_DATASET = DATA_DIR / "house_price_india.csv"
SAMPLE_DATASET = SAMPLE_DATA_DIR / "sample_properties.csv"
CLEANED_DATASET = PROCESSED_DATA_DIR / "cleaned_properties.csv"
CLUSTERED_DATASET = OUTPUT_DIR / "clustered_properties.csv"
SQLITE_DB_PATH = OUTPUT_DIR / "estate_intelligence.db"
MODEL_METADATA_PATH = OUTPUT_DIR / "kmeans_model_meta.json"

# Spark configuration
SPARK_APP_NAME = "EstateIntelligence"
SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "2g")
SPARK_DEFAULT_PARTITIONS = int(os.environ.get("SPARK_PARTITIONS", "8"))
SPARK_UI_PORT = int(os.environ.get("SPARK_UI_PORT", "4040"))

# Java home auto-detection for Linux/Windows if not already set
if "JAVA_HOME" not in os.environ:
    for candidate in [
        "/usr/lib/jvm/java-21-openjdk-amd64",
        "/usr/lib/jvm/java-17-openjdk-amd64",
        "/usr/lib/jvm/default-java",
    ]:
        if Path(candidate).exists():
            os.environ["JAVA_HOME"] = candidate
            break

# Clustering defaults
DEFAULT_K = 3
MIN_K = 2
MAX_K = 7
KMEANS_MAX_ITERATIONS = 50
KMEANS_SEED = 42
SCATTER_SAMPLE_SIZE = 1500
SILHOUETTE_SAMPLE_SIZE = 1500

# Streaming defaults
STREAM_QUEUE_MAXSIZE = 5000
STREAM_DEFAULT_SPEED = 5  # events per batch
STREAM_DEFAULT_INTERVAL = 1.5  # seconds
STREAM_HISTORY_LIMIT = 60

# Upload & Export limits
MAX_UPLOAD_SIZE_MB = 150
EXCEL_MAX_SAMPLE_ROWS = 5000
MIN_COMPARABLES_FOR_AFFORDABILITY = 10
