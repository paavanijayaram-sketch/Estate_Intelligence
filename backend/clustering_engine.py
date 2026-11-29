import os
import math
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.mllib.clustering import KMeans
from pyspark.mllib.linalg import Vectors

print("\n==========================================")
print("          ESTATE INTELLIGENCE")
print("          K-MEANS CLUSTERING ENGINE")
print("==========================================")

# Start Spark
spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("EstateIntelligenceKMeans")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("\nSpark Version:", spark.version)

# Load cleaned dataset
df = pd.read_csv("data/processed/cleaned_properties.csv")

print("Total properties loaded:", len(df))

# Keep valid property prices
df = df[
    df["Total_Price_Rupees"].notna()
    & (df["Total_Price_Rupees"] > 0)
].copy()

# Calculate the 99.5th percentile to limit extreme outliers
price_cap = df["Total_Price_Rupees"].quantile(0.995)

print("\n========== OUTLIER ANALYSIS ==========")
print("99.5th percentile price:", round(price_cap, 2))
print("Maximum original price:", round(df["Total_Price_Rupees"].max(), 2))

# Cap extreme values for model training.
# Original prices remain unchanged in the exported dataset.
df["Model_Price"] = df["Total_Price_Rupees"].clip(upper=price_cap)

# Log transformation reduces price skewness
df["Log_Price"] = df["Model_Price"].apply(math.log1p)

# Create RDD of numeric vectors
price_rdd = sc.parallelize(
    df["Log_Price"].tolist(),
    8
).map(lambda price: Vectors.dense([price]))

price_rdd.cache()

print("\n========== RDD INFORMATION ==========")
print("RDD records:", price_rdd.count())
print("RDD partitions:", price_rdd.getNumPartitions())

# Train actual Spark MLlib K-Means
print("\nTraining K-Means model...")

model = KMeans.train(
    price_rdd,
    k=3,
    maxIterations=50,
    initializationMode="k-means||",
    seed=42
)

print("K-Means training completed!")

# Obtain predictions
predictions = model.predict(price_rdd).collect()

# Sort clusters by their price centers
cluster_centers = []

for cluster_id, center in enumerate(model.clusterCenters):
    average_price = math.expm1(float(center[0]))
    cluster_centers.append((cluster_id, average_price))

cluster_centers.sort(key=lambda x: x[1])

labels = {
    cluster_centers[0][0]: "Affordable",
    cluster_centers[1][0]: "Mid-Range",
    cluster_centers[2][0]: "Premium"
}

# Attach results to dataset
df["Cluster"] = predictions
df["Cluster_Label"] = df["Cluster"].map(labels)

# Display cluster results
print("\n========== CLUSTER ANALYSIS RESULTS ==========")

for cluster_id, average_price in cluster_centers:
    label = labels[cluster_id]

    cluster_data = df[df["Cluster"] == cluster_id]

    print("\nCluster:", label)
    print("Properties:", len(cluster_data))
    print("Average original price:",
          round(cluster_data["Total_Price_Rupees"].mean(), 2))
    print("Model centre price:",
          round(average_price, 2))

# Save results
os.makedirs("output", exist_ok=True)

output_path = "output/clustered_properties.csv"

df.drop(columns=["Model_Price", "Log_Price"]).to_csv(
    output_path,
    index=False
)

print("\nResults saved to:", output_path)

print("\n==========================================")
print("       K-MEANS PROCESSING COMPLETED")
print("==========================================")

price_rdd.unpersist()
spark.stop()