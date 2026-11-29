import pandas as pd
from pyspark.sql import SparkSession

print("\n======================================")
print("       ESTATE INTELLIGENCE")
print("       SPARK RDD ENGINE")
print("======================================")

# 1. Start Spark
spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("EstateIntelligence")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("ERROR")

print("\nSpark Version:", spark.version)

# 2. Load cleaned dataset
df = pd.read_csv("data/processed/cleaned_properties.csv")

print("\nTotal records loaded:", len(df))

# 3. Convert records into Spark RDD
records = df.to_dict(orient="records")

property_rdd = sc.parallelize(records, 8)

property_rdd.cache()

print("\n========== RDD INFORMATION ==========")

print("Total RDD records:", property_rdd.count())

print("Number of partitions:", property_rdd.getNumPartitions())

# 4. Location-wise property count
location_counts = (
    property_rdd
    .map(lambda row: (row["location"], 1))
    .reduceByKey(lambda a, b: a + b)
    .sortBy(lambda x: x[1], ascending=False)
)

print("\n========== TOP 15 LOCATIONS ==========")

for location, count in location_counts.take(15):
    print(location, ":", count)

# 5. Average property price by location
location_prices = (
    property_rdd
    .map(
        lambda row: (
            row["location"],
            (float(row["Total_Price_Rupees"]), 1)
        )
    )
    .reduceByKey(
        lambda a, b: (a[0] + b[0], a[1] + b[1])
    )
    .mapValues(lambda x: x[0] / x[1])
    .sortBy(lambda x: x[1], ascending=False)
)

print("\n========== TOP 10 EXPENSIVE LOCATIONS ==========")

for location, average in location_prices.take(10):
    print(location, ":", round(average, 2))

# 6. Price statistics
prices = property_rdd.map(
    lambda row: float(row["Total_Price_Rupees"])
)

print("\n========== PRICE STATISTICS ==========")

print("Minimum price:", round(prices.min(), 2))
print("Maximum price:", round(prices.max(), 2))
print("Average price:", round(prices.mean(), 2))

# 7. Show completion
print("\n======================================")
print("       SPARK PROCESSING COMPLETE")
print("======================================")

property_rdd.unpersist()

spark.stop()