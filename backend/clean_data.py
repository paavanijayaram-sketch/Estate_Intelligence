import pandas as pd
import re
import os

print("\n========== ESTATE INTELLIGENCE ==========")
print("BIG DATA CLEANING ENGINE STARTED")

# Load original dataset
df = pd.read_csv("data/house_price_india.csv")

print("\nOriginal records:", len(df))

# Convert Indian price formats into rupees
def convert_amount(value):

    if pd.isna(value):
        return None

    value = str(value).lower().replace(",", "").strip()

    match = re.search(r"(\d+(?:\.\d+)?)", value)

    if not match:
        return None

    number = float(match.group(1))

    if "cr" in value:
        return number * 10000000

    if "lac" in value or "lakh" in value:
        return number * 100000

    return number


# Create numeric total price
df["Total_Price_Rupees"] = df["Amount(in rupees)"].apply(
    convert_amount
)

# Convert carpet area into numeric values
def convert_area(value):

    if pd.isna(value):
        return None

    match = re.search(r"(\d+(?:\.\d+)?)", str(value))

    if match:
        return float(match.group(1))

    return None


df["Carpet_Area_Sqft"] = df["Carpet Area"].apply(
    convert_area
)

# Remove completely empty columns
df = df.drop(
    columns=["Dimensions", "Plot Area"],
    errors="ignore"
)

# Remove columns with excessive missing values
df = df.drop(
    columns=["Society"],
    errors="ignore"
)

# Remove records without essential information
df = df.dropna(
    subset=[
        "Total_Price_Rupees",
        "location"
    ]
)

# Remove invalid prices
df = df[df["Total_Price_Rupees"] > 0]

# Remove duplicate records
df = df.drop_duplicates()

# Clean location names
df["location"] = (
    df["location"]
    .astype(str)
    .str.strip()
    .str.lower()
)

# Save cleaned dataset
os.makedirs("data/processed", exist_ok=True)

output_path = "data/processed/cleaned_properties.csv"

df.to_csv(output_path, index=False)

# Display results
print("\n========== CLEANING RESULTS ==========")

print("Original records:", 187531)

print("Cleaned records:", len(df))

print("Removed records:", 187531 - len(df))

print(
    "Unique locations:",
    df["location"].nunique()
)

print(
    "Average property price:",
    round(df["Total_Price_Rupees"].mean(), 2)
)

print(
    "Median property price:",
    round(df["Total_Price_Rupees"].median(), 2)
)

print("\nCleaned dataset saved to:", output_path)

print("\n========== CLEANING COMPLETED ==========")