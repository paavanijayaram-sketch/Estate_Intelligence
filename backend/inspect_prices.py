import pandas as pd

df = pd.read_csv("data/house_price_india.csv")

print("\n========== MISSING DATA ANALYSIS ==========")

print("Total records:", len(df))

print("\nMissing values:")

print(df.isnull().sum())

print("\nMissing percentage:")

print((df.isnull().mean() * 100).round(2))

print("\nCompletely empty columns:")

print(df.columns[df.isnull().all()].tolist())

print("\n========== ANALYSIS COMPLETE ==========")