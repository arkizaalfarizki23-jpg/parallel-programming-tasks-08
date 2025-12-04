import dask.dataframe as dd
import os

# Load data dengan kolom yang benar
df = dd.read_csv(
    "data/sales_messy.csv",
    names=["category", "sales"],
    header=None
)

print("===== Data Awal (Messy) =====")
print(df.compute())

# Clean data
df = df.dropna(subset=["category", "sales"])
df["sales"] = dd.to_numeric(df["sales"], errors="coerce")

print("\n===== Data Setelah Dibersihkan =====")
print(df.compute())

# GroupBy
result = df.groupby("category")["sales"].sum().compute()
print("\n===== Hasil GroupBy =====")
print(result)

# Buat folder output kalau belum ada
os.makedirs("output", exist_ok=True)

# Simpan hasil
result.to_csv("output/groupby_results.csv")

print("\nHasil disimpan ke folder output/")

