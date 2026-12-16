
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw/northwind")

csv_files = sorted(DATA_DIR.glob("*.csv"))

print(f"Total source tables: {len(csv_files)}")

for file in csv_files:
    print("\n" + "=" * 65)
    print(f"TABLE: {file.name}")
    print("=" * 65)

    df = pd.read_csv(file, encoding="utf-8-sig", low_memory=False)

    print(f"Rows: {df.shape[0]}")
    print(f"Columns: {df.shape[1]}")

    print("\nColumn names:")
    print(df.columns.tolist())

    print("\nData types:")
    print(df.dtypes)

    print("\nMissing values:")
    print(df.isnull().sum())

    print("\nSample records:")
    print(df.head(2).to_string(max_cols=8, max_colwidth=35))
