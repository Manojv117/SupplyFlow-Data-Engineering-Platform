
from pathlib import Path
import pandas as pd

ORC_DIR = Path("data/orc")

for file in sorted(ORC_DIR.glob("*.orc")):
    print("\n" + "=" * 60)
    print(f"TABLE: {file.stem}")
    print("=" * 60)

    df = pd.read_orc(file)

    print("Rows:", len(df))
    print("\nColumns and data types:")
    print(df.dtypes)

    print("\nSample:")
    print(df.head(2))
