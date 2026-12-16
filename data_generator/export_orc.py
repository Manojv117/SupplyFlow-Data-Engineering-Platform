
from pathlib import Path
import pandas as pd

SOURCE_DIR = Path("data/raw/northwind")
OUTPUT_DIR = Path("data/orc")

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

csv_files = list(SOURCE_DIR.glob("*.csv"))

for csv_file in csv_files:

    # Read original CSV
    df = pd.read_csv(csv_file, encoding="utf-8-sig")

    # Create ORC filename
    table_name = csv_file.stem.replace("northwind.", "")
    output_file = OUTPUT_DIR / f"{table_name}.orc"

    # Export to ORC
    df.to_orc(output_file, index=False)

    print(
        f"Exported {table_name}: "
        f"{len(df)} rows -> {output_file}"
    )

print("\nORC conversion completed!")
