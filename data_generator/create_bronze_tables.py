
from pathlib import Path
import re

import pandas as pd

from ingestion.config_loader import load_all_configs
from ingestion.clickhouse_client import get_clickhouse_client


PROJECT_ROOT = Path(__file__).resolve().parents[1]
ORC_DIR = PROJECT_ROOT / "data" / "orc"


def validate_identifier(name):
    """Validate SQL database and table identifiers."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")


def get_clickhouse_type(dtype):
    """Convert Pandas data types into ClickHouse data types."""

    dtype = str(dtype).lower()

    if "int" in dtype:
        return "Int64"

    if "float" in dtype:
        return "Float64"

    if "bool" in dtype:
        return "UInt8"

    return "String"


def create_bronze_tables():

    client = get_clickhouse_client()
    configs = load_all_configs()

    created = 0
    skipped = 0

    for config in configs:

        table = config["target"]["table"]
        database = config["target"]["database"]
        primary_keys = config["ingestion"]["primary_key"]

        validate_identifier(table)
        validate_identifier(database)

        # Get the source filename without its extension
        source_file = Path(config["source"]["file"]).stem

        # Match the naming convention used by export_orc.py
        source_file = source_file.replace("northwind.", "", 1)
        orc_file = ORC_DIR / f"{source_file}.orc"

        if not orc_file.exists():
            raise FileNotFoundError(
                f"ORC file not found: {orc_file}"
            )

        # Read ORC schema
        df = pd.read_orc(orc_file)

        # Validate primary-key columns
        missing_keys = [
            key for key in primary_keys
            if key not in df.columns
        ]

        if missing_keys:
            raise ValueError(
                f"{table}: missing primary-key columns {missing_keys}"
            )

        # Check whether the target table already exists
        existing = client.query(
            """
            SELECT count()
            FROM system.tables
            WHERE database = %(database)s
              AND name = %(table)s
            """,
            parameters={
                "database": database,
                "table": table
            }
        ).result_rows[0][0]

        if existing:
            print(f"Already exists: {database}.{table}")
            skipped += 1
            continue

        # Generate ClickHouse column definitions
        column_definitions = []

        for column in df.columns:

            validate_identifier(column)

            ch_type = get_clickhouse_type(df[column].dtype)

            if column not in primary_keys:
                ch_type = f"Nullable({ch_type})"

            column_definitions.append(
                f"`{column}` {ch_type}"
            )

        columns_sql = ",\n    ".join(column_definitions)

        # Build sorting key, including composite keys
        order_by = ", ".join(
            f"`{key}`" for key in primary_keys
        )

        create_sql = f"""
        CREATE TABLE `{database}`.`{table}`
        (
            {columns_sql}
        )
        ENGINE = MergeTree
        ORDER BY ({order_by})
        """

        client.command(create_sql)

        print(
            f"Created: {database}.{table} | "
            f"Columns: {len(df.columns)} | "
            f"Source rows: {len(df)}"
        )

        created += 1

    print("\n========== SUMMARY ==========")
    print("Tables created:", created)
    print("Tables already existing:", skipped)
    print("Total configurations:", len(configs))


if __name__ == "__main__":
    create_bronze_tables()
