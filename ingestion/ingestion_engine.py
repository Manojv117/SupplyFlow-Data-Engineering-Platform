
from ingestion.config_loader import load_all_configs
from ingestion.clickhouse_client import get_clickhouse_client

from io import BytesIO
from pathlib import Path
import re

import pandas as pd
from minio import Minio


# ==========================================
# MINIO CONNECTION
# ==========================================

minio_client = Minio(
    "localhost:9000",
    access_key="supplyadmin",
    secret_key="supplyflow_local_2026",
    secure=False
)

BUCKET = "supplyflow"


# ==========================================
# VALIDATE SQL IDENTIFIERS
# ==========================================

def validate_identifier(value):

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid SQL identifier: {value}")


# ==========================================
# GENERATE MINIO OBJECT PATH
# ==========================================

def get_object_path(source_file):

    source_name = Path(source_file).stem

    # Remove Northwind prefix
    source_name = source_name.replace("northwind.", "", 1)

    # Match the naming convention used during ORC upload
    object_name = source_name.lower().replace(" ", "_")

    return f"bronze/{object_name}/data.orc"


# ==========================================
# READ ORC FROM MINIO
# ==========================================

def read_orc_from_minio(object_name):

    print(f"Reading MinIO object: {object_name}")

    response = minio_client.get_object(
        BUCKET,
        object_name
    )

    try:
        file_bytes = response.read()
        df = pd.read_orc(BytesIO(file_bytes))
        return df

    finally:
        response.close()
        response.release_conn()


# ==========================================
# SOURCE DATA VALIDATION
# ==========================================

def validate_source_data(df, primary_key):

    missing_keys = [
        key for key in primary_key
        if key not in df.columns
    ]

    if missing_keys:
        raise ValueError(
            f"Missing primary-key columns: {missing_keys}"
        )

    if df[primary_key].isnull().any().any():
        raise ValueError("Primary key contains NULL values.")

    if df.duplicated(subset=primary_key).any():
        raise ValueError("Duplicate primary-key records found.")

    print("Source validation successful!")
    print("Source records:", len(df))


# ==========================================
# CLICKHOUSE STAGING + ATOMIC EXCHANGE
# ==========================================

def load_to_clickhouse(df, database, table, primary_key):

    validate_identifier(database)
    validate_identifier(table)

    for key in primary_key:
        validate_identifier(key)

    staging_table = f"{table}__staging"

    client = get_clickhouse_client()

    # 1. Verify target table exists
    tables = client.query(
        """
        SELECT name
        FROM system.tables
        WHERE database = %(database)s
          AND name = %(table)s
        """,
        parameters={
            "database": database,
            "table": table
        }
    ).result_rows

    if not tables:
        raise ValueError(
            f"Target table {database}.{table} does not exist."
        )

    # 2. Validate incoming source data
    validate_source_data(df, primary_key)

    # 3. Get target schema
    result = client.query(
        f"DESCRIBE TABLE `{database}`.`{table}`"
    )

    target_columns = [
        row[0] for row in result.result_rows
    ]

    missing_columns = [
        column for column in target_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Source is missing target columns: {missing_columns}"
        )

    # Keep only target columns in the correct order
    df = df[target_columns].copy()

    # 4. Create staging table with the same schema
    client.command(
        f"""
        CREATE TABLE IF NOT EXISTS
        `{database}`.`{staging_table}`
        AS `{database}`.`{table}`
        """
    )

    # 5. Clear staging table from previous runs
    client.command(
        f"TRUNCATE TABLE `{database}`.`{staging_table}`"
    )

    # 6. Insert new data
    client.insert_df(
        f"{database}.{staging_table}",
        df
    )

    # 7. Validate staging row count
    staging_count = client.query(
        f"""
        SELECT count()
        FROM `{database}`.`{staging_table}`
        """
    ).result_rows[0][0]

    if staging_count != len(df):
        raise ValueError(
            f"Staging count mismatch. "
            f"Expected {len(df)}, found {staging_count}"
        )

    # 8. Validate primary-key uniqueness
    if len(primary_key) == 1:
        key_expression = f"`{primary_key[0]}`"
    else:
        key_expression = "tuple(" + ", ".join(
            f"`{key}`" for key in primary_key
        ) + ")"

    key_counts = client.query(
        f"""
        SELECT
            count(),
            uniqExact({key_expression})
        FROM `{database}`.`{staging_table}`
        """
    ).result_rows[0]

    if key_counts[0] != key_counts[1]:
        raise ValueError(
            "Duplicate primary keys found in staging table."
        )

    print("Staging validation successful!")
    print("Staging records:", staging_count)

    # 9. Atomically exchange tables
    client.command(
        f"""
        EXCHANGE TABLES
        `{database}`.`{table}`
        AND
        `{database}`.`{staging_table}`
        """
    )

    # 10. Verify production table
    production_count = client.query(
        f"""
        SELECT count()
        FROM `{database}`.`{table}`
        """
    ).result_rows[0][0]

    if production_count != len(df):

        # Restore the previous production table
        client.command(
            f"""
            EXCHANGE TABLES
            `{database}`.`{table}`
            AND
            `{database}`.`{staging_table}`
            """
        )

        raise RuntimeError(
            "Production verification failed. "
            "Previous table restored."
        )

    # 11. Drop old production table
    client.command(
        f"""
        DROP TABLE `{database}`.`{staging_table}`
        """
    )

    print("\nFull refresh completed successfully!")
    print(f"Production table: {database}.{table}")
    print(f"Final records: {production_count}")


# ==========================================
# PROCESS ONE TABLE USING YAML CONFIG
# ==========================================

def process_table(config):

    table = config["target"]["table"]
    database = config["target"]["database"]
    primary_key = config["ingestion"]["primary_key"]
    mode = config["ingestion"]["mode"]

    print("\n" + "=" * 55)
    print(f"PROCESSING TABLE: {table}")
    print("=" * 55)

    # Get source object path from YAML filename
    source_file = config["source"]["file"]

    object_name = get_object_path(source_file)

    # Read source data
    df = read_orc_from_minio(object_name)

    print("Records read:", len(df))

    # Validate ingestion mode
    if mode != "full_refresh":
        raise ValueError(
            f"Unsupported ingestion mode: {mode}"
        )

    # Load into ClickHouse
    load_to_clickhouse(
        df=df,
        database=database,
        table=table,
        primary_key=primary_key
    )


# ==========================================
# MAIN INGESTION PIPELINE
# ==========================================

def main():

    configs = load_all_configs()

    successful_tables = []
    failed_tables = []

    print("\n======================================")
    print("SUPPLYFLOW - BRONZE INGESTION PIPELINE")
    print("======================================")

    print("Total tables configured:", len(configs))

    for config in configs:

        table = config["table_name"]

        try:

            process_table(config)

            successful_tables.append(table)

        except Exception as error:

            print(f"\nFAILED: {table}")
            print("Reason:", str(error))

            failed_tables.append({
                "table": table,
                "error": str(error)
            })

            # Continue with remaining tables
            continue

    # ======================================
    # FINAL INGESTION REPORT
    # ======================================

    print("\n======================================")
    print("INGESTION SUMMARY")
    print("======================================")

    print("Total tables:", len(configs))
    print("Successful:", len(successful_tables))
    print("Failed:", len(failed_tables))

    print("\nSuccessful tables:")

    for table in successful_tables:
        print(f"SUCCESS: {table}")

    print("\nFailed tables:")

    for failure in failed_tables:
        print(f"FAILED: {failure['table']}")
        print(f"Reason: {failure['error']}")

    if failed_tables:

        raise RuntimeError(
            f"Ingestion completed with {len(failed_tables)} failures."
        )

    print("\nAll Bronze tables ingested successfully!")


if __name__ == "__main__":
    main()
