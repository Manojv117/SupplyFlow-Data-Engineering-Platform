
from pathlib import Path
import traceback
import yaml

from ingestion.clickhouse_client import get_clickhouse_client
from observability.execution_tracker import (
    start_execution,
    finish_execution
)


CONFIG_DIR = Path("configs/silver")

PRIMARY_KEYS = {
    "categories": ["CategoryID"],
    "customers": ["CustomerID"],
    "employees": ["EmployeeID"],
    "employee_territories": ["EmployeeID", "TerritoryID"],
    "order_details": ["OrderID", "ProductID"],
    "orders": ["OrderID"],
    "products": ["ProductID"],
    "regions": ["RegionID"],
    "shippers": ["ShipperID"],
    "suppliers": ["SupplierID"],
    "territories": ["TerritoryID"],
}

FOREIGN_KEYS = {
    "employee_territories": [
        ("EmployeeID", "employees", "EmployeeID"),
        ("TerritoryID", "territories", "TerritoryID"),
    ],
    "order_details": [
        ("OrderID", "orders", "OrderID"),
        ("ProductID", "products", "ProductID"),
    ],
    "orders": [
        ("CustomerID", "customers", "CustomerID"),
        ("EmployeeID", "employees", "EmployeeID"),
        ("ShipVia", "shippers", "ShipperID"),
    ],
    "products": [
        ("CategoryID", "categories", "CategoryID"),
        ("SupplierID", "suppliers", "SupplierID"),
    ],
    "territories": [
        ("RegionID", "regions", "RegionID"),
    ],
}

DATE_COLUMNS = {
    "orders": ["OrderDate", "RequiredDate", "ShippedDate"],
    "employees": ["BirthDate", "HireDate"],
}


def quote_identifier(identifier):
    if not identifier.replace("_", "").isalnum():
        raise ValueError(f"Invalid SQL identifier: {identifier}")
    return f"`{identifier}`"


def load_silver_configs():
    configs = []

    for path in sorted(CONFIG_DIR.glob("*.yaml")):
        with open(path, "r", encoding="utf-8") as file:
            configs.append(yaml.safe_load(file))

    print(f"Loaded {len(configs)} Silver configurations.")
    return configs


def validate_table_config(config):
    table = config["table_name"]
    source = config["source"]
    target = config["target"]

    if table not in PRIMARY_KEYS:
        raise ValueError(f"No primary-key definition for {table}")

    if source["database"] != "bronze":
        raise ValueError("Silver source must be the Bronze database.")

    if target["database"] != "silver":
        raise ValueError("Silver target must be the Silver database.")

    for identifier in [
        source["database"],
        source["table"],
        target["database"],
        target["table"],
    ]:
        quote_identifier(identifier)

    return (
        f"{quote_identifier(source['database'])}."
        f"{quote_identifier(source['table'])}",
        f"{quote_identifier(target['database'])}."
        f"{quote_identifier(target['table'])}",
    )


def get_source_columns(client, source_table):
    result = client.query(f"DESCRIBE TABLE {source_table}")

    return [
        {"name": row[0], "type": row[1]}
        for row in result.result_rows
    ]


def build_transform_expression(table, column):
    name = column["name"]
    data_type = column["type"]
    quoted = quote_identifier(name)

    if name in DATE_COLUMNS.get(table, []):
        return (
            f"toDateOrNull("
            f"nullIf(trimBoth(toString({quoted})), '')"
            f") AS {quoted}"
        )

    if table == "employees" and name == "ReportsTo":
        return (
            f"accurateCastOrNull({quoted}, 'Int64') AS {quoted}"
        )

    if "String" in data_type:
        return (
            f"nullIf(trimBoth({quoted}), '') AS {quoted}"
        )

    return quoted


def validate_primary_key(client, source_table, table):
    primary_keys = PRIMARY_KEYS[table]

    key_expressions = ", ".join(
        quote_identifier(key) for key in primary_keys
    )

    null_condition = " OR ".join(
        f"{quote_identifier(key)} IS NULL"
        for key in primary_keys
    )

    query = f"""
        SELECT
            countIf({null_condition}),
            count() - uniqExact(tuple({key_expressions}))
        FROM {source_table}
    """

    result = client.query(query).result_rows[0]
    null_count, duplicate_count = result

    if null_count > 0:
        raise ValueError(
            f"{table}: {null_count} rows have NULL primary-key values."
        )

    if duplicate_count > 0:
        raise ValueError(
            f"{table}: {duplicate_count} duplicate primary keys found."
        )

    print(f"  Primary-key validation passed: {table}")


def validate_foreign_keys(client, source_table, table):
    relationships = FOREIGN_KEYS.get(table, [])

    for child_column, parent_table, parent_column in relationships:
        child = quote_identifier(child_column)
        parent = quote_identifier(parent_column)

        parent_source = (
            f"{quote_identifier('bronze')}."
            f"{quote_identifier(parent_table)}"
        )

        query = f"""
            SELECT count()
            FROM {source_table} AS child
            LEFT ANTI JOIN {parent_source} AS parent
                ON child.{child} = parent.{parent}
            WHERE child.{child} IS NOT NULL
        """

        orphan_count = client.query(query).result_rows[0][0]

        if orphan_count > 0:
            raise ValueError(
                f"{table}.{child_column}: "
                f"{orphan_count} orphan records found against "
                f"bronze.{parent_table}.{parent_column}."
            )

        print(
            f"  Foreign-key validation passed: "
            f"{table}.{child_column}"
        )


def create_target_if_missing(
    client, source_table, target_table, table, expressions
):
    primary_keys = ", ".join(
        quote_identifier(key) for key in PRIMARY_KEYS[table]
    )

    select_list = ", ".join(expressions)

    query = f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        ENGINE = MergeTree
        ORDER BY ({primary_keys})
        AS
        SELECT {select_list}
        FROM {source_table}
        WHERE 0
    """

    client.command(query)


def transform_table(client, config):
    table = config["table_name"]

    source_table, target_table = validate_table_config(config)

    mode = config.get("transformation", {}).get(
        "mode", "full_refresh"
    )

    if mode != "full_refresh":
        raise ValueError(
            f"Unsupported transformation mode: {mode}"
        )

    print(f"\nProcessing Silver table: {table}")

    columns = get_source_columns(client, source_table)

    if not columns:
        raise ValueError(f"No columns found in {source_table}")

    expressions = [
        build_transform_expression(table, column)
        for column in columns
    ]

    # Validate source records before loading.
    validate_primary_key(client, source_table, table)
    validate_foreign_keys(client, source_table, table)

    # Create the Silver table if it does not exist.
    create_target_if_missing(
        client,
        source_table,
        target_table,
        table,
        expressions,
    )

    # Full refresh.
    client.command(f"TRUNCATE TABLE {target_table}")

    select_list = ", ".join(expressions)

    client.command(
        f"""
        INSERT INTO {target_table}
        SELECT {select_list}
        FROM {source_table}
        """
    )

    source_count = client.query(
        f"SELECT count() FROM {source_table}"
    ).result_rows[0][0]

    target_count = client.query(
        f"SELECT count() FROM {target_table}"
    ).result_rows[0][0]

    if source_count != target_count:
        raise ValueError(
            f"Row-count mismatch for {table}: "
            f"Bronze={source_count}, Silver={target_count}"
        )

    print(
        f"SUCCESS: {table} | "
        f"Bronze={source_count} | Silver={target_count}"
    )



def main():
    client = get_clickhouse_client()
    configs = load_silver_configs()

    successful = []
    failed = []

    for config in configs:
        table = config["table_name"]

        execution = start_execution(
            pipeline="supplyflow",
            layer="silver",
            table_name=table
        )

        try:
            transform_table(client, config)

            row_count = client.query(
                f"SELECT count() FROM silver.{table}"
            ).result_rows[0][0]

            finish_execution(
                execution,
                status="SUCCESS",
                rows_processed=row_count
            )

            successful.append(table)

        except Exception as exc:
            finish_execution(
                execution,
                status="FAILED",
                error_message=str(exc)
            )

            failed.append(table)

            print(
                f"FAILED: {table} - "
                f"{type(exc).__name__}: {exc}"
            )

            traceback.print_exc()

    print("\n========== SILVER PIPELINE SUMMARY ==========")
    print(f"Successful tables: {len(successful)}")
    print(f"Failed tables: {len(failed)}")
    print(f"Successful: {successful}")
    print(f"Failed: {failed}")

    if failed:
        raise RuntimeError(
            f"Silver pipeline failed for: {failed}"
        )

    print("\nAll Silver tables processed successfully!")


if __name__ == "__main__":
    main()
