
from pathlib import Path
import traceback
import yaml

from ingestion.clickhouse_client import get_clickhouse_client
from observability.execution_tracker import (
    start_execution,
    finish_execution
)


CONFIG_DIR = Path("configs/gold")


GOLD_QUERIES = {

    "sales_summary": {
        "order_by": "order_date",
        "sql": """
            SELECT
                assumeNotNull(o.OrderDate) AS order_date,
                uniqExact(o.OrderID) AS total_orders,
                sum(ifNull(od.Quantity, 0)) AS total_quantity,

                round(
                    sum(
                        ifNull(od.UnitPrice, 0)
                        * ifNull(od.Quantity, 0)
                    ), 2
                ) AS gross_revenue,

                round(
                    sum(
                        ifNull(od.UnitPrice, 0)
                        * ifNull(od.Quantity, 0)
                        * (1 - ifNull(od.Discount, 0))
                    ), 2
                ) AS net_revenue

            FROM silver.orders AS o
            INNER JOIN silver.order_details AS od
                ON o.OrderID = od.OrderID

            WHERE o.OrderDate IS NOT NULL

            GROUP BY order_date
        """
    },

    "product_performance": {
        "order_by": "product_id",
        "sql": """
            SELECT
                p.ProductID AS product_id,
                p.ProductName AS product_name,
                c.CategoryName AS category_name,

                sum(ifNull(od.Quantity, 0))
                    AS total_quantity_sold,

                uniqExactIf(od.OrderID, od.OrderID IS NOT NULL)
                    AS total_orders,

                round(
                    sum(ifNull(od.UnitPrice * od.Quantity, 0)), 2
                ) AS gross_revenue,

                round(
                    sum(
                        ifNull(
                            od.UnitPrice * od.Quantity
                            * (1 - od.Discount), 0
                        )
                    ), 2
                ) AS net_revenue

            FROM silver.products AS p

            LEFT JOIN silver.categories AS c
                ON p.CategoryID = c.CategoryID

            LEFT JOIN silver.order_details AS od
                ON p.ProductID = od.ProductID

            GROUP BY
                p.ProductID,
                p.ProductName,
                c.CategoryName
        """
    },

    "customer_summary": {
        "order_by": "customer_id",
        "sql": """
            SELECT
                c.CustomerID AS customer_id,
                c.CompanyName AS customer_name,

                uniqExactIf(o.OrderID, o.OrderID IS NOT NULL)
                    AS total_orders,

                sum(ifNull(od.Quantity, 0))
                    AS total_items_purchased,

                round(
                    sum(
                        ifNull(
                            od.UnitPrice * od.Quantity
                            * (1 - od.Discount), 0
                        )
                    ), 2
                ) AS total_spent,

                min(o.OrderDate) AS first_order_date,
                max(o.OrderDate) AS last_order_date

            FROM silver.customers AS c

            LEFT JOIN silver.orders AS o
                ON c.CustomerID = o.CustomerID

            LEFT JOIN silver.order_details AS od
                ON o.OrderID = od.OrderID

            GROUP BY
                c.CustomerID,
                c.CompanyName
        """
    }
}


def load_gold_configs():
    configs = []

    for path in sorted(CONFIG_DIR.glob("*.yaml")):
        with open(path, "r", encoding="utf-8") as file:
            configs.append(yaml.safe_load(file))

    print(f"Loaded {len(configs)} Gold configurations.")

    return configs


def validate_config(config):
    table = config["table_name"]

    if table not in GOLD_QUERIES:
        raise ValueError(f"Unsupported Gold table: {table}")

    target = config["target"]

    if target["database"] != "gold":
        raise ValueError(
            f"Invalid target database for {table}"
        )

    if target["table"] != table:
        raise ValueError(
            f"Target table mismatch for {table}"
        )

    return table, f"gold.{table}"


def process_gold_table(client, config):
    table, target_table = validate_config(config)

    definition = GOLD_QUERIES[table]
    select_sql = definition["sql"]
    order_by = definition["order_by"]

    print(f"\nProcessing Gold table: {table}")

    client.command(
        "CREATE DATABASE IF NOT EXISTS gold"
    )

    # Create target table using the query output schema.
    client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        ENGINE = MergeTree
        ORDER BY ({order_by})
        AS
        SELECT *
        FROM (
            {select_sql}
        )
        LIMIT 0
        """
    )

    # Full refresh.
    client.command(
        f"TRUNCATE TABLE {target_table}"
    )

    client.command(
        f"""
        INSERT INTO {target_table}
        {select_sql}
        """
    )

    row_count = client.query(
        f"SELECT count() FROM {target_table}"
    ).result_rows[0][0]

    print(
        f"SUCCESS: {table} | Rows loaded: {row_count}"
    )

    return row_count


def main():
    client = get_clickhouse_client()
    configs = load_gold_configs()

    successful = []
    failed = []

    for config in configs:

        table = config["table_name"]
        execution = None

        try:
            # Record pipeline start.
            execution = start_execution(
                pipeline="supplyflow_pipeline",
                layer="gold",
                table_name=table
            )

            # Execute Gold transformation.
            row_count = process_gold_table(
                client,
                config
            )

            # Record successful execution.
            finish_execution(
                execution=execution,
                status="SUCCESS",
                rows_processed=row_count
            )

            successful.append(table)

        except Exception as exc:

            error_message = (
                f"{type(exc).__name__}: {exc}"
            )

            failed.append(table)

            # Record failure if execution tracking started.
            if execution is not None:
                try:
                    finish_execution(
                        execution=execution,
                        status="FAILED",
                        error_message=error_message
                    )
                except Exception as tracking_error:
                    print(
                        "EXECUTION TRACKING ERROR: "
                        f"{tracking_error}"
                    )

            print(
                f"FAILED: {table} - {error_message}"
            )

            traceback.print_exc()

    print("\n========== GOLD PIPELINE SUMMARY ==========")

    print(f"Successful tables: {len(successful)}")
    print(f"Failed tables: {len(failed)}")

    print(f"Successful: {successful}")
    print(f"Failed: {failed}")

    if failed:
        raise RuntimeError(
            f"Gold pipeline failed for: {failed}"
        )

    print("\nAll Gold tables processed successfully!")


if __name__ == "__main__":
    main()
