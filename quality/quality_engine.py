
from pathlib import Path
from datetime import datetime, timezone
import uuid
import yaml

from ingestion.clickhouse_client import get_clickhouse_client


CONFIG_PATH = Path("configs/quality/quality_rules.yaml")


def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as file:
        return yaml.safe_load(file)


def quote_identifier(value):
    if not value.replace("_", "").isalnum():
        raise ValueError(f"Invalid SQL identifier: {value}")
    return f"`{value}`"


class ClickHouseAdapter:
    """Database-specific execution adapter."""

    def __init__(self, client):
        self.client = client

    def execute_scalar(self, sql):
        result = self.client.query(sql)
        return result.result_rows[0][0]


class QualityEngine:
    """Reusable configuration-driven data quality engine."""

    def __init__(self, adapter, config):
        self.adapter = adapter
        self.config = config
        self.results = []
        self.run_id = str(uuid.uuid4())

    def record_result(
        self, layer, table, rule, failed_rows, details=""
    ):
        status = "PASS" if failed_rows == 0 else "FAIL"

        result = {
            "run_id": self.run_id,
            "layer": layer,
            "table": table,
            "rule": rule,
            "status": status,
            "failed_rows": failed_rows,
            "details": details,
            "checked_at": datetime.now(timezone.utc),
        }

        self.results.append(result)

        print(
            f"{status}: {layer}.{table} | {rule} | "
            f"Failed rows: {failed_rows}"
        )

    def check_primary_key(self, layer, database, table, keys):
        quoted_keys = [
            quote_identifier(key) for key in keys
        ]

        null_condition = " OR ".join(
            f"{key} IS NULL" for key in quoted_keys
        )

        self.record_result(
            layer,
            table,
            "primary_key_null_check",
            self.adapter.execute_scalar(
                f"""
                SELECT count()
                FROM {database}.{table}
                WHERE {null_condition}
                """
            ),
            f"Primary key columns: {keys}",
        )

        group_keys = ", ".join(quoted_keys)

        self.record_result(
            layer,
            table,
            "primary_key_duplicate_check",
            self.adapter.execute_scalar(
                f"""
                SELECT count()
                FROM (
                    SELECT {group_keys}
                    FROM {database}.{table}
                    GROUP BY {group_keys}
                    HAVING count() > 1
                )
                """
            ),
            f"Primary key columns: {keys}",
        )

    def check_tenant_rules(self):
        rules = self.config["quality_framework"][
            "tenant_validation"
        ]["rules"]

        for rule in rules:
            failed_rows = self.adapter.execute_scalar(
                rule["sql"]
            )

            self.record_result(
                "silver",
                "tenant_validation",
                rule["name"],
                failed_rows,
                rule.get("description", ""),
            )

    def run(self):
        framework = self.config["quality_framework"]

        for layer, layer_config in framework["layers"].items():
            database = layer_config["database"]

            print(f"\nChecking {layer.upper()} layer")

            for table, table_config in layer_config[
                "tables"
            ].items():
                self.check_primary_key(
                    layer,
                    database,
                    table,
                    table_config["primary_key"],
                )

        print("\nChecking tenant isolation rules")
        self.check_tenant_rules()

        return self.results


def save_results(client, results):
    client.command(
        """
        CREATE DATABASE IF NOT EXISTS metadata
        """
    )

    client.command(
        """
        CREATE TABLE IF NOT EXISTS metadata.quality_results
        (
            run_id String,
            layer String,
            table_name String,
            rule_name String,
            status String,
            failed_rows UInt64,
            details String,
            checked_at DateTime64(3, 'UTC')
        )
        ENGINE = MergeTree
        ORDER BY (checked_at, layer, table_name)
        """
    )

    if not results:
        return

    rows = [
        (
            item["run_id"],
            item["layer"],
            item["table"],
            item["rule"],
            item["status"],
            item["failed_rows"],
            item["details"],
            item["checked_at"].replace(tzinfo=None),
        )
        for item in results
    ]

    client.insert(
        "metadata.quality_results",
        rows,
        column_names=[
            "run_id",
            "layer",
            "table_name",
            "rule_name",
            "status",
            "failed_rows",
            "details",
            "checked_at",
        ],
    )


def main():
    config = load_config()
    client = get_clickhouse_client()
    adapter = ClickHouseAdapter(client)

    engine = QualityEngine(adapter, config)
    results = engine.run()

    save_results(client, results)

    passed = sum(
        1 for result in results
        if result["status"] == "PASS"
    )

    failed = len(results) - passed

    print("\n========== QUALITY SUMMARY ==========")
    print(f"Total checks: {len(results)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")

    print("\nResults saved to metadata.quality_results")

    if failed:
        raise RuntimeError(
            f"Data quality checks failed: {failed}"
        )


if __name__ == "__main__":
    main()
