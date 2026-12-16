
from pathlib import Path
import yaml

CONFIG_DIR = Path("configs/ingestion")

# Correct configuration for all 11 Northwind tables
TABLE_CONFIGS = {
    "categories": {
        "file": "northwind.Categories.csv",
        "primary_key": ["CategoryID"]
    },
    "customers": {
        "file": "northwind.Customers.csv",
        "primary_key": ["CustomerID"]
    },
    "employees": {
        "file": "northwind.Employees.csv",
        "primary_key": ["EmployeeID"]
    },
    "employee_territories": {
        "file": "northwind.EmployeeTerritories.csv",
        "primary_key": ["EmployeeID", "TerritoryID"]
    },
    "order_details": {
        "file": "northwind.Order Details.csv",
        "primary_key": ["OrderID", "ProductID"]
    },
    "orders": {
        "file": "northwind.Orders.csv",
        "primary_key": ["OrderID"]
    },
    "products": {
        "file": "northwind.Products.csv",
        "primary_key": ["ProductID"]
    },
    "regions": {
        "file": "northwind.Regions.csv",
        "primary_key": ["RegionID"]
    },
    "shippers": {
        "file": "northwind.Shippers.csv",
        "primary_key": ["ShipperID"]
    },
    "suppliers": {
        "file": "northwind.Suppliers.csv",
        "primary_key": ["SupplierID"]
    },
    "territories": {
        "file": "northwind.Territories.csv",
        "primary_key": ["TerritoryID"]
    }
}


def fix_configurations():

    updated = 0

    for table_name, settings in TABLE_CONFIGS.items():

        config_file = CONFIG_DIR / f"{table_name}.yaml"

        if not config_file.exists():
            raise FileNotFoundError(
                f"Missing configuration: {config_file}"
            )

        # Load existing YAML
        with open(config_file, "r") as file:
            config = yaml.safe_load(file) or {}

        # Correct table name
        config["table_name"] = table_name

        # Correct source
        config["source"] = {
            "file": settings["file"],
            "format": "csv"
        }

        # Correct target
        config["target"] = {
            "database": "bronze",
            "table": table_name
        }

        # Correct ingestion settings
        config["ingestion"] = {
            "mode": "full_refresh",
            "primary_key": settings["primary_key"]
        }

        # Preserve existing metadata if present
        if table_name == "orders":
            config["metadata"] = {
                "tenant_column": "organization_id",
                "ingestion_timestamp": "_ingested_at",
                "source_column": "_source_file"
            }

        # Save corrected YAML
        with open(config_file, "w") as file:
            yaml.safe_dump(
                config,
                file,
                sort_keys=False,
                allow_unicode=True
            )

        print(f"Updated: {config_file}")
        updated += 1

    print(f"\nSuccessfully updated {updated} configurations.")


if __name__ == "__main__":
    fix_configurations()
