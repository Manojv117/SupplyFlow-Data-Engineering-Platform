
from pathlib import Path
import pandas as pd

DATA_DIR = Path("data/raw/northwind")

def load_table(name):
    return pd.read_csv(
        DATA_DIR / f"northwind.{name}.csv",
        encoding="utf-8-sig"
    )

orders = load_table("Orders")
details = load_table("Order Details")
products = load_table("Products")
customers = load_table("Customers")

print("ORDERS")
print("Unique OrderIDs:", orders["OrderID"].nunique())
print("Unique CustomerIDs:", orders["CustomerID"].nunique())

print("\nORDER DETAILS")
print("Unique OrderIDs:", details["OrderID"].nunique())
print("Unique ProductIDs:", details["ProductID"].nunique())

print("\nRELATIONSHIP VALIDATION")

print(
    "Orders without Customers:",
    (~orders["CustomerID"].isin(customers["CustomerID"])).sum()
)

print(
    "Order details without Orders:",
    (~details["OrderID"].isin(orders["OrderID"])).sum()
)

print(
    "Order details without Products:",
    (~details["ProductID"].isin(products["ProductID"])).sum()
)
