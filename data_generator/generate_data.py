
import pandas as pd
import random
from datetime import datetime, timedelta

random.seed(42)

# Three independent organizations (tenants)
organizations = pd.DataFrame([
    {"organization_id": "org_1001", "organization_name": "Alpha Logistics"},
    {"organization_id": "org_1002", "organization_name": "Beta Supply Co"},
    {"organization_id": "org_1003", "organization_name": "Gamma Distribution"},
])

TENANTS = organizations["organization_id"].tolist()

def random_date(start_year=2025, end_year=2026):
    start = datetime(start_year, 1, 1)
    end = datetime(end_year, 12, 1)
    days = (end - start).days
    return start + timedelta(days=random.randint(0, days))

def generate_master_data():
    suppliers = []
    products = []
    warehouses = []
    customers = []
    carriers = []

    for tenant in TENANTS:
        for i in range(20):
            suppliers.append({
                "supplier_id": f"{tenant}_SUP_{i+1}",
                "organization_id": tenant,
                "supplier_name": f"Supplier_{i+1}",
                "country": random.choice(["India", "USA", "Germany"])
            })

        for i in range(100):
            products.append({
                "product_id": f"{tenant}_PROD_{i+1}",
                "organization_id": tenant,
                "product_name": f"Product_{i+1}",
                "category": random.choice(["Electronics", "Clothing", "Food", "Furniture"]),
                "unit_price": round(random.uniform(10, 1000), 2)
            })

        for i in range(5):
            warehouses.append({
                "warehouse_id": f"{tenant}_WH_{i+1}",
                "organization_id": tenant,
                "warehouse_name": f"Warehouse_{i+1}",
                "city": random.choice(["Bengaluru", "Mumbai", "Delhi", "Chennai"])
            })

        for i in range(100):
            customers.append({
                "customer_id": f"{tenant}_CUST_{i+1}",
                "organization_id": tenant,
                "customer_name": f"Customer_{i+1}",
                "country": random.choice(["India", "USA", "UK"])
            })

        for i in range(5):
            carriers.append({
                "carrier_id": f"{tenant}_CAR_{i+1}",
                "organization_id": tenant,
                "carrier_name": f"Carrier_{i+1}"
            })

    return {
        "organizations": organizations,
        "suppliers": pd.DataFrame(suppliers),
        "products": pd.DataFrame(products),
        "warehouses": pd.DataFrame(warehouses),
        "customers": pd.DataFrame(customers),
        "carriers": pd.DataFrame(carriers)
    }

if __name__ == "__main__":
    datasets = generate_master_data()

    for table_name, df in datasets.items():
        print(f"{table_name}: {len(df)} rows")
