# 🚀 SupplyFlow — Data Engineering Platform

[![Python](https://img.shields.io/badge/Python-3.11%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![ClickHouse](https://img.shields.io/badge/Warehouse-ClickHouse-yellow?logo=clickhouse&logoColor=black)](https://clickhouse.com/)
[![Streamlit](https://img.shields.io/badge/Monitor-Streamlit-red?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Docker](https://img.shields.io/badge/Containerized-Docker-blue?logo=docker&logoColor=white)](https://www.docker.com/)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion-purple)](#-architecture)
[![Project Status](https://img.shields.io/badge/Status-Core%20Pipeline%20Complete-brightgreen)](#-project-progress)

**SupplyFlow** is a configuration-driven data engineering platform built around the Medallion Architecture. It ingests relational data, transforms it into analytics-ready datasets, validates data quality, demonstrates synthetic multi-tenancy, and provides a basic platform health dashboard.

---
## 🖥️ Platform Preview

![SupplyFlow Monitoring Dashboard](docs/images/supplyflow-monitor.png)

## 📊 Project Progress

| Component | Implementation | Status |
|---|---:|---|
| Bronze ingestion | 11/11 tables | ✅ Complete |
| Silver transformations | 11/11 tables | ✅ Complete |
| Gold analytics | 3/3 datasets | ✅ Complete |
| Data quality framework | 54 checks passed, 0 failed | ✅ Passed |
| Synthetic tenant mapping | 3 demonstration tenants | ✅ Implemented |
| Freshness collector | ClickHouse snapshots | ✅ Implemented |
| Streamlit monitoring dashboard | Basic dashboard | ✅ Running |
| Pipeline execution tracking | — | 🔄 Planned |
| Interactive lineage visualization | — | 🔄 Planned |
| Historical freshness charts | — | 🔄 Planned |

## 🏗️ Architecture

```mermaid
flowchart TD
    A["Northwind CSV Dataset"] --> B["ORC Files"]
    B --> C["S3-Compatible Object Storage"]
    C --> D["Bronze Layer"]
    D --> E["Silver Layer"]
    E --> F["Gold Layer"]

    F --> G["Sales Summary"]
    F --> H["Product Performance"]
    F --> I["Customer Summary"]

    D --> J["Data Quality Framework"]
    E --> J
    F --> J

    J --> K["ClickHouse Quality Results"]

    D --> L["Freshness Collector"]
    E --> L
    F --> L

    K --> M["Streamlit Health Monitor"]
    L --> M
```

### Medallion Layers

| Layer | Purpose | Tables |
|---|---|---:|
| 🥉 Bronze | Raw ingestion and source preservation | 11 |
| 🥈 Silver | Cleaned, standardized and validated data | 11 |
| 🥇 Gold | Business-oriented analytical datasets | 3 |

## ⚙️ Core Features

### 1. Configuration-Driven Data Ingestion

- Ingests 11 Northwind source tables.
- Uses YAML configurations to define ingestion metadata.
- Converts source CSV files into ORC.
- Stores ORC files in S3-compatible object storage.
- Loads data into ClickHouse Bronze tables.
- Performs primary-key and row-count validations.

### 2. Silver Transformation Layer

- Trims whitespace and standardizes empty values.
- Converts date and numeric fields where appropriate.
- Validates primary and composite keys.
- Checks configured foreign-key relationships.
- Supports full-refresh transformations.

### 3. Gold Analytics Layer

Three analytical datasets:

| Dataset | Analytical purpose |
|---|---|
| `gold.sales_summary` | Daily order volume, quantity and revenue |
| `gold.product_performance` | Product-level sales and revenue |
| `gold.customer_summary` | Customer orders, purchases and spending |

### 4. Data Quality Framework

A reusable, YAML-configured quality engine with a ClickHouse execution adapter.

Implemented validations:
- Primary-key null checks.
- Duplicate primary-key checks.
- Tenant mapping coverage.
- Duplicate tenant mappings.
- Order-to-customer tenant mapping.
- Order-detail tenant relationship checks.

**Latest recorded execution:**

| Metric | Result |
|---|---:|
| Total checks | 54 |
| Passed | 54 |
| Failed | 0 |

Results are stored in `metadata.quality_results`.

### 5. Synthetic Multi-Tenancy

- Creates deterministic tenant assignments for customers.
- Demonstrates three synthetic tenants.
- Validates customer mapping coverage and order relationships.

> **Dataset limitation:** The Northwind dataset does not contain a native tenant identifier. Tenant assignments are a synthetic demonstration overlay and are not part of the original source data.

### 6. Platform Health Monitor

A basic Streamlit dashboard connected to ClickHouse.

Current capabilities:
- Bronze, Silver and Gold table metrics.
- Table-level row counts.
- Data freshness status.
- Latest recorded quality results.
- Pipeline lineage overview.

Freshness currently uses ClickHouse active-part modification timestamps as a proxy, rather than the latest business-event timestamp.

---

## 🧰 Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python |
| Data processing | Pandas, PyArrow |
| Data warehouse | ClickHouse |
| Object storage | S3-compatible local object storage |
| Data formats | CSV, ORC |
| Configuration | YAML |
| Monitoring | Streamlit |
| Containerization | Docker Compose |
| Version control | Git, GitHub |

## 📁 Project Structure

```text
SupplyFlow/
│
├── configs/
│   ├── ingestion/
│   ├── silver/
│   ├── gold/
│   └── quality/
│
├── data/
│   ├── raw/
│   └── orc/
│
├── data_generator/
│
├── ingestion/
│   ├── config_loader.py
│   ├── clickhouse_client.py
│   └── ingestion_engine.py
│
├── transformation/
│   ├── silver_engine.py
│   └── gold_engine.py
│
├── quality/
│   └── quality_engine.py
│
├── observability/
│   ├── health_collector.py
│   ├── monitor.py
│   └── lineage.yaml
│
├── sql/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── metadata/
│
├── dags/
├── tests/
├── clickhouse-config/
├── docker-compose.yml
├── .gitignore
└── README.md
```

## ▶️ Run the Monitoring Dashboard

### Prerequisites

- Python and pip
- Docker Desktop
- Running ClickHouse and S3-compatible object storage services
- Project dependencies installed in a virtual environment


## 🛣️ Roadmap

- [ ] Add pipeline execution tracking and failure status.
- [ ] Build an interactive table-level lineage graph.
- [ ] Add historical freshness trend visualizations.
- [ ] Implement scheduled monitoring.
- [ ] Expand tenant-isolation testing.
- [ ] Add automated tests for ingestion and transformation.
- [ ] Integrate CI/CD for automated validation.

## 📌 Dataset

This project uses the **Northwind sample relational dataset**, containing customers, orders, products, suppliers, employees, and related business entities.

It is used to demonstrate data engineering workflows and analytical transformations. It is not a real-world logistics dataset.

---

## 👨‍💻 Project

**SupplyFlow — Data Engineering Platform**

Built to demonstrate practical data engineering concepts: ingestion, medallion architecture, data transformation, quality validation, synthetic multi-tenancy, and observability.

