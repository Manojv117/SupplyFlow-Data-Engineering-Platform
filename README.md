# 🚀 SupplyFlow — Data Engineering Platform

> A configuration-driven data platform built with a Medallion Architecture, reusable data-quality framework, synthetic multi-tenancy validation, and a Streamlit monitoring dashboard.

## 📊 Project Progress

| Component | Progress | Status |
|---|---:|---|
| Bronze ingestion — 11 tables | 11/11 | ✅ Complete |
| Silver transformations — 11 tables | 11/11 | ✅ Complete |
| Gold analytics — 3 tables | 3/3 | ✅ Complete |
| Data quality framework | 54/54 checks passed | ✅ Complete |
| Synthetic tenant mapping | 3 tenants configured | ✅ Implemented |
| Freshness collector | Implemented | ✅ Complete |
| Streamlit health monitor | Basic dashboard running | ✅ Complete |
| Pipeline execution tracking | Planned | 🔄 Next |
| Interactive lineage graph | Planned | ⏳ Pending |
| Historical freshness charts | Planned | ⏳ Pending |

### Pipeline Statistics

| Metric | Result |
|---|---:|
| Bronze tables | 11 |
| Silver tables | 11 |
| Gold tables | 3 |
| Data-quality checks passed | 54 |
| Data-quality checks failed | 0 |
| Gold analytical datasets | 3 |
| Monitoring dashboard | Running locally |

## 🏗️ Architecture

```mermaid
flowchart TD
    A[Northwind CSV Dataset] --> B[Object Storage]
    B --> C[Bronze Layer]
    C --> D[Silver Layer]
    D --> E[Gold Layer]

    E --> F[Sales Summary]
    E --> G[Product Performance]
    E --> H[Customer Summary]

    C --> I[Data Quality Framework]
    D --> I
    E --> I

    I --> J[ClickHouse Quality Results]
    C --> K[Freshness Collector]
    D --> K
    E --> K

    J --> L[Streamlit Health Monitor]
    K --> L
```

## 🧰 Technology Stack

- **Language:** Python
- **Data processing:** Pandas, PyArrow
- **Data warehouse:** ClickHouse
- **Object storage:** S3-compatible local object storage
- **Configuration:** YAML
- **Data formats:** CSV, ORC
- **Monitoring:** Streamlit
- **Containerization:** Docker Compose

## 🔍 Implemented Features

### 1. Medallion Data Pipeline
- Configuration-driven ingestion of 11 Northwind tables.
- Bronze-to-Silver data cleaning and validation.
- Gold analytical datasets for sales, products, and customers.

### 2. Data Quality Framework
- Primary-key null checks.
- Duplicate-key checks.
- Foreign-key validation during Silver processing.
- Tenant mapping coverage and relationship checks.
- Centralized quality results in ClickHouse.

### 3. Multi-Tenancy
- Deterministic synthetic tenant mapping.
- Three demonstration tenants.
- Customer-to-order tenant relationship validation.

> **Dataset note:** Northwind does not contain a native tenant identifier. Tenant assignments are a synthetic demonstration overlay, not original source data.

### 4. Platform Health Monitor
- Bronze, Silver, and Gold table metrics.
- Table-level row counts.
- Freshness monitoring.
- Latest data-quality results.
- Pipeline lineage overview.

## 🛣️ Roadmap

- [ ] Pipeline execution status and failure tracking.
- [ ] Interactive table-level lineage graph.
- [ ] Historical freshness trend charts.
- [ ] Automated scheduled monitoring.
- [ ] Expanded tenant-isolation testing.
- [ ] Automated testing and CI/CD integration.


---

**Project:** SupplyFlow  
**Architecture:** Medallion Data Platform  
**Current milestone:** Core pipeline, quality framework, and basic monitoring implemented.
