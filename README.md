# End-to-End-Azure-Data-Engineering-Project-Healthcare-Medallion-Architecture
End-to-end Azure data engineering project using a healthcare use case. Built a Medallion (Bronze, Silver, Gold) pipeline in Azure Databricks with PySpark, Delta Lake managed tables, and Unity Catalog to ingest, clean, and aggregate transactional data for analytics.


##  Architecture Overview

This project implements a layered data pipeline:

- **Bronze:** Raw data ingestion (transaction records)
- **Silver:** Cleaning, deduplication, validation
- **Gold:** Business-level aggregations (daily revenue, patient metrics)

All layers are implemented as managed Delta tables under Unity Catalog.

---

##  Tech Stack

| Layer | Technology |
|-------|------------|
| Compute | Azure Databricks |
| Storage | Delta Lake |
| Governance | Unity Catalog |
| Language | PySpark |
| Source | Simulated transactional data |

---

## 🗂️ Repository Structure

