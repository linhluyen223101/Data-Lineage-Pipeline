# Data Lineage Pipeline with Airflow & OpenLineage (Marquez)

## 📌 Overview
This project demonstrates an end-to-end data pipeline with automated data lineage tracking using Apache Airflow, OpenLineage, and Marquez.

The pipeline performs ETL operations on PostgreSQL and visualizes dataset-level lineage in Marquez.

---

## 🏗 Architecture

Airflow → OpenLineage → Marquez → PostgreSQL

- Airflow orchestrates ETL workflows
- OpenLineage captures job and dataset metadata
- Marquez visualizes lineage graph
- PostgreSQL stores source and target datasets

---

## ⚙️ Tech Stack

- Apache Airflow 2.11
- OpenLineage
- Marquez
- PostgreSQL
- Docker & Docker Compose

---

## 🔄 ETL Flow

1. Create and populate `source_table`
2. Transform data using SQL
3. Load into `target_table`
4. Validate results

Lineage flow:
