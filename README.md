# Global Retail Data Platform (v1) — Production-Grade Databricks Lakehouse

[![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%7C%20Delta%20Lake-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Apache Spark](https://img.shields.io/badge/PySpark-AQE%20%7C%20Liquid%20Clustering-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/Supabase-PostgreSQL%20CDC-3ECF8E?style=for-the-badge&logo=postgresql&logoColor=white)](https://supabase.com/)
[![Governance](https://img.shields.io/badge/Governance-Dynamic%20PII%20Masking-0B192C?style=for-the-badge)]()

> **An end-to-end, metadata-driven Enterprise Lakehouse built from scratch on Databricks.** Unifies **29 operational PostgreSQL tables** and **5 external Unity Catalog Volume CSV feeds** into a multi-currency (**INR, GBP, USD**) **Fact Constellation (Galaxy Star Schema)** warehouse, **7 certified semantic views (`sem_*`)**, a **5-page AI/BI Dashboard**, and an instruction-guarded **Databricks Genie Agent**.

📄 **[Read the Full 19-Page Architecture, Workflows & AI/BI Specification (PDF)](./docs/Global_Retail_Data_PlatForm_Datbricks_Edition.pdf)**

---

## Executive Summary & Business Impact

Multi-channel retail operations generate high-frequency events across order management, payment gateways, warehouse ledgers, supplier procurement, and carrier logistics. When these feeds live in isolated OLTP databases and partner CSV drops with conflicting currencies and mutable master attributes, leadership lacks an auditable, point-in-time operational baseline.

Instead of hardcoding 34 brittle ETL scripts, I engineered a **Metadata-Driven Framework (MDF)** backed by **Unity Catalog governance** and **non-blocking Data Quality (DQ) quarantine**:

| Platform Metric | Production Specification |
| :--- | :--- |
| **Active Data Sources** | **34 Datasets** (29 Supabase PostgreSQL OLTP tables + 5 Unity Catalog Volume CSV feeds) |
| **Metadata Control Plane** | **11 Delta Control & Audit Tables** (`retail_catalog.retail_control`) |
| **Gold Dimensional Model** | **Fact Constellation**: **12 Conformed Dimensions** (SCD1 & SCD2) + **11 Multi-Grain Fact Tables** |
| **Consumption & Conversational BI** | **7 Certified Semantic Views (`sem_*`)** + **5-Page AI/BI Dashboard** + **Databricks Genie** |
| **Security & Privacy** | **Unity Catalog Dynamic PII Masking** (`mask_pii_string`), **Databricks Secrets**, SSL/TLS |
| **Verified Reliability** | **562 completed batch executions** with automated transient retry recovery & `0` orphaned FKs |

---

## End-to-End Architecture & Workflow DAG

The platform decouples control-plane metadata (`retail_control`) from physical storage tiers (`retail_landing`, `retail_bronze`, `retail_silver`, `retail_gold`). Orchestration is managed via a 4-job Databricks Workflow topology (`workflows/`) with `ALL_SUCCESS` dependency gates:

```text
                       ┌──────────────────────────────────────┐
                       │     Retail_Master_Orchestrator       │
                       │  (Dynamic Parameter & Gate Control)  │
                       └──────────────────┬───────────────────┘
                                          │
                    ┌─────────────────────┴─────────────────────┐
                    ▼                                           ▼
     ┌──────────────────────────────┐            ┌──────────────────────────────┐
     │      Supabase_Pipeline       │            │       Volumes_Pipeline       │
     │  29 OLTP Tables → Bronze →   │            │  5 CSV Feeds → SHA-256 →     │
     │  Silver (DQ + Idempotent     │            │  Bronze → Silver (Feed       │
     │  Delta MERGE)                │            │  Reconciliation)             │
     └──────────────┬───────────────┘            └──────────────┬───────────────┘
                    │                                           │
                    └─────────────────────┬─────────────────────┘
                                          ▼  [ALL_SUCCESS Gate]
                       ┌──────────────────────────────────────┐
                       │            Gold_Warehouse            │
                       │  12 Conformed Dims (SCD1/SCD2) →     │
                       │  11 Multi-Grain Facts → 7 sem_*      │
                       │  Semantic Views & AI/BI Refresh      │
                       └──────────────────────────────────────┘
