# Global Retail Data Platform (v1) — Metadata-Driven Databricks Lakehouse

[![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%7C%20Delta%20Lake-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Apache Spark](https://img.shields.io/badge/PySpark-AQE%20%7C%20Liquid%20Clustering-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/Supabase-PostgreSQL%20CDC-3ECF8E?style=for-the-badge&logo=postgresql&logoColor=white)](https://supabase.com/)
[![Governance](https://img.shields.io/badge/Governance-Secrets%20%7C%20PII%20Masking-0B192C?style=for-the-badge)]()

> **An end-to-end, metadata-driven Enterprise Lakehouse built from scratch on Databricks.** Unifies **29 operational Supabase PostgreSQL tables** and **5 external Unity Catalog Volume CSV feeds** into a multi-currency (**INR, GBP, USD**) **Fact Constellation (Galaxy Star Schema)** warehouse, **7 certified semantic views (`sem_*`)**, a **5-page AI/BI Dashboard**, and an instruction-guarded **Databricks Genie Agent**.

📄 **[Read the Full Architecture, Workflows & Business Case Study (PDF)](Docs)**

---

## Executive Summary & Production Metrics

Multi-channel retail operations generate high-frequency transactional events across order management, payment gateways, warehouse inventory ledgers, supplier procurement, and carrier logistics. When these feeds live in isolated OLTP databases and partner CSV drops with conflicting currencies and mutable master attributes, leadership lacks an auditable, point-in-time operational baseline.

Instead of maintaining 34 hardcoded ETL scripts, I engineered a **Metadata-Driven Framework (MDF)** backed by **Unity Catalog governance**, **Databricks Secrets**, and **non-blocking Data Quality (DQ) quarantine**:

| Platform Dimension | Production Specification |
| :--- | :--- |
| **Active Data Sources** | **34 Datasets** (29 Supabase PostgreSQL OLTP tables + 5 Unity Catalog Volume CSV feeds) |
| **Metadata Control Plane** | **11 Delta Control & Audit Tables** (`retail_catalog.retail_control`) |
| **Medallion Storage Tiers** | `retail_landing` (Volumes) → `retail_bronze` (CDF) → `retail_silver` (DQ/MERGE) → `retail_gold` |
| **Gold Dimensional Model** | **Fact Constellation**: **12 Conformed Dimensions** (SCD1 & SCD2) + **11 Multi-Grain Fact Tables** |
| **Orchestration Topology** | **4 Databricks Jobs** (`Retail_Master_Orchestrator` + parallel ingestion + `ALL_SUCCESS` Gold gate) |
| **Security & Governance** | **Databricks Secrets** (`retail-project-scope`), SSL/TLS DB connections, **Unity Catalog Dynamic PII Masking** |
| **Consumption & BI** | **7 Certified Semantic Views (`sem_*`)** + **5-Page AI/BI Dashboard** + **Databricks Genie** |
| **Verified Telemetry** | **562 completed batch runs** with automated retry recovery & `0` orphaned foreign keys |

---

## An Overview from an Eagle Eye

<img width="2720" height="1530" alt="image" src="https://github.com/user-attachments/assets/c64c8726-4cc2-47a2-a15d-0c603d7c38fd" />




## End-to-End Architecture & Workflows DAG

The platform decouples control-plane metadata (`retail_control`) from physical data storage tiers. Orchestration is governed by a 4-job Databricks Workflow DAG (`workflows/`) enforcing `ALL_SUCCESS` dependency gates so downstream dimensional models never refresh on incomplete ingestion runs:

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
     │  • 01_Supabase_to_Bronze     │            │  • 02_Volume_Files_to_Bronze │
     │    (29 OLTP Tables, SSL +    │            │    (5 CSV Feeds, SHA-256     │
     │     Composite Watermarks)    │            │     File Ledger)             │
     │  • 01_Silver_Entities_       │            │  • 02_Silver_Feeds_          │
     │    Curation (DQ + MERGE)     │            │    Reconciliation            │
     └──────────────┬───────────────┘            └──────────────┬───────────────┘
                    │                                           │
                    └─────────────────────┬─────────────────────┘
                                          ▼  [ALL_SUCCESS Dependency Gate]
                       ┌──────────────────────────────────────┐
                       │            Gold_Warehouse            │
                       │  • 01_Gold_Dimensions_Load           │
                       │    (12 Conformed Dims: SCD1 & SCD2)  │
                       │  • 02_Gold_Facts_Load                │
                       │    (11 Multi-Grain Facts, Liquid     │
                       │     Clustering, -1 Surrogate Keys)   │
                       │  • Semantic Modeling & BI Refresh    │
                       │    (7 sem_* Views + PII Masking)     │
                        ---------------------------------------

```


## End to End Overview 


<img width="1672" height="941" alt="Global Retail Data Architecture Infographic" src="https://github.com/user-attachments/assets/2c4d2d2b-3f66-49f9-9133-3a0bab9af554" />
                    




                       └──────────────────────────────────────┘
