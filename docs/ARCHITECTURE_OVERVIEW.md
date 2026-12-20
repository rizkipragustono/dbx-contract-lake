# DBX_data_contract_local: Architecture & Simulation Guide

Testing ground and simulation environment for Databricks Data Contracts, Data Quality Expectations, Quarantine Lifecycles, and Unity Catalog ABAC Governance.

Built based on:
- Baseline: `DBX_expectations_local`
- Data Quality & Anomaly Handling: **FSD Section 6.12**
- Governance & Access Management (RLS & CLS): **FSD Section 6.14**
- Data Contract: `gtech.oms_transaction_detail` (Bronze)

---

## Repository Structure

```
DBX_data_contract_local/
├── contracts/
│   └── bronze_gtech_oms_transaction_detail.yaml # Bronze YAML Data Contract
├── core/
│   ├── contract_parser.py                       # Parses YAML contracts into PySpark schemas & expectations
│   └── dq_framework.py                          # Dynamic rule loader, expectation builder, quarantine envelope
├── ddl/
│   ├── 00_init_catalogs_and_schemas.sql         # Medallion & Governance schemas
│   ├── 01_medallion_tables.sql                  # Delta tables for Landing, Bronze, Silver, Gold, Mart & Quarantine
│   ├── 02_user_management_tables.sql            # 5-Stage User Access Management & SCD2 tables
│   └── 03_governance_tags_and_policies.sql      # CLS masks, ABAC RLS function & schema policy
├── seeds/
│   ├── seed_dq_rules.sql                        # Governed rules catalogue (gold.dq_rule)
│   ├── seed_user_management.sql                 # User entitlements, personas, and conformed scope
│   └── seed_sample_landing_data.sql             # Valid & defective raw records
├── jobs/
│   ├── bronze_ingestion_job.py                  # Contract-driven Bronze ingestion & Quarantine routing
│   ├── silver_standardization_job.py            # Silver standardization & CLS PII tokenization
│   ├── gold_modeling_job.py                     # Gold conformed fact modeling
│   ├── gold_mart_serving_job.py                 # Gold Mart serving with rls_scope_key & governed tags
│   └── user_management_resolution_job.py        # 5-Stage entitlement resolution & expansion
├── simulation/
│   └── run_simulation.py                        # Standalone zero-dependency Python simulation runner
└── docs/
    ├── DATABRICKS_UI_GUIDE.md                   # Step-by-step Databricks UI setup walkthrough
    └── ARCHITECTURE_OVERVIEW.md                 # System architecture & design documentation
```

---

## Deployment Options

This testing ground supports two deployment workflows:

1. **Automated Terraform Deployment (`terraform/`)**:
   - Complete Infrastructure as Code (IaC) setup using the Databricks Terraform Provider.
   - Tailored specifically for **Databricks Community Edition (Free)** and **Databricks Cloud Free Trial (AWS / Azure / GCP)**.
   - Uploads all contracts, core code, SQL scripts, and jobs automatically.
   - Deploys the [`master_pipeline_orchestrator`](file:///c:/Users/User/Desktop/DBX_data_contract_local/terraform/notebooks/master_pipeline_orchestrator.py) notebook for 1-click execution on Community Edition.
   - See [`docs/TERRAFORM_GUIDE.md`](file:///c:/Users/User/Desktop/DBX_data_contract_local/docs/TERRAFORM_GUIDE.md) for full instructions.

2. **Manual Databricks UI Setup (`docs/DATABRICKS_UI_GUIDE.md`)**:
   - Step-by-step instructions for manually configuring Catalogs, Schemas, Lakeflow DLT Pipelines, and Workflows in the Databricks UI.

3. **Standalone Local Python Simulation (`simulation/run_simulation.py`)**:
   - Zero-dependency local verification without connecting to a live cluster.


### 1. Contract-Driven Medallion Pipelines
- **Data Contract as Code**: `contracts/bronze_gtech_oms_transaction_detail.yaml` defines the single source of truth for schema, nullability, data classification, and governed expectation rule IDs.
- **Automated Validation**: `core/contract_parser.py` parses the YAML contract to generate PySpark schemas, structural BLOCK validation rules (`schema_columns_present`, `batch_not_empty`), and Unity Catalog tag assignment statements (`ALTER TABLE ... ALTER COLUMN ... SET TAGS`).

### 2. Centralized Data Quality & Quarantine Framework (FSD 6.12)
- **Central Rules Table**: Rules live in `map_pulse_maa_digital_prod.gold.dq_rule` and are fetched dynamically at runtime.
- **Rule Taxonomy & Severity**:
  - `BLOCK`: Structural failures that fail the pipeline immediately.
  - `QUARANTINE`: Defective rows are isolated with their full original payload + audit envelope (`quarantine_id`, `failed_rules`, `anomaly_reason`, `business_key_hash`, `processed_timestamp`).
  - `WARN`: Records are promoted with an anomaly flag.
- **Dual Logical Views**:
  - `v_<table>_valid` (`is_quarantined = false`): Consumed by downstream layers.
  - `v_<table>_invalid` (`is_quarantined = true`): Routes to the quarantine layer.
- **Central Anomaly Event Store**: Every violation logs a deterministic record to `governance.dq_anomaly_event` with `anomaly_id = sha256(run_id || object_name || business_key_hash || rule_id)`.

### 3. Unity Catalog ABAC Row-Level Security (FSD 6.14.3.2)
- **Composite Scope Contract**:
  The serving layer relies on a single composite grain:
  $$\text{rls\_scope\_key} = \text{UPPER}(\text{TRIM}(\text{CONCAT\_WS}('|', \text{brand\_code}, \text{concept\_code}, \text{country\_code})))$$
- **5-Stage Resolution Chain**:
  1. *Landing*: Mutable raw user and grant state from IAM/Portal.
  2. *Curated SCD2*: Historical tracking + Corporate email domain allowlist validation (`map.co.id`, `insignia.co.id`) + Auto-derived deactivation offboarding safety net.
  3. *Serving*: Current, valid, runtime-eligible grants.
  4. *Resolved*: Concrete expanded combinations materialized into `maa_digital_serving_user_scope_access_current`.
  5. *Runtime Policy*: Schema-level ABAC policy `maa_digital_gold_mart_row_filter` evaluating `fn_maa_digital_gold_mart_row_access`. Evaluates **fail-closed** (empty set if no entitlement).

### 4. Column-Level Security (CLS) & Masking (FSD 6.14.3.3)
- Raw PII exists in plaintext **only in Landing and Bronze**.
- At the Silver boundary, PII columns (`customer_email`, `customer_phone`) are hashed and tokenized (`customer_email_hash`, `customer_email_domain`, `customer_phone_hash`). Raw values and free-text bodies (`cancel_remark`) are dropped.
- In Unity Catalog, governed masking functions (`fn_mask_pii_email`, `fn_mask_pii_phone`, `fn_mask_pii_freetext`) bind to column tags, protecting data even if queried interactively.

---

## How to Run the Local Simulation

A standalone simulation runner is included in `simulation/run_simulation.py`. It requires only standard Python 3 and runs without needing a live Databricks cluster:

```bash
cd c:\Users\User\Desktop\DBX_data_contract_local
python simulation/run_simulation.py
```

### What the Simulation Verifies:
1. Validates YAML data contract parsing.
2. Ingests raw landing data with intentional anomalies.
3. Fires Bronze rules: sends rows with null order codes or invalid timestamps to Quarantine.
4. Fires Silver rules: captures negative amounts/quantities and invalid countries into Silver Quarantine.
5. Performs CLS masking and hashing on PII fields.
6. Models Gold facts and aggregates Gold Mart with `rls_scope_key`.
7. Resolves the 5-stage User Management SCD2 chain.
8. Evaluates RLS for 8 test personas (Superuser, Converse Buyer, Planet Sports Analyst, Country Head, Inactive Employee, Disallowed Domain, and Unauthorized User).

