# Databricks Terraform Deployment & Automation Guide

This guide details how to deploy the **MAP Pulse MAA Digital Commerce** Lakehouse testing ground to your Databricks Cloud workspace:
**`https://dbc-fab55feb-8787.cloud.databricks.com`**

This setup provisions **Unity Catalog**, **8 Medallion Schemas**, **6 Governed Service Principals**, a **Single-Node Compute Cluster**, a **Databricks SQL Warehouse**, and an automated **5-Task Databricks Workflow Job**.

---

### Serverless Workspace Notice

Your workspace uses **Databricks Serverless Compute** with **Default Storage enabled**:
- **Compute**: Interactive notebooks and workflows run directly on Databricks Serverless compute (`Default Interactive Compute` / `Default Automated Compute`). You do not need to configure or pay for classic EC2 VM worker nodes.
- **SQL Warehouse**: Your workspace already includes `Serverless Starter Warehouse`.
- **Unity Catalog**: The catalog `map_pulse_maa_digital_prod` and its 8 schemas are initialized using Databricks Default Storage automatically when running the Master Orchestrator Notebook.


When applied, Terraform provisions the following resources directly in your workspace:

```
                            Databricks Cloud Workspace
                    (https://dbc-fab55feb-8787.cloud.databricks.com)
                                         │
        ┌────────────────────────────────┼────────────────────────────────┐
        ▼                                ▼                                ▼
[Unity Catalog & Governance]         [Compute & Serving]         [Workflow Automation]
• map_pulse_maa_digital_prod        • Single-Node Cluster        • Multi-Task Pipeline Job:
  ├── landing                         (15.4 LTS, 30m autostop)     1. user_mgmt_resolution
  ├── bronze                        • SQL Warehouse                2. bronze_ingestion
  ├── silver                          (2X-Small, 15m autostop)     3. silver_standardization
  ├── gold                                                         4. gold_modeling
  ├── gold_mart                                                    5. gold_mart_serving
  ├── quarantine                                                 • Master Orchestrator Notebook
  ├── user_management                                            • Workspace Files (/Shared/...)
  └── governance
• 6 Governed Service Principals
```

---

## 2. Prerequisites

### A. Install Terraform CLI
If you do not have Terraform installed:
- **Windows (PowerShell with Winget or Chocolatey)**:
  ```powershell
  winget install HashiCorp.Terraform
  # or
  choco install terraform
  ```
- Verify installation:
  ```powershell
  terraform -version
  ```

### B. Generate a Personal Access Token (PAT)
1. Log in to your Databricks workspace:
   [https://dbc-fab55feb-8787.cloud.databricks.com/](https://dbc-fab55feb-8787.cloud.databricks.com/)
2. Click your profile icon in the top-right corner -> **Settings**.
3. In the sidebar under **User**, select **Developer**.
4. Next to **Access tokens**, click **Manage** -> **Generate new token**.
5. Give the token a comment (e.g., `terraform-maa-digital`) and set an expiration (e.g., 30 days).
6. Click **Generate** and copy the token string (`dapi...`).

---

## 3. Step-by-Step Deployment

### Step 1: Navigate to the Terraform Directory
Open your terminal in the terraform folder:
```powershell
cd c:\Users\User\Desktop\DBX_data_contract_local\terraform
```

### Step 2: Configure `terraform.tfvars`
Copy the pre-configured template:
```powershell
cp terraform.tfvars.example terraform.tfvars
```
Open `terraform.tfvars` and paste your token:
```hcl
databricks_host = "https://dbc-fab55feb-8787.cloud.databricks.com"
databricks_token = "dapi_YOUR_PERSONAL_ACCESS_TOKEN_HERE"

workspace_dir = "/Shared/DBX_data_contract_local"

# Compute Cluster (Single-Node for cost optimization)
create_cluster = true
cluster_name   = "maa-digital-contract-cluster"
spark_version  = "15.4.x-scala2.12"
node_type_id   = "i3.xlarge"

# Unity Catalog
enable_unity_catalog = true
catalog_name         = "map_pulse_maa_digital_prod"

# Databricks SQL Warehouse (PRO 2X-Small)
create_sql_warehouse = true
sql_warehouse_name   = "MAA-Digital-SQL-Warehouse"

# Databricks Multi-Task Workflow Job
enable_jobs = true
```

### Step 3: Initialize Terraform
Download the official `databricks/databricks` provider:
```powershell
terraform init
```

### Step 4: Preview the Execution Plan
Verify all resources to be provisioned:
```powershell
terraform plan
```
This confirms creation of:
- Catalog `map_pulse_maa_digital_prod` and the 8 schemas.
- 6 Service Principals (`corp-maa-digital-job-*`).
- Interactive Single-Node cluster and SQL Warehouse.
- Databricks Workflow Job `MAA_Digital_Medallion_And_Governance_Pipeline`.
- Workspace files under `/Shared/DBX_data_contract_local/`.

### Step 5: Apply Deployment
Deploy the infrastructure:
```powershell
terraform apply -auto-approve
```

---

## 4. How to Execute & Verify the Pipelines

Once Terraform completes, you can execute the pipeline using either of two methods:

### Method A: Run the Databricks Workflow Job (Automated Multi-Task DAG)

1. Open your workspace: [https://dbc-fab55feb-8787.cloud.databricks.com](https://dbc-fab55feb-8787.cloud.databricks.com)
2. In the left navigation, click **Workflows** -> **Jobs**.
3. Select the job: **`MAA_Digital_Medallion_And_Governance_Pipeline`** (Job ID: `208799631448555`).
4. Click **Run now**.
5. Observe the 7 modular tasks executing in dependency order on Databricks Serverless Automated Compute:
   - `00_init_schemas_and_seeds`: Creates catalog, 8 schemas, tables, and seeds initial DQ rules and landing drops.
   - `01_user_management_resolution`: Resolves 5-stage SCD2 user entitlements, enforces corporate domain allowlists, and applies offboarding safety nets.
   - `02_bronze_ingestion`: Validates Data Contract, parses schema/blocks, routes valid rows to Bronze and defectives to Bronze Quarantine.
   - `03_silver_standardization`: Performs PII SHA-256 tokenization (CLS) and Silver DQ checks, routing defects to Silver Quarantine.
   - `04_gold_modeling`: Conforms analytical facts, date keys, surrogate keys, and strictly enforces brand/concept/country scope columns.
   - `05_gold_mart_serving`: Aggregates BI metrics, derives composite `rls_scope_key`, and applies Unity Catalog governed tags.
   - `06_uat_governance_verification`: Automated fail-closed verification across all 6 personas, asserting strict zero-leakage security.

---

### Method B: Run Individual Layer Notebooks (Interactive)

Each medallion layer is independently available as a modular notebook under:
```
Workspace -> Shared -> DBX_data_contract_local -> notebooks -> layers/
```
- `00_init_schemas_and_seeds`
- `01_user_management_resolution`
- `02_bronze_ingestion`
- `03_silver_standardization`
- `04_gold_modeling`
- `05_gold_mart_serving`
- `06_uat_governance_verification`

You can attach to **Serverless Interactive Compute** and run any layer notebook individually to inspect intermediate DataFrames, error logs, and quarantine envelopes.

---

### Method C: Run via Master Orchestrator Notebook (Monolithic)

If you prefer running everything in a single interactive session:
1. In the sidebar, click **Workspace**.
2. Navigate to:
   ```
   Workspace -> Shared -> DBX_data_contract_local -> notebooks -> master_pipeline_orchestrator
   ```
3. Attach to Serverless Interactive Compute and click **Run All**.
5. The notebook will:
   - Verify `map_pulse_maa_digital_prod` and all 8 schemas.
   - Parse the YAML Data Contract.
   - Seed DQ rules into `gold.dq_rule` and raw data into `landing.oms_transaction_detail_raw`.
   - Run the Bronze, Silver, Gold, Mart, and User Management jobs.
   - Display interactive UAT persona query tables directly in the output cells.

---

### Method C: Test ABAC Row-Level Security in Databricks SQL

1. In the sidebar, click **SQL Editor**.
2. Select **`MAA-Digital-SQL-Warehouse`** in the warehouse dropdown.
3. Run the impersonation queries to test the fail-closed RLS filter:

```sql
USE CATALOG map_pulse_maa_digital_prod;

-- 1. Test Superuser (Sees 100% of rows across all brands and concepts)
EXECUTE AS USER 'admin.user@map.co.id';
SELECT rls_scope_key, total_orders, total_units_sold, net_sales_amount
FROM gold_mart.mart_omnichannel_sales_performance;

-- 2. Test Converse Buyer (ONLY sees CONVERSE|SPORT_STATION|ID)
EXECUTE AS USER 'converse.buyer@map.co.id';
SELECT rls_scope_key, total_orders, total_units_sold, net_sales_amount
FROM gold_mart.mart_omnichannel_sales_performance;

-- 3. Test Planet Sports Analyst (Sees all brands in Planet Sports ID)
EXECUTE AS USER 'planet.analyst@map.co.id';
SELECT rls_scope_key, total_orders, total_units_sold, net_sales_amount
FROM gold_mart.mart_omnichannel_sales_performance;

-- 4. Test Offboarding Safety Net (Terminated staff -> 0 rows returned, Fail-Closed)
EXECUTE AS USER 'former.employee@map.co.id';
SELECT * FROM gold_mart.mart_omnichannel_sales_performance;

-- 5. Test Corporate Email Allowlist Rejection (external gmail -> 0 rows returned)
EXECUTE AS USER 'external.contractor@gmail.com';
SELECT * FROM gold_mart.mart_omnichannel_sales_performance;

-- Revert impersonation
REVERT;
```

---

## 5. Teardown / Cleanup

To destroy all provisioned infrastructure (catalog, schemas, cluster, SQL warehouse, jobs, and workspace files):

```powershell
terraform destroy -auto-approve
```

---

## 6. Troubleshooting FAQ

### 1. `Error: User is not authorized to create catalog`
- **Cause**: The user account generating the PAT does not have Unity Catalog `CREATE CATALOG` privilege on the metastore.
- **Fix**: In Databricks, go to **Catalog Explorer** -> Click the Metastore name in the top breadcrumb -> **Permissions** -> Grant `CREATE CATALOG` to your user account, or run as a Metastore Admin.

### 2. `Error: token invalid or expired (401 Unauthorized)`
- **Cause**: The token in `terraform.tfvars` is mistyped or expired.
- **Fix**: Re-generate a token from **Settings -> Developer -> Access tokens** and update `databricks_token`.

### 3. `Error: Node type 'i3.xlarge' not available`
- **Cause**: Cloud provider quota or region constraint for that specific VM type.
- **Fix**: Update `node_type_id` in `terraform.tfvars` to an instance family available in your region (e.g. `m5d.large` for AWS or `Standard_D4ds_v5` for Azure).
