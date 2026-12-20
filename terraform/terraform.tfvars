# =============================================================================
# terraform.tfvars.example
# Copy this file to terraform.tfvars and paste your Databricks Access Token.
# =============================================================================

# Workspace URL
databricks_host = "https://dbc-fab55feb-8787.cloud.databricks.com"

# Personal Access Token (PAT)
# Generate via: Settings -> Developer -> Access tokens -> Generate new token
databricks_token = "dapic79c32e9359ec228e33f7b47a23a3ec6"

# Workspace Upload Directory
workspace_dir = "/Shared/DBX_data_contract_local"

# Compute Cluster Configuration (Serverless workspace)
create_cluster = false

# Unity Catalog Configuration
enable_unity_catalog = true
create_catalog       = false # Created via Default Storage in UI or notebook
create_schemas       = false # Initialized via notebook
catalog_name         = "map_pulse_maa_digital_prod"

# Databricks SQL Warehouse
create_sql_warehouse = false

# Databricks Multi-Task Workflow Job
enable_jobs = true
