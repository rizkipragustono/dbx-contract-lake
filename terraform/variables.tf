# =============================================================================
# variables.tf
# Configuration variables for Databricks Workspace (dbc-fab55feb-8787.cloud.databricks.com)
# =============================================================================

variable "databricks_host" {
  description = "The URL of the Databricks workspace"
  type        = string
  default     = "https://dbc-fab55feb-8787.cloud.databricks.com"
}

variable "databricks_token" {
  description = "Databricks Personal Access Token (PAT)"
  type        = string
  sensitive   = true
}

variable "workspace_dir" {
  description = "Target root directory in the Databricks Workspace to upload contracts, code, and jobs"
  type        = string
  default     = "/Shared/DBX_data_contract_local"
}

# -----------------------------------------------------------------------------
# COMPUTE SETTINGS
# -----------------------------------------------------------------------------
variable "create_cluster" {
  description = "Whether to provision an interactive single-node cluster via Terraform. Set to false on Serverless-only workspaces."
  type        = bool
  default     = false
}

variable "existing_cluster_id" {
  description = "Existing cluster ID to attach jobs/notebooks to (used if create_cluster is false)"
  type        = string
  default     = ""
}

variable "cluster_name" {
  description = "Name for the provisioned compute cluster"
  type        = string
  default     = "maa-digital-contract-cluster"
}

variable "spark_version" {
  description = "Runtime Spark version for the cluster"
  type        = string
  default     = "15.4.x-scala2.12"
}

variable "node_type_id" {
  description = "Worker and driver node instance type"
  type        = string
  default     = "m5d.large" # General-purpose low-cost instance
}

# -----------------------------------------------------------------------------
# UNITY CATALOG & GOVERNANCE SETTINGS
# -----------------------------------------------------------------------------
variable "enable_unity_catalog" {
  description = "Whether to provision Unity Catalog resources (Service Principals, Grants)"
  type        = bool
  default     = true
}

variable "create_catalog" {
  description = "Whether to create the catalog via Terraform API. Set to false if Default Storage is enabled on your metastore (create catalog via UI or notebook with Default Storage)."
  type        = bool
  default     = false
}

variable "create_schemas" {
  description = "Whether to create the 8 schemas via Terraform. Set to false if initializing schemas via the orchestrator notebook."
  type        = bool
  default     = false
}

variable "catalog_name" {
  description = "Target Unity Catalog name"
  type        = string
  default     = "map_pulse_maa_digital_prod"
}

# -----------------------------------------------------------------------------
# SQL WAREHOUSE & WORKFLOW JOBS
# -----------------------------------------------------------------------------
variable "create_sql_warehouse" {
  description = "Whether to create a Databricks SQL Warehouse. Set to false to use your existing Serverless Starter Warehouse."
  type        = bool
  default     = false
}

variable "sql_warehouse_name" {
  description = "Name of the SQL Warehouse"
  type        = string
  default     = "MAA-Digital-SQL-Warehouse"
}

variable "enable_jobs" {
  description = "Whether to provision a Databricks Workflow Job via Terraform. Set to false on Serverless workspaces (use orchestrator notebook)."
  type        = bool
  default     = false
}
