# =============================================================================
# workspace_assets.tf
# Uploads Contracts, Core Framework, DDLs, Seeds, Jobs, and Simulation
# to Databricks Workspace using the Workspace API.
# =============================================================================

# Root Directory
resource "databricks_directory" "root" {
  path = var.workspace_dir
}

# Subdirectories
resource "databricks_directory" "contracts" {
  path       = "${var.workspace_dir}/contracts"
  depends_on = [databricks_directory.root]
}

resource "databricks_directory" "core" {
  path       = "${var.workspace_dir}/core"
  depends_on = [databricks_directory.root]
}

resource "databricks_directory" "ddl" {
  path       = "${var.workspace_dir}/ddl"
  depends_on = [databricks_directory.root]
}

resource "databricks_directory" "seeds" {
  path       = "${var.workspace_dir}/seeds"
  depends_on = [databricks_directory.root]
}

resource "databricks_directory" "jobs" {
  path       = "${var.workspace_dir}/jobs"
  depends_on = [databricks_directory.root]
}

resource "databricks_directory" "simulation" {
  path       = "${var.workspace_dir}/simulation"
  depends_on = [databricks_directory.root]
}

# -----------------------------------------------------------------------------
# CONTRACTS
# -----------------------------------------------------------------------------
resource "databricks_workspace_file" "contract_yaml" {
  source     = "${path.module}/../contracts/bronze_gtech_oms_transaction_detail.yaml"
  path       = "${var.workspace_dir}/contracts/bronze_gtech_oms_transaction_detail.yaml"
  depends_on = [databricks_directory.contracts]
}

# -----------------------------------------------------------------------------
# CORE MODULES
# -----------------------------------------------------------------------------
resource "databricks_workspace_file" "core_parser" {
  source     = "${path.module}/../core/contract_parser.py"
  path       = "${var.workspace_dir}/core/contract_parser.py"
  depends_on = [databricks_directory.core]
}

resource "databricks_workspace_file" "core_dq_framework" {
  source     = "${path.module}/../core/dq_framework.py"
  path       = "${var.workspace_dir}/core/dq_framework.py"
  depends_on = [databricks_directory.core]
}

# -----------------------------------------------------------------------------
# DDL SCRIPTS
# -----------------------------------------------------------------------------
resource "databricks_workspace_file" "ddl_00" {
  source     = "${path.module}/../ddl/00_init_catalogs_and_schemas.sql"
  path       = "${var.workspace_dir}/ddl/00_init_catalogs_and_schemas.sql"
  depends_on = [databricks_directory.ddl]
}

resource "databricks_workspace_file" "ddl_01" {
  source     = "${path.module}/../ddl/01_medallion_tables.sql"
  path       = "${var.workspace_dir}/ddl/01_medallion_tables.sql"
  depends_on = [databricks_directory.ddl]
}

resource "databricks_workspace_file" "ddl_02" {
  source     = "${path.module}/../ddl/02_user_management_tables.sql"
  path       = "${var.workspace_dir}/ddl/02_user_management_tables.sql"
  depends_on = [databricks_directory.ddl]
}

resource "databricks_workspace_file" "ddl_03" {
  source     = "${path.module}/../ddl/03_governance_tags_and_policies.sql"
  path       = "${var.workspace_dir}/ddl/03_governance_tags_and_policies.sql"
  depends_on = [databricks_directory.ddl]
}

# -----------------------------------------------------------------------------
# SEED SCRIPTS
# -----------------------------------------------------------------------------
resource "databricks_workspace_file" "seed_dq_rules" {
  source     = "${path.module}/../seeds/seed_dq_rules.sql"
  path       = "${var.workspace_dir}/seeds/seed_dq_rules.sql"
  depends_on = [databricks_directory.seeds]
}

resource "databricks_workspace_file" "seed_user_management" {
  source     = "${path.module}/../seeds/seed_user_management.sql"
  path       = "${var.workspace_dir}/seeds/seed_user_management.sql"
  depends_on = [databricks_directory.seeds]
}

resource "databricks_workspace_file" "seed_sample_landing_data" {
  source     = "${path.module}/../seeds/seed_sample_landing_data.sql"
  path       = "${var.workspace_dir}/seeds/seed_sample_landing_data.sql"
  depends_on = [databricks_directory.seeds]
}

# -----------------------------------------------------------------------------
# JOB NOTEBOOKS (Each is both a Databricks notebook and standalone script)
# -----------------------------------------------------------------------------
resource "databricks_notebook" "job_00_init" {
  source     = "${path.module}/../jobs/00_init_schemas_and_seeds_job.py"
  path       = "${var.workspace_dir}/jobs/00_init_schemas_and_seeds_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_01_user_mgmt" {
  source     = "${path.module}/../jobs/01_user_management_resolution_job.py"
  path       = "${var.workspace_dir}/jobs/01_user_management_resolution_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_02_bronze" {
  source     = "${path.module}/../jobs/02_bronze_ingestion_job.py"
  path       = "${var.workspace_dir}/jobs/02_bronze_ingestion_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_03_silver" {
  source     = "${path.module}/../jobs/03_silver_standardization_job.py"
  path       = "${var.workspace_dir}/jobs/03_silver_standardization_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_04_gold" {
  source     = "${path.module}/../jobs/04_gold_modeling_job.py"
  path       = "${var.workspace_dir}/jobs/04_gold_modeling_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_05_mart" {
  source     = "${path.module}/../jobs/05_gold_mart_serving_job.py"
  path       = "${var.workspace_dir}/jobs/05_gold_mart_serving_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_06_uat" {
  source     = "${path.module}/../jobs/06_uat_governance_verification_job.py"
  path       = "${var.workspace_dir}/jobs/06_uat_governance_verification_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

resource "databricks_notebook" "job_master" {
  source     = "${path.module}/../jobs/master_pipeline_orchestrator_job.py"
  path       = "${var.workspace_dir}/jobs/master_pipeline_orchestrator_job"
  language   = "PYTHON"
  depends_on = [databricks_directory.jobs]
}

# -----------------------------------------------------------------------------
# SIMULATION SCRIPT
# -----------------------------------------------------------------------------
resource "databricks_workspace_file" "sim_script" {
  source     = "${path.module}/../simulation/run_simulation.py"
  path       = "${var.workspace_dir}/simulation/run_simulation.py"
  depends_on = [databricks_directory.simulation]
}
