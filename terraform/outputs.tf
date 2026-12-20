# =============================================================================
# outputs.tf
# Outputs & Next Steps
# =============================================================================

output "workspace_root_path" {
  description = "Databricks Workspace path where contracts and code are deployed"
  value       = var.workspace_dir
}

output "orchestrator_notebook_path" {
  description = "Databricks Workspace path to the Master Orchestrator Notebook"
  value       = "${var.workspace_dir}/notebooks/master_pipeline_orchestrator"
}

output "cluster_id" {
  description = "Active cluster ID used for compute"
  value       = local.cluster_id != "" ? local.cluster_id : "No cluster provisioned (using existing)"
}

output "catalog_name" {
  description = "Provisioned Unity Catalog name"
  value       = var.catalog_name
}

output "workflow_job_id" {
  description = "ID of the provisioned Databricks Workflow Job"
  value       = try(databricks_job.medallion_pipeline[0].id, "N/A")
}

output "instructions" {
  description = "Quick next steps to run the simulation"
  value       = <<EOT
--------------------------------------------------------------------------------
DEPLOYMENT SUCCESSFUL TO ${var.databricks_host}!
--------------------------------------------------------------------------------
Unity Catalog: ${var.catalog_name}
8 Medallion Schemas: landing, bronze, silver, gold, gold_mart, quarantine, user_management, governance

HOW TO RUN:
Option 1: Via Databricks Workflows (Automated Job)
  1. Open ${var.databricks_host} -> Workflows -> Jobs.
  2. Select 'MAA_Digital_Medallion_And_Governance_Pipeline'.
  3. Click 'Run now'.

Option 2: Via Master Orchestrator Notebook
  1. Open ${var.databricks_host} -> Workspace.
  2. Open: ${var.workspace_dir}/notebooks/master_pipeline_orchestrator
  3. Attach to cluster '${var.cluster_name}' and click 'Run All'.
--------------------------------------------------------------------------------
EOT
}
