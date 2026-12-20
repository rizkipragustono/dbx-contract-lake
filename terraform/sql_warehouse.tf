# =============================================================================
# sql_warehouse.tf
# Databricks SQL Warehouse for Gold Mart BI Serving & RLS Testing
# =============================================================================

resource "databricks_sql_endpoint" "sql_warehouse" {
  count = var.create_sql_warehouse ? 1 : 0

  name                      = var.sql_warehouse_name
  cluster_size              = "2X-Small"
  max_num_clusters          = 1
  auto_stop_mins            = 15
  warehouse_type            = "PRO"
  enable_serverless_compute = true

  tags {
    custom_tags {
      key   = "Project"
      value = "MAP_Pulse_MAA_Digital_Commerce"
    }
  }
}

output "sql_warehouse_id" {
  description = "ID of the provisioned Databricks SQL Warehouse"
  value       = try(databricks_sql_endpoint.sql_warehouse[0].id, "N/A")
}

