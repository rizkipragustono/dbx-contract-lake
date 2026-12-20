# =============================================================================
# compute.tf
# Single-Node Interactive Compute Cluster (Cost-Effective / Trial Friendly)
# =============================================================================

data "databricks_spark_version" "latest_lts" {
  long_term_support = true
}

data "databricks_node_type" "smallest" {
  local_disk    = true
  min_memory_gb = 8
}

resource "databricks_cluster" "sim_cluster" {
  count = var.create_cluster ? 1 : 0

  cluster_name            = var.cluster_name
  spark_version           = coalesce(var.spark_version, data.databricks_spark_version.latest_lts.id)
  node_type_id            = coalesce(var.node_type_id, data.databricks_node_type.smallest.id)
  autotermination_minutes = 30

  # Single-node configuration to minimize DBU consumption
  spark_conf = {
    "spark.databricks.cluster.profile" : "singleNode"
    "spark.master" : "local[*]"
  }

  custom_tags = {
    "ResourceClass" = "SingleNode"
    "Project"       = "MAP_Pulse_MAA_Digital_Commerce"
  }
}

locals {
  cluster_id = var.create_cluster ? try(databricks_cluster.sim_cluster[0].id, "") : var.existing_cluster_id
}
