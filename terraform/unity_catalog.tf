# =============================================================================
# unity_catalog.tf
# Unity Catalog, 8 Medallion Schemas, Service Principals, and Object Grants
# Aligned with MAA BigQuery Migration FSD Sections 5.2, 6.12, and 6.14
# =============================================================================

# -----------------------------------------------------------------------------
# 1. CATALOG: map_pulse_maa_digital_prod
# -----------------------------------------------------------------------------
resource "databricks_catalog" "maa_catalog" {
  count   = var.enable_unity_catalog && var.create_catalog ? 1 : 0
  name    = var.catalog_name
  comment = "Target Unity Catalog for MAP Pulse MAA Digital Commerce Lakehouse"
}

# -----------------------------------------------------------------------------
# 2. 8 MEDALLION & GOVERNANCE SCHEMAS
# -----------------------------------------------------------------------------
locals {
  schemas = {
    landing = {
      comment = "Transient unstandardized raw source drops; contains unmasked PII"
    }
    bronze = {
      comment = "Source-aligned Delta tables with run metadata and quality flags"
    }
    silver = {
      comment = "Standardized enterprise business entities; PII masked, keys hashed"
    }
    gold = {
      comment = "Conformed analytical dimensional facts and dimensions; contains central dq_rule table"
    }
    gold_mart = {
      comment = "BI and analytical serving layer; protected by ABAC schema-level RLS policy"
    }
    quarantine = {
      comment = "Quarantined defective records with audit envelope and failure reasons"
    }
    user_management = {
      comment = "Security entitlement store and 5-stage RLS resolution chain"
    }
    governance = {
      comment = "Data quality anomaly event repository and governance audit store"
    }
  }
}

resource "databricks_schema" "schemas" {
  for_each     = var.enable_unity_catalog && var.create_schemas ? local.schemas : {}
  catalog_name = var.catalog_name
  name         = each.key
  comment      = each.value.comment
  depends_on   = [databricks_catalog.maa_catalog]
}

# -----------------------------------------------------------------------------
# 3. 6 GOVERNED SERVICE PRINCIPALS (FSD 6.14.3.2)
# -----------------------------------------------------------------------------
locals {
  service_principals = toset([
    "corp-maa-digital-job-ingest-executor",
    "corp-maa-digital-job-transform-executor",
    "corp-maa-digital-job-mart-executor",
    "corp-maa-digital-job-activation-executor",
    "corp-maa-digital-job-governance-executor",
    "corp-maa-digital-job-bi-executor"
  ])
}

resource "databricks_service_principal" "pipeline_sp" {
  for_each     = var.enable_unity_catalog ? local.service_principals : toset([])
  display_name = each.value
}

# -----------------------------------------------------------------------------
# 4. BASE PRIVILEGES ON CATALOG
# -----------------------------------------------------------------------------
resource "databricks_grant" "catalog_base_grant" {
  count      = var.enable_unity_catalog && var.create_catalog ? 1 : 0
  catalog    = var.catalog_name
  principal  = "account users"
  privileges = ["USE_CATALOG"]
  depends_on = [databricks_catalog.maa_catalog]
}
