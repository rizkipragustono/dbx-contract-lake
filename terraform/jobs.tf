# =============================================================================
# jobs.tf
# Databricks Multi-Task Workflow Job.
# Chains the Medallion & Governance Tasks in strict dependency order.
# All tasks run as notebook_task on Serverless Automated Compute
# (no cluster_id specified = Serverless).
# =============================================================================

resource "databricks_job" "medallion_pipeline" {
  count = var.enable_jobs ? 1 : 0

  name = "MAA_Digital_Medallion_And_Governance_Pipeline"

  # Task 1: Initialize Schemas, Central DQ Rules & Seeds
  task {
    task_key = "00_init_schemas_and_seeds"

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/00_init_schemas_and_seeds_job"
      source        = "WORKSPACE"
    }
  }

  # Task 2: User Access Management 5-Stage SCD2 Resolution (FSD 6.14.3.2)
  task {
    task_key = "01_user_management_resolution"

    depends_on {
      task_key = "00_init_schemas_and_seeds"
    }

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/01_user_management_resolution_job"
      source        = "WORKSPACE"
    }
  }

  # Task 3: Bronze Ingestion & Expectation Quarantine (FSD 6.12)
  task {
    task_key = "02_bronze_ingestion"

    depends_on {
      task_key = "00_init_schemas_and_seeds"
    }

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/02_bronze_ingestion_job"
      source        = "WORKSPACE"
    }
  }

  # Task 4: Silver Standardization & CLS Tokenization (FSD 6.14.3.3)
  task {
    task_key = "03_silver_standardization"

    depends_on {
      task_key = "02_bronze_ingestion"
    }

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/03_silver_standardization_job"
      source        = "WORKSPACE"
    }
  }

  # Task 5: Gold Dimensional Fact Modeling
  task {
    task_key = "04_gold_modeling"

    depends_on {
      task_key = "03_silver_standardization"
    }

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/04_gold_modeling_job"
      source        = "WORKSPACE"
    }
  }

  # Task 6: Gold Mart Serving & RLS Scope Tagging (FSD 6.14.3.2)
  task {
    task_key = "05_gold_mart_serving"

    depends_on {
      task_key = "04_gold_modeling"
    }

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/05_gold_mart_serving_job"
      source        = "WORKSPACE"
    }
  }

  # Task 7: UAT Governance & Fail-Closed ABAC Verification
  task {
    task_key = "06_uat_governance_verification"

    depends_on {
      task_key = "01_user_management_resolution"
    }
    depends_on {
      task_key = "05_gold_mart_serving"
    }

    notebook_task {
      notebook_path = "${var.workspace_dir}/jobs/06_uat_governance_verification_job"
      source        = "WORKSPACE"
    }
  }
}
