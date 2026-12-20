# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 – User Management Resolution (SCD2 – FSD 6.14.3.2)
# MAGIC
# MAGIC 5-stage pipeline that curates users & grants, validates corporate domains,
# MAGIC expands `ALL` wildcards, deduplicates, and writes the serving-layer user-scope
# MAGIC access table.

# COMMAND ----------

import sys, os

_nb_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else "/Workspace/Shared/DBX_data_contract_local/jobs"
sys.path.insert(0, os.path.join(_nb_dir, ".."))

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, BooleanType

# COMMAND ----------

CATALOG = "map_pulse_maa_digital_prod"

ALLOWED_CORPORATE_DOMAINS = ["map.co.id", "insignia.co.id", "mitra.co.id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Resolution Function

# COMMAND ----------

def run_user_management_resolution(spark):
    """
    5-stage SCD2 user management resolution.

    Returns
    -------
    expanded_df : DataFrame
        The final deduplicated user-scope access table written to
        user_management.maa_digital_serving_user_scope_access_current.
    """

    # ----------------------------------------------------------------
    # Stage 1-2 : Curate users with corporate domain validation
    # ----------------------------------------------------------------
    users_raw = spark.table(f"{CATALOG}.landing.maa_digital_landing_users_raw")

    domain_pattern = "|".join([d.replace(".", "\\.") for d in ALLOWED_CORPORATE_DOMAINS])
    domain_regex = f"^[^@]+@({domain_pattern})$"

    users_curated = (
        users_raw
        .withColumn("email_lower", F.lower(F.trim(F.col("user_email"))))
        .withColumn("is_corporate_domain", F.col("email_lower").rlike(domain_regex))
    )

    print(f"[STAGE 1-2] Users loaded: {users_curated.count()}")
    print(f"[STAGE 1-2] Corporate domain users: {users_curated.filter(F.col('is_corporate_domain')).count()}")

    # ----------------------------------------------------------------
    # Stage 1-2 : Curate grants with auto-derived deactivation
    #             (offboarding safety net)
    # ----------------------------------------------------------------
    grants_raw = spark.table(f"{CATALOG}.landing.maa_digital_landing_access_scope_raw")

    grants_with_user = grants_raw.alias("g").join(
        users_curated.alias("u"),
        F.col("g.user_email") == F.col("u.user_email"),
        "inner",
    ).select(
        F.col("g.user_email"),
        F.col("u.display_name"),
        F.col("u.role_code"),
        F.col("u.department"),
        F.col("u.is_active"),
        F.col("u.is_superuser"),
        F.col("u.is_corporate_domain"),
        F.col("g.brand_code"),
        F.col("g.concept_code"),
        F.col("g.country_code"),
    )

    grants_curated = grants_with_user.withColumn(
        "is_active",
        F.when(~F.col("is_corporate_domain"), F.lit(False)).otherwise(F.col("is_active")),
    )

    print(f"[STAGE 1-2] Grants after join & offboarding safety-net: {grants_curated.count()}")

    # ----------------------------------------------------------------
    # Stage 3-4 : Filter active eligible, expand ALL wildcards
    # ----------------------------------------------------------------
    active_grants = grants_curated.filter(
        (F.col("is_active") == True) & (F.col("is_corporate_domain") == True)
    )

    print(f"[STAGE 3-4] Active + corporate grants to expand: {active_grants.count()}")

    dim_bcc = spark.table(f"{CATALOG}.gold.dim_brand_concept_country")

    def _expand_wildcards(grants_df, dim_df):
        """Expand ALL wildcards against dim_brand_concept_country."""
        expanded = (
            grants_df.alias("g")
            .crossJoin(dim_df.alias("d"))
            .filter(
                ((F.col("g.brand_code") == "ALL") | (F.col("g.brand_code") == F.col("d.brand_code")))
                & ((F.col("g.concept_code") == "ALL") | (F.col("g.concept_code") == F.col("d.concept_code")))
                & ((F.col("g.country_code") == "ALL") | (F.col("g.country_code") == F.col("d.country_code")))
            )
            .select(
                F.col("g.user_email"),
                F.col("g.display_name"),
                F.col("g.role_code"),
                F.col("g.department"),
                F.col("g.is_active"),
                F.col("g.is_superuser"),
                F.col("d.brand_code").alias("brand_code"),
                F.col("d.concept_code").alias("concept_code"),
                F.col("d.country_code").alias("country_code"),
                F.col("d.scope_key"),
            )
        )
        return expanded

    expanded_df = _expand_wildcards(active_grants, dim_bcc)

    print(f"[STAGE 3-4] Expanded rows (before dedup): {expanded_df.count()}")

    # ----------------------------------------------------------------
    # Stage 5 : Deduplicate and overwrite serving table
    # ----------------------------------------------------------------
    expanded_df = expanded_df.withColumn("resolved_at", F.current_timestamp())

    expanded_df = expanded_df.dropDuplicates(
        ["user_email", "brand_code", "concept_code", "country_code"]
    )

    target_table = f"{CATALOG}.user_management.maa_digital_serving_user_scope_access_current"

    expanded_df.write.format("delta").mode("overwrite").saveAsTable(target_table)

    final_count = spark.table(target_table).count()
    print(f"[STAGE 5] Deduplicated & written to {target_table}: {final_count} rows.")

    return expanded_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute

# COMMAND ----------

if "spark" in globals():
    _result = run_user_management_resolution(spark)

# COMMAND ----------

if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("01_user_management_resolution") \
        .getOrCreate()
    run_user_management_resolution(spark)
    spark.stop()
