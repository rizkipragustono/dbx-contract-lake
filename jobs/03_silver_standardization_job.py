# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 – Silver Standardization with CLS PII Tokenization (FSD 6.14.3.3)
# MAGIC
# MAGIC Reads valid bronze records, derives standard business columns,
# MAGIC tokenizes PII via SHA-256 hashing, applies silver-layer DQ rules,
# MAGIC and routes valid/quarantine rows.

# COMMAND ----------

import sys, os
from datetime import datetime

_nb_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else "/Workspace/Shared/DBX_data_contract_local/jobs"
sys.path.insert(0, os.path.join(_nb_dir, ".."))

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

# COMMAND ----------

from core.dq_framework import (
    prepare_layer_rules,
    apply_row_quality_flags,
    add_quarantine_envelope,
    extract_anomaly_events,
    validate_batch_not_empty,
)

# COMMAND ----------

CATALOG = "map_pulse_maa_digital_prod"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Standardization Function

# COMMAND ----------

def run_silver_standardization(spark, run_id="RUN_JOB_001"):
    """
    Silver standardization: bronze (valid) -> derive -> tokenize PII
    -> DQ -> silver / quarantine / anomaly events.

    Returns
    -------
    (valid_df, invalid_df) : tuple[DataFrame, DataFrame]
    """

    # ----------------------------------------------------------------
    # 1. Read valid bronze records
    # ----------------------------------------------------------------
    bronze_df = spark.table(f"{CATALOG}.bronze.codex_oms_transaction_detail_codex")
    bronze_valid = bronze_df.filter(F.col("is_quarantined") == False)

    validate_batch_not_empty(bronze_valid, "bronze.codex_oms_transaction_detail_codex (valid)")

    print(f"[SILVER] Valid bronze rows read: {bronze_valid.count()}")

    # ----------------------------------------------------------------
    # 2. Derive standard business columns
    # ----------------------------------------------------------------
    now = datetime.utcnow()

    derived_df = (
        bronze_valid
        .withColumn(
            "order_item_code",
            F.concat_ws("-", F.col("order_code"), F.col("item_code")),
        )
        .withColumn(
            "order_timestamp",
            F.to_timestamp(F.col("source_timestamp")),
        )
        .withColumn(
            "business_date",
            F.to_date(F.col("source_timestamp")),
        )
        .withColumn(
            "net_paid_amount",
            F.coalesce(F.col("net_paid_amount"), F.lit(0.0)),
        )
    )

    # ----------------------------------------------------------------
    # 3. CLS PII tokenization
    # ----------------------------------------------------------------
    tokenized_df = (
        derived_df
        .withColumn(
            "customer_email_hash",
            F.sha2(F.lower(F.trim(F.coalesce(F.col("customer_email"), F.lit("")))), 256),
        )
        .withColumn(
            "customer_email_domain",
            F.regexp_extract(F.col("customer_email"), r"@(.+)$", 1),
        )
        .withColumn(
            "customer_phone_hash",
            F.sha2(F.regexp_replace(F.coalesce(F.col("customer_phone"), F.lit("")), r"[^\d]", ""), 256),
        )
    )

    # ----------------------------------------------------------------
    # 4. Drop raw PII columns
    # ----------------------------------------------------------------
    pii_columns_to_drop = [
        "customer_email",
        "customer_phone",
        "cancel_remark",
        "_ingest_file_name",
        "_ingest_timestamp",
    ]
    existing_cols = set(tokenized_df.columns)
    cols_to_drop = [c for c in pii_columns_to_drop if c in existing_cols]
    cleaned_df = tokenized_df.drop(*cols_to_drop)

    # ----------------------------------------------------------------
    # 5. Select silver columns
    # ----------------------------------------------------------------
    silver_df = cleaned_df.select(
        "order_item_code",
        "order_code",
        "item_code",
        "order_timestamp",
        "business_date",
        "brand_code",
        "concept_code",
        "country_code",
        "quantity",
        "item_price",
        "net_paid_amount",
        "order_status",
        "customer_email_hash",
        "customer_email_domain",
        "customer_phone_hash",
        "business_key_hash",
        "run_id",
        F.lit(now).cast(TimestampType()).alias("processed_timestamp"),
        "source_system",
    )

    # ----------------------------------------------------------------
    # 6. Apply silver DQ rules
    # ----------------------------------------------------------------
    silver_rules = prepare_layer_rules(spark, contract=None, layer="silver", catalog=CATALOG)
    flagged_df = apply_row_quality_flags(silver_df, silver_rules)

    valid_df = flagged_df.filter(F.col("is_quarantined") == False)
    invalid_df = flagged_df.filter(F.col("is_quarantined") == True)

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()
    print(f"[SILVER] Valid: {valid_count}, Quarantined: {invalid_count}")

    # ----------------------------------------------------------------
    # 7. Write valid to silver
    # ----------------------------------------------------------------
    valid_df.write.format("delta").mode("append").saveAsTable(
        f"{CATALOG}.silver.fct_oms_order_item"
    )
    print(f"[SILVER] Written {valid_count} rows to silver.fct_oms_order_item")

    # ----------------------------------------------------------------
    # 8. Write quarantined rows
    # ----------------------------------------------------------------
    if invalid_count > 0:
        quarantine_df = add_quarantine_envelope(invalid_df)
        quarantine_df.write.format("delta").mode("append").saveAsTable(
            f"{CATALOG}.quarantine.silver_fct_oms_order_item"
        )
        print(f"[SILVER] Written {invalid_count} rows to quarantine.silver_fct_oms_order_item")

    # ----------------------------------------------------------------
    # 9. Write anomaly events
    # ----------------------------------------------------------------
    anomaly_df = extract_anomaly_events(flagged_df, silver_rules, run_id=run_id, layer="silver")
    anomaly_empty = anomaly_df.isEmpty() if hasattr(anomaly_df, "isEmpty") else (anomaly_df.limit(1).count() == 0)
    if not anomaly_empty:
        anomaly_df.write.format("delta").mode("append").saveAsTable(
            f"{CATALOG}.governance.dq_anomaly_event"
        )
        anomaly_count = anomaly_df.count()
        print(f"[SILVER] Written {anomaly_count} anomaly events to governance.dq_anomaly_event")

    return (valid_df, invalid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute

# COMMAND ----------

if "spark" in globals():
    _valid, _invalid = run_silver_standardization(spark)

# COMMAND ----------

if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("03_silver_standardization") \
        .getOrCreate()
    run_silver_standardization(spark)
    spark.stop()
