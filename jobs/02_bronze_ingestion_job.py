# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 – Bronze Ingestion with Data Contract Parsing
# MAGIC
# MAGIC Reads raw landing data, applies the bronze data-contract DQ rules,
# MAGIC routes valid rows to bronze and quarantine/anomaly rows to their
# MAGIC respective tables.

# COMMAND ----------

import sys, os, uuid
from datetime import datetime

_nb_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else "/Workspace/Shared/DBX_data_contract_local/jobs"
sys.path.insert(0, os.path.join(_nb_dir, ".."))

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

# COMMAND ----------

from core.contract_parser import load_contract
from core.dq_framework import (
    prepare_layer_rules,
    apply_row_quality_flags,
    add_quarantine_envelope,
    extract_anomaly_events,
    validate_required_columns,
    validate_batch_not_empty,
)

# COMMAND ----------

CATALOG = "map_pulse_maa_digital_prod"
CONTRACT_PATH = os.path.join(_nb_dir, "..", "contracts", "bronze_gtech_oms_transaction_detail.yaml")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Ingestion Function

# COMMAND ----------

def run_bronze_ingestion(spark, run_id="RUN_JOB_001"):
    """
    Bronze ingestion: landing -> DQ -> bronze / quarantine / anomaly events.

    Returns
    -------
    (valid_df, invalid_df) : tuple[DataFrame, DataFrame]
    """

    # ----------------------------------------------------------------
    # 1. Load contract & prepare rules
    # ----------------------------------------------------------------
    contract = load_contract(CONTRACT_PATH)
    bronze_rules = prepare_layer_rules(spark, contract, layer="bronze", catalog=CATALOG)

    print(f"[BRONZE] Loaded contract. Rules for bronze layer: {len(bronze_rules) if isinstance(bronze_rules, list) else bronze_rules.count()}")

    # ----------------------------------------------------------------
    # 2. Read landing
    # ----------------------------------------------------------------
    landing_df = spark.table(f"{CATALOG}.landing.oms_transaction_detail_raw")

    validate_batch_not_empty(landing_df, "landing.oms_transaction_detail_raw")

    landing_count = landing_df.count()
    print(f"[BRONZE] Landing rows read: {landing_count}")

    # ----------------------------------------------------------------
    # 3. Add metadata columns
    # ----------------------------------------------------------------
    now = datetime.utcnow()

    enriched_df = (
        landing_df
        .withColumn("run_id", F.lit(run_id))
        .withColumn("processed_timestamp", F.lit(now).cast(TimestampType()))
        .withColumn("source_system", F.lit("GTECH_OMS"))
        .withColumn(
            "business_key_hash",
            F.sha2(F.coalesce(F.col("business_key"), F.lit("")), 256),
        )
        .withColumn("valid_from", F.lit(now).cast(TimestampType()))
        .withColumn("valid_to", F.lit(None).cast(TimestampType()))
        .withColumn("is_current", F.lit(True))
    )

    # ----------------------------------------------------------------
    # 4. Validate required columns from contract
    # ----------------------------------------------------------------
    validate_required_columns(enriched_df, contract)

    # ----------------------------------------------------------------
    # 5. Apply DQ row-level quality flags
    # ----------------------------------------------------------------
    flagged_df = apply_row_quality_flags(enriched_df, bronze_rules)

    # ----------------------------------------------------------------
    # 6. Split valid / quarantine
    # ----------------------------------------------------------------
    valid_df = flagged_df.filter(F.col("is_quarantined") == False)
    invalid_df = flagged_df.filter(F.col("is_quarantined") == True)

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()
    print(f"[BRONZE] Valid: {valid_count}, Quarantined: {invalid_count}")

    # ----------------------------------------------------------------
    # 7. Write valid to bronze
    # ----------------------------------------------------------------
    valid_df.write.format("delta").mode("append").saveAsTable(
        f"{CATALOG}.bronze.codex_oms_transaction_detail_codex"
    )
    print(f"[BRONZE] Written {valid_count} rows to bronze.codex_oms_transaction_detail_codex")

    # ----------------------------------------------------------------
    # 8. Write quarantined rows
    # ----------------------------------------------------------------
    if invalid_count > 0:
        quarantine_df = add_quarantine_envelope(invalid_df)
        quarantine_df.write.format("delta").mode("append").saveAsTable(
            f"{CATALOG}.quarantine.bronze_codex_oms_transaction_detail_codex"
        )
        print(f"[BRONZE] Written {invalid_count} rows to quarantine.bronze_codex_oms_transaction_detail_codex")

    # ----------------------------------------------------------------
    # 9. Write anomaly events to governance
    # ----------------------------------------------------------------
    anomaly_df = extract_anomaly_events(flagged_df, bronze_rules, run_id=run_id, layer="bronze")
    anomaly_empty = anomaly_df.isEmpty() if hasattr(anomaly_df, "isEmpty") else (anomaly_df.limit(1).count() == 0)
    if not anomaly_empty:
        anomaly_df.write.format("delta").mode("append").saveAsTable(
            f"{CATALOG}.governance.dq_anomaly_event"
        )
        anomaly_count = anomaly_df.count()
        print(f"[BRONZE] Written {anomaly_count} anomaly events to governance.dq_anomaly_event")

    return (valid_df, invalid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute

# COMMAND ----------

if "spark" in globals():
    _valid, _invalid = run_bronze_ingestion(spark)

# COMMAND ----------

if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("02_bronze_ingestion") \
        .getOrCreate()
    run_bronze_ingestion(spark)
    spark.stop()
