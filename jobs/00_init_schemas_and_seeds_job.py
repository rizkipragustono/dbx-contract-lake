# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 00 – Idempotent Schema & Seed Initialization
# MAGIC
# MAGIC Initializes the `map_pulse_maa_digital_prod` catalog with all required schemas,
# MAGIC seed / reference tables, and empty target Delta tables.

# COMMAND ----------

import sys, os

_nb_dir = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else "/Workspace/Shared/DBX_data_contract_local/jobs"
sys.path.insert(0, os.path.join(_nb_dir, ".."))

# COMMAND ----------

CATALOG = "map_pulse_maa_digital_prod"

SCHEMAS = [
    "landing",
    "bronze",
    "silver",
    "gold",
    "gold_mart",
    "quarantine",
    "user_management",
    "governance",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper – run DDL safely

# COMMAND ----------

def _sql(spark, stmt):
    """Execute a SQL statement, stripping any trailing semicolons."""
    spark.sql(stmt.rstrip(";"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main initialisation function

# COMMAND ----------

def init_schemas_and_seeds(spark):
    """Idempotently create catalog, schemas, seed data, and target tables."""

    # ------------------------------------------------------------------
    # 1. Catalog & schemas
    # ------------------------------------------------------------------
    _sql(spark, f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
    _sql(spark, f"USE CATALOG {CATALOG}")
    for schema in SCHEMAS:
        _sql(spark, f"CREATE SCHEMA IF NOT EXISTS {schema}")

    # ------------------------------------------------------------------
    # 2. gold.dim_brand_concept_country  (7 scope combinations)
    # ------------------------------------------------------------------
    _sql(spark, f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.gold.dim_brand_concept_country (
            brand_code        STRING,
            concept_code      STRING,
            country_code      STRING,
            scope_key         STRING
        )
        USING DELTA
    """)

    dim_rows = [
        ("CONVERSE",    "SPORT_STATION",  "ID"),
        ("CONVERSE",    "PLANET_SPORTS",  "ID"),
        ("ADIDAS",      "SPORT_STATION",  "ID"),
        ("ADIDAS",      "PLANET_SPORTS",  "ID"),
        ("REEBOK",      "SPORT_STATION",  "ID"),
        ("NEW_BALANCE", "FOOT_LOCKER",    "PH"),
        ("CONVERSE",    "FOOT_LOCKER",    "PH"),
    ]

    from pyspark.sql.types import StructType, StructField, StringType
    dim_schema = StructType([
        StructField("brand_code",   StringType(), True),
        StructField("concept_code", StringType(), True),
        StructField("country_code", StringType(), True),
    ])

    dim_df = spark.createDataFrame(dim_rows, schema=dim_schema)
    from pyspark.sql.functions import upper, trim, concat_ws
    dim_df = dim_df.withColumn(
        "scope_key",
        upper(trim(concat_ws("|", "brand_code", "concept_code", "country_code"))),
    )
    dim_df.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.gold.dim_brand_concept_country"
    )
    print("[SEED] gold.dim_brand_concept_country – 7 rows written.")

    # ------------------------------------------------------------------
    # 3. gold.dq_rule  (6 rules)
    # ------------------------------------------------------------------
    _sql(spark, f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.gold.dq_rule (
            rule_id           STRING,
            layer             STRING,
            rule_name         STRING,
            rule_expression   STRING,
            action_on_failure STRING,
            description       STRING
        )
        USING DELTA
    """)

    dq_rows = [
        ("DQ-BRZ-001", "bronze", "business_key_not_null",
         "business_key IS NOT NULL AND business_key != ''",
         "QUARANTINE", "Business key must not be null or empty"),
        ("DQ-BRZ-002", "bronze", "source_timestamp_parseable",
         "source_timestamp IS NOT NULL AND CAST(source_timestamp AS TIMESTAMP) IS NOT NULL",
         "QUARANTINE", "Source timestamp must be parseable to a valid timestamp"),
        ("DQ-SLV-001", "silver", "quantity_not_below_one",
         "quantity >= 1",
         "QUARANTINE", "Quantity must be at least 1"),
        ("DQ-SLV-002", "silver", "amount_not_negative",
         "net_paid_amount >= 0",
         "QUARANTINE", "Net paid amount must not be negative"),
        ("DQ-SLV-003", "silver", "brand_country_conformed",
         "brand_code IS NOT NULL AND country_code IS NOT NULL",
         "QUARANTINE", "Brand and country must be conformed / non-null"),
        ("DQ-GLD-001", "gold", "scope_columns_populated",
         "brand_code IS NOT NULL AND concept_code IS NOT NULL AND country_code IS NOT NULL",
         "BLOCK", "All scope columns must be populated for gold layer"),
    ]

    dq_schema = StructType([
        StructField("rule_id",           StringType(), True),
        StructField("layer",             StringType(), True),
        StructField("rule_name",         StringType(), True),
        StructField("rule_expression",   StringType(), True),
        StructField("action_on_failure", StringType(), True),
        StructField("description",       StringType(), True),
    ])
    dq_df = spark.createDataFrame(dq_rows, schema=dq_schema)
    dq_df.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.gold.dq_rule"
    )
    print("[SEED] gold.dq_rule – 6 rules written.")

    # ------------------------------------------------------------------
    # 4. landing.oms_transaction_detail_raw  (7 rows: 4 valid + 3 defect)
    # ------------------------------------------------------------------
    _sql(spark, f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.landing.oms_transaction_detail_raw (
            business_key      STRING,
            source_timestamp  STRING,
            order_code        STRING,
            item_code         STRING,
            brand_code        STRING,
            concept_code      STRING,
            country_code      STRING,
            quantity          INT,
            item_price        DOUBLE,
            net_paid_amount   DOUBLE,
            order_status      STRING,
            customer_email    STRING,
            customer_phone    STRING,
            cancel_remark     STRING
        )
        USING DELTA
    """)

    from pyspark.sql.types import IntegerType, DoubleType
    txn_schema = StructType([
        StructField("business_key",     StringType(), True),
        StructField("source_timestamp", StringType(), True),
        StructField("order_code",       StringType(), True),
        StructField("item_code",        StringType(), True),
        StructField("brand_code",       StringType(), True),
        StructField("concept_code",     StringType(), True),
        StructField("country_code",     StringType(), True),
        StructField("quantity",         IntegerType(), True),
        StructField("item_price",       DoubleType(), True),
        StructField("net_paid_amount",  DoubleType(), True),
        StructField("order_status",     StringType(), True),
        StructField("customer_email",   StringType(), True),
        StructField("customer_phone",   StringType(), True),
        StructField("cancel_remark",    StringType(), True),
    ])

    txn_rows = [
        # 4 valid rows
        ("BK-001", "2024-06-01T10:00:00Z", "ORD-001", "ITEM-001",
         "CONVERSE", "SPORT_STATION", "ID", 2, 150000.0, 280000.0,
         "COMPLETED", "alice@example.com", "+628111222333", None),
        ("BK-002", "2024-06-01T11:30:00Z", "ORD-002", "ITEM-002",
         "ADIDAS", "PLANET_SPORTS", "ID", 1, 250000.0, 250000.0,
         "COMPLETED", "bob@example.com", "+628444555666", None),
        ("BK-003", "2024-06-02T09:15:00Z", "ORD-003", "ITEM-003",
         "NEW_BALANCE", "FOOT_LOCKER", "PH", 3, 120000.0, 340000.0,
         "PENDING", "charlie@example.com", "+639171234567", None),
        ("BK-004", "2024-06-02T14:45:00Z", "ORD-004", "ITEM-004",
         "CONVERSE", "FOOT_LOCKER", "PH", 1, 180000.0, 180000.0,
         "COMPLETED", "diana@example.com", "+639281234567", None),
        # 3 defect rows
        (None,     "2024-06-03T08:00:00Z", "ORD-005", "ITEM-005",
         "REEBOK", "SPORT_STATION", "ID", 1, 100000.0, 100000.0,
         "COMPLETED", "eve@example.com", "+628777888999", None),
        ("BK-006", "INVALID_TIMESTAMP",    "ORD-006", "ITEM-006",
         "CONVERSE", "SPORT_STATION", "ID", 2, 200000.0, 380000.0,
         "COMPLETED", "frank@example.com", "+628222333444", None),
        ("BK-007", "2024-06-03T16:00:00Z", "ORD-007", "ITEM-007",
         "ADIDAS", "SPORT_STATION", "ID", -5, 300000.0, -1500000.0,
         "CANCELLED", "grace@example.com", "+628999000111", "Customer request"),
    ]

    txn_df = spark.createDataFrame(txn_rows, schema=txn_schema)
    txn_df.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.landing.oms_transaction_detail_raw"
    )
    print("[SEED] landing.oms_transaction_detail_raw – 7 rows written (4 valid, 3 defect).")

    # ------------------------------------------------------------------
    # 5. User management landing tables
    # ------------------------------------------------------------------
    _sql(spark, f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.landing.maa_digital_landing_users_raw (
            user_email        STRING,
            display_name      STRING,
            role_code         STRING,
            department        STRING,
            is_active         BOOLEAN,
            is_superuser      BOOLEAN,
            effective_from    STRING,
            effective_to      STRING
        )
        USING DELTA
    """)

    from pyspark.sql.types import BooleanType
    user_schema = StructType([
        StructField("user_email",     StringType(),  True),
        StructField("display_name",   StringType(),  True),
        StructField("role_code",      StringType(),  True),
        StructField("department",     StringType(),  True),
        StructField("is_active",      BooleanType(), True),
        StructField("is_superuser",   BooleanType(), True),
        StructField("effective_from", StringType(),  True),
        StructField("effective_to",   StringType(),  True),
    ])

    user_rows = [
        ("admin.user@map.co.id",              "Admin User",           "ADMIN",     "IT",        True,  True,  "2024-01-01", None),
        ("id.head@map.co.id",                 "ID Country Head",      "HEAD",      "Operations",True,  False, "2024-01-01", None),
        ("converse.buyer@map.co.id",          "Converse Buyer",       "BUYER",     "Purchasing", True,  False, "2024-01-01", None),
        ("planet.analyst@map.co.id",          "Planet Analyst",       "ANALYST",   "Analytics",  True,  False, "2024-01-01", None),
        ("former.employee@map.co.id",         "Former Employee",      "ANALYST",   "Analytics",  False, False, "2023-01-01", "2024-03-31"),
        ("external.contractor@gmail.com",     "External Contractor",  "VIEWER",    "External",   True,  False, "2024-01-01", None),
    ]

    user_df = spark.createDataFrame(user_rows, schema=user_schema)
    user_df.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.landing.maa_digital_landing_users_raw"
    )
    print("[SEED] landing.maa_digital_landing_users_raw – 6 users written.")

    _sql(spark, f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.landing.maa_digital_landing_access_scope_raw (
            user_email        STRING,
            brand_code        STRING,
            concept_code      STRING,
            country_code      STRING,
            granted_at        STRING
        )
        USING DELTA
    """)

    grant_schema = StructType([
        StructField("user_email",   StringType(), True),
        StructField("brand_code",   StringType(), True),
        StructField("concept_code", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("granted_at",   StringType(), True),
    ])

    grant_rows = [
        ("admin.user@map.co.id",          "ALL",      "ALL",            "ALL", "2024-01-01"),
        ("id.head@map.co.id",             "ALL",      "ALL",            "ID",  "2024-01-01"),
        ("converse.buyer@map.co.id",      "CONVERSE", "SPORT_STATION",  "ID",  "2024-01-01"),
        ("planet.analyst@map.co.id",      "ALL",      "PLANET_SPORTS",  "ALL", "2024-01-01"),
        ("former.employee@map.co.id",     "ADIDAS",   "SPORT_STATION",  "ID",  "2023-01-01"),
    ]

    grant_df = spark.createDataFrame(grant_rows, schema=grant_schema)
    grant_df.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.landing.maa_digital_landing_access_scope_raw"
    )
    print("[SEED] landing.maa_digital_landing_access_scope_raw – 5 grants written.")

    # ------------------------------------------------------------------
    # 6. Target Delta tables (empty)
    # ------------------------------------------------------------------
    target_ddls = [
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.codex_oms_transaction_detail_codex (
            business_key          STRING,
            source_timestamp      STRING,
            order_code            STRING,
            item_code             STRING,
            brand_code            STRING,
            concept_code          STRING,
            country_code          STRING,
            quantity              INT,
            item_price            DOUBLE,
            net_paid_amount       DOUBLE,
            order_status          STRING,
            customer_email        STRING,
            customer_phone        STRING,
            cancel_remark         STRING,
            run_id                STRING,
            processed_timestamp   TIMESTAMP,
            source_system         STRING,
            business_key_hash     STRING,
            valid_from            TIMESTAMP,
            valid_to              TIMESTAMP,
            is_current            BOOLEAN,
            is_quarantined        BOOLEAN,
            dq_flags              STRING
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.quarantine.bronze_codex_oms_transaction_detail_codex (
            business_key          STRING,
            source_timestamp      STRING,
            order_code            STRING,
            item_code             STRING,
            brand_code            STRING,
            concept_code          STRING,
            country_code          STRING,
            quantity              INT,
            item_price            DOUBLE,
            net_paid_amount       DOUBLE,
            order_status          STRING,
            customer_email        STRING,
            customer_phone        STRING,
            cancel_remark         STRING,
            run_id                STRING,
            processed_timestamp   TIMESTAMP,
            source_system         STRING,
            business_key_hash     STRING,
            valid_from            TIMESTAMP,
            valid_to              TIMESTAMP,
            is_current            BOOLEAN,
            is_quarantined        BOOLEAN,
            dq_flags              STRING,
            quarantine_reason     STRING,
            quarantine_timestamp  TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.governance.dq_anomaly_event (
            event_id              STRING,
            run_id                STRING,
            layer                 STRING,
            rule_id               STRING,
            rule_name             STRING,
            action_on_failure     STRING,
            failed_record_key     STRING,
            failed_record_value   STRING,
            event_timestamp       TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.silver.fct_oms_order_item (
            order_item_code       STRING,
            order_code            STRING,
            item_code             STRING,
            order_timestamp       TIMESTAMP,
            business_date         DATE,
            brand_code            STRING,
            concept_code          STRING,
            country_code          STRING,
            quantity              INT,
            item_price            DOUBLE,
            net_paid_amount       DOUBLE,
            order_status          STRING,
            customer_email_hash   STRING,
            customer_email_domain STRING,
            customer_phone_hash   STRING,
            business_key_hash     STRING,
            run_id                STRING,
            processed_timestamp   TIMESTAMP,
            source_system         STRING,
            is_quarantined        BOOLEAN,
            dq_flags              STRING
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.quarantine.silver_fct_oms_order_item (
            order_item_code       STRING,
            order_code            STRING,
            item_code             STRING,
            order_timestamp       TIMESTAMP,
            business_date         DATE,
            brand_code            STRING,
            concept_code          STRING,
            country_code          STRING,
            quantity              INT,
            item_price            DOUBLE,
            net_paid_amount       DOUBLE,
            order_status          STRING,
            customer_email_hash   STRING,
            customer_email_domain STRING,
            customer_phone_hash   STRING,
            business_key_hash     STRING,
            run_id                STRING,
            processed_timestamp   TIMESTAMP,
            source_system         STRING,
            is_quarantined        BOOLEAN,
            dq_flags              STRING,
            quarantine_reason     STRING,
            quarantine_timestamp  TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.gold.fct_daily_sales (
            date_key                INT,
            order_code              STRING,
            order_item_code         STRING,
            business_date           DATE,
            brand_code              STRING,
            concept_code            STRING,
            country_code            STRING,
            order_status            STRING,
            total_quantity          INT,
            gross_sales_amount      DOUBLE,
            net_sales_amount        DOUBLE,
            customer_surrogate_key  STRING,
            business_key_hash       STRING,
            processed_timestamp     TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.gold_mart.mart_omnichannel_sales_performance (
            business_date             DATE,
            brand_code                STRING,
            concept_code              STRING,
            country_code              STRING,
            order_status              STRING,
            total_orders              LONG,
            total_units_sold          LONG,
            gross_sales_amount        DOUBLE,
            net_sales_amount          DOUBLE,
            active_customers_count    LONG,
            rls_scope_key             STRING,
            processed_timestamp       TIMESTAMP
        ) USING DELTA
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.user_management.maa_digital_serving_user_scope_access_current (
            user_email        STRING,
            display_name      STRING,
            role_code         STRING,
            department        STRING,
            is_active         BOOLEAN,
            is_superuser      BOOLEAN,
            brand_code        STRING,
            concept_code      STRING,
            country_code      STRING,
            scope_key         STRING,
            resolved_at       TIMESTAMP
        ) USING DELTA
        """,
    ]

    for ddl in target_ddls:
        _sql(spark, ddl)

    print("[SEED] All target Delta tables created (if not exists).")
    print("[INIT] Schema & seed initialization complete.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute

# COMMAND ----------

if "spark" in globals():
    init_schemas_and_seeds(spark)

# COMMAND ----------

if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("00_init_schemas_and_seeds") \
        .getOrCreate()
    init_schemas_and_seeds(spark)
    spark.stop()
