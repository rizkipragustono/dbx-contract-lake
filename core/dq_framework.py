"""
core/dq_framework.py
====================
Centralized Data Quality & Anomaly Handling Framework.
Implements FSD Section 6.12:
- Dynamic rule retrieval from gold.dq_rule
- Lakeflow expectation generator (BLOCK, QUARANTINE, WARN)
- Row quality flag derivation (is_quarantined, is_anomaly, anomaly_reason)
- Quarantine envelope generator with full audit metadata
- Anomaly event extraction for governance.dq_anomaly_event
"""

from typing import Dict, List, Optional, Tuple, Any

try:
    from pyspark.sql import DataFrame
    from pyspark.sql.functions import (
        col,
        concat_ws,
        coalesce,
        current_timestamp,
        expr,
        lit,
        sha2,
        array,
        filter as sf_filter,
        array_join,
        when,
        explode,
    )
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False


DEFAULT_RULES_TABLE = "map_pulse_maa_digital_prod.gold.dq_rule"
DEFAULT_ANOMALY_TABLE = "map_pulse_maa_digital_prod.governance.dq_anomaly_event"


def _sql_string(value: str) -> str:
    """Convert a Python string into a safe SQL string literal."""
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def get_rules(
    spark,
    layer: str,
    table_name: str,
    source_system: Optional[str] = None,
    brand_code: Optional[str] = None,
    rules_table: str = DEFAULT_RULES_TABLE,
) -> Dict[str, List[Dict[str, Any]]]:
    """
    Load active DQ rules from the centralized rule table filtered by layer and table scope.
    Returns rules categorized by severity: {"BLOCK": [...], "QUARANTINE": [...], "WARN": [...]}
    """
    if not PYSPARK_AVAILABLE:
        raise RuntimeError("PySpark is required for get_rules.")

    try:
        df = (
            spark.read.table(rules_table)
            .filter(
                (col("layer") == layer) &
                (col("is_active") == True)
            )
        )
        rows = df.collect()
    except Exception as err:
        print(f"[WARN] Unable to read rule table '{rules_table}': {err}. Using empty rule set.")
        return {"BLOCK": [], "QUARANTINE": [], "WARN": []}

    rules = {
        "BLOCK": [],
        "QUARANTINE": [],
        "WARN": []
    }

    for row in rows:
        r = row.asDict()
        scope_tbl = r.get("scope_table")
        # Match wildcard '*' or exact table match
        if scope_tbl != "*" and scope_tbl != table_name:
            continue

        # Check source_system narrowing if specified on rule
        rule_src = r.get("scope_source_system")
        if rule_src and source_system and rule_src != "*" and rule_src != source_system:
            continue

        # Check brand narrowing if specified on rule
        rule_brand = r.get("scope_brand_code")
        if rule_brand and brand_code and rule_brand != "*" and rule_brand != brand_code:
            continue

        severity = r.get("severity")
        if severity not in rules:
            continue

        rules[severity].append({
            "rule_id": r.get("rule_id"),
            "rule_name": r.get("rule_name"),
            "dimension": r.get("dimension", "Validity"),
            "expression": r.get("expression"),
            "anomaly_reason": r.get("anomaly_reason", f"Failed {r.get('rule_id')}"),
            "rule_type": "RULE_BASED",
        })

    return rules


def build_row_expectation_dict(rules: List[Dict[str, Any]]) -> Dict[str, str]:
    """
    Build a Lakeflow Pipelines expectation dictionary: {rule_id: expression}.
    Filters out structural checks with empty expressions.
    """
    return {
        rule["rule_id"]: rule["expression"]
        for rule in rules
        if rule.get("expression") is not None and str(rule["expression"]).strip() != ""
    }


def prepare_layer_rules(
    spark,
    layer: str,
    table_name: str,
    rules_table: str = DEFAULT_RULES_TABLE,
) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, Dict[str, str]]]:
    """
    Load and prepare rules and expectation dictionaries for a specific layer & table.
    """
    rules = get_rules(spark, layer, table_name, rules_table=rules_table)
    expectations = {
        "BLOCK": build_row_expectation_dict(rules["BLOCK"]),
        "QUARANTINE": build_row_expectation_dict(rules["QUARANTINE"]),
        "WARN": build_row_expectation_dict(rules["WARN"]),
    }
    return rules, expectations


def build_failed_rules_expression(rules: Dict[str, List[Dict[str, Any]]], severities=("QUARANTINE",)) -> str:
    """
    Returns Spark SQL expression returning ARRAY<STRING> of failed rule_ids.
    """
    applicable_rules = []
    for s in severities:
        applicable_rules.extend(rules.get(s, []))

    applicable_rules = [
        r for r in applicable_rules
        if r.get("expression") is not None and str(r["expression"]).strip() != ""
    ]

    if not applicable_rules:
        return "CAST(array() AS ARRAY<STRING>)"

    cases = ",\n".join(
        f"""
        CASE
            WHEN NOT COALESCE(({rule["expression"]}), FALSE)
            THEN {_sql_string(rule["rule_id"])}
        END
        """
        for rule in applicable_rules
    )

    return f"""
        filter(
            array(
                {cases}
            ),
            x -> x IS NOT NULL
        )
    """


def build_anomaly_reason_expression(rules: Dict[str, List[Dict[str, Any]]], severities=("QUARANTINE", "WARN")) -> str:
    """
    Returns Spark SQL expression returning concatenated STRING of anomaly reasons.
    """
    applicable_rules = []
    for s in severities:
        applicable_rules.extend(rules.get(s, []))

    applicable_rules = [
        r for r in applicable_rules
        if r.get("expression") is not None and r.get("anomaly_reason") is not None
    ]

    if not applicable_rules:
        return "CAST(NULL AS STRING)"

    cases = ",\n".join(
        f"""
        CASE
            WHEN NOT COALESCE(({rule["expression"]}), FALSE)
            THEN {_sql_string(rule["anomaly_reason"])}
        END
        """
        for rule in applicable_rules
    )

    return f"""
        array_join(
            filter(
                array(
                    {cases}
                ),
                x -> x IS NOT NULL
            ),
            '; '
        )
    """


def apply_row_quality_flags(df, rules: Dict[str, List[Dict[str, Any]]]):
    """
    Derives standard row-level quality columns:
    - is_quarantined: TRUE if any QUARANTINE severity rule fails
    - is_anomaly: TRUE if any QUARANTINE or WARN severity rule fails
    - anomaly_reason: Semicolon-delimited explanation of all failed expectations
    """
    quarantine_sql = build_failed_rules_expression(rules, severities=("QUARANTINE",))
    anomaly_sql = build_failed_rules_expression(rules, severities=("QUARANTINE", "WARN"))
    anomaly_reason_sql = build_anomaly_reason_expression(rules, severities=("QUARANTINE", "WARN"))

    return (
        df
        .withColumn("is_quarantined", expr(f"size({quarantine_sql}) > 0"))
        .withColumn("is_anomaly", expr(f"size({anomaly_sql}) > 0"))
        .withColumn("anomaly_reason", expr(anomaly_reason_sql))
    )


def add_quarantine_envelope(
    df,
    rules: Dict[str, List[Dict[str, Any]]],
    source_layer: str,
    source_table: str,
    business_key_columns: List[str],
    source_system_default: str = "GTECH_OMS",
):
    """
    Wraps rejected rows with the FSD 6.12.3 quarantine envelope preserving the original record.
    """
    failed_rules_sql = build_failed_rules_expression(rules, severities=("QUARANTINE",))

    # Business key hash
    bkey_exprs = [
        coalesce(col(c).cast("string"), lit(""))
        for c in business_key_columns
    ]
    bkey_hash = sha2(concat_ws("||", *bkey_exprs), 256)

    # Resolve scope columns if present in dataframe, otherwise default to NULL
    has_source_sys = "source_system" in df.columns
    has_brand = "brand_code" in df.columns
    has_concept = "concept_code" in df.columns
    has_country = "country_code" in df.columns
    has_run_id = "run_id" in df.columns

    src_sys_col = col("source_system") if has_source_sys else lit(source_system_default)
    brand_col = col("brand_code") if has_brand else lit(None).cast("string")
    concept_col = col("concept_code") if has_concept else lit(None).cast("string")
    country_col = col("country_code") if has_country else lit(None).cast("string")
    run_id_col = col("run_id") if has_run_id else lit("UNKNOWN_RUN")

    quarantine_id_expr = sha2(
        concat_ws(
            "||",
            lit(source_layer),
            lit(source_table),
            coalesce(run_id_col, lit("")),
            bkey_hash
        ),
        256
    )

    return (
        df
        .withColumn("quarantine_id", quarantine_id_expr)
        .withColumn("source_layer", lit(source_layer))
        .withColumn("source_table", lit(source_table))
        .withColumn("quarantined_at", current_timestamp())
        .withColumn("failed_rules", expr(failed_rules_sql))
        .withColumn("failed_severity", lit("QUARANTINE"))
        .withColumn("business_key_hash", bkey_hash)
        .withColumn("source_system", src_sys_col)
        .withColumn("brand_code", brand_col)
        .withColumn("concept_code", concept_col)
        .withColumn("country_code", country_col)
        .withColumn("processed_timestamp", current_timestamp())
    )


def extract_anomaly_events(
    df,
    rules: Dict[str, List[Dict[str, Any]]],
    layer: str,
    object_name: str,
    job_id: str = "lakeflow_job_default",
):
    """
    Extracts individual anomaly records for insertion into map_pulse_maa_digital_prod.governance.dq_anomaly_event.
    Generates one row per failed rule per record with deterministic anomaly_id (FSD 6.12.9).
    """
    # Filter only rows with anomalies
    anomaly_df = df.filter(col("is_anomaly") == True)

    # For each rule in QUARANTINE and WARN, generate exploded event rows
    event_dfs = []
    applicable_rules = rules.get("QUARANTINE", []) + rules.get("WARN", [])

    for r in applicable_rules:
        r_id = r["rule_id"]
        r_name = r["rule_name"]
        r_type = r.get("rule_type", "RULE_BASED")
        r_expr = r["expression"]
        r_reason = r.get("anomaly_reason", "")
        sev = "QUARANTINE" if r in rules.get("QUARANTINE", []) else "WARN"
        disp = "quarantined" if sev == "QUARANTINE" else "passed_with_warning"

        # Check failure predicate for this specific rule
        failed_cond = expr(f"NOT COALESCE(({r_expr}), FALSE)")
        failing_subset = anomaly_df.filter(failed_cond)

        has_run = "run_id" in failing_subset.columns
        has_bkey_hash = "business_key_hash" in failing_subset.columns
        has_src = "source_system" in failing_subset.columns
        has_brand = "brand_code" in failing_subset.columns
        has_concept = "concept_code" in failing_subset.columns
        has_country = "country_code" in failing_subset.columns

        run_col = col("run_id") if has_run else lit("UNKNOWN_RUN")
        bkey_col = col("business_key_hash") if has_bkey_hash else lit("UNKNOWN_KEY")
        src_col = col("source_system") if has_src else lit("UNKNOWN_SRC")
        brand_col = col("brand_code") if has_brand else lit(None).cast("string")
        concept_col = col("concept_code") if has_concept else lit(None).cast("string")
        country_col = col("country_code") if has_country else lit(None).cast("string")

        anomaly_id = sha2(
            concat_ws("||", run_col, lit(object_name), bkey_col, lit(r_id)),
            256
        )

        event_subset = failing_subset.select(
            anomaly_id.alias("anomaly_id"),
            run_col.alias("run_id"),
            lit(job_id).alias("job_id"),
            lit(layer).alias("layer"),
            lit(object_name).alias("object_name"),
            bkey_col.alias("business_key_hash"),
            src_col.alias("source_system"),
            brand_col.alias("brand_code"),
            concept_col.alias("concept_code"),
            country_col.alias("country_code"),
            lit(r_id).alias("rule_id"),
            lit(r_name).alias("rule_name"),
            lit(r_type).alias("rule_type"),
            lit(sev).alias("severity"),
            lit("VIOLATION_DETECTED").alias("observed_value"),
            lit(r_expr).alias("expected_condition"),
            current_timestamp().alias("detected_at"),
            lit(disp).alias("disposition"),
            lit(None).cast("timestamp").alias("resolved_at"),
            lit(None).cast("string").alias("resolved_by"),
            lit(None).cast("string").alias("resolution_note"),
        )
        event_dfs.append(event_subset)

    if not event_dfs:
        return None

    res_df = event_dfs[0]
    for other_df in event_dfs[1:]:
        res_df = res_df.unionByName(other_df)
    return res_df


def validate_required_columns(df, required_columns: List[str], rule_id: str = "schema_columns_present"):
    """
    Structural BLOCK check. Verifies required columns exist in input DataFrame.
    Fails immediately if any column is missing.
    """
    actual_columns = set(df.columns)
    required_set = set(required_columns)
    missing = sorted(required_set - actual_columns)

    if missing:
        raise ValueError(f"DQ BLOCK Rule '{rule_id}' failed: missing required columns {missing}")
    return df


def validate_batch_not_empty(df, rule_id: str = "batch_not_empty"):
    """
    Structural BLOCK check. Fails if DataFrame is completely empty.
    Compatible with Serverless compute without calling restricted RDD APIs.
    """
    is_empty = df.isEmpty() if hasattr(df, "isEmpty") else (df.limit(1).count() == 0)
    if is_empty:
        raise ValueError(f"DQ BLOCK Rule '{rule_id}' failed: batch is empty")
    return df


def build_batch_count_validation(df):
    """
    Create a 1-row summary DataFrame with row_count.
    """
    from pyspark.sql.functions import count
    return df.agg(count("*").alias("row_count"))

