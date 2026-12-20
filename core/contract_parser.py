"""
core/contract_parser.py
========================
Data Contract Parser for Databricks Lakeflow Pipelines.
Parses YAML data contracts and translates them into pipeline configurations,
PySpark schemas, DQ expectation sets, and Unity Catalog tag specifications.
"""

import os
from typing import Any, Dict, List, Optional
import yaml

try:
    from pyspark.sql.types import (
        StructType,
        StructField,
        StringType,
        LongType,
        IntegerType,
        DoubleType,
        DecimalType,
        BooleanType,
        TimestampType,
        DateType,
    )
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False


TYPE_MAPPING = {
    "STRING": "StringType()",
    "BIGINT": "LongType()",
    "INT64": "LongType()",
    "INT": "IntegerType()",
    "INT32": "IntegerType()",
    "FLOAT64": "DoubleType()",
    "DOUBLE": "DoubleType()",
    "BOOL": "BooleanType()",
    "BOOLEAN": "BooleanType()",
    "DATE": "DateType()",
    "DATETIME": "TimestampType()",
    "TIMESTAMP": "TimestampType()",
    "TIMESTAMP_NTZ": "TimestampType()",
}


class DataContract:
    """Represents a validated, parsed data contract."""

    def __init__(self, raw_dict: Dict[str, Any]):
        self.raw = raw_dict
        self._validate()

    def _validate(self) -> None:
        required_keys = ["contract_id", "status", "global", "tables"]
        for key in required_keys:
            if key not in self.raw:
                raise ValueError(f"Invalid Data Contract: missing required key '{key}'")
        if not self.raw.get("tables"):
            raise ValueError("Invalid Data Contract: 'tables' section cannot be empty")

    @property
    def contract_id(self) -> str:
        return self.raw["contract_id"]

    @property
    def version(self) -> str:
        return self.raw.get("contract_version", "1.0.0")

    @property
    def status(self) -> str:
        return self.raw.get("status", "draft")

    @property
    def owner(self) -> str:
        return self.raw.get("owner", "MAA Digital Commerce IT Team")

    @property
    def source_name(self) -> str:
        return self.raw.get("source_name", "")

    @property
    def source_type(self) -> str:
        return self.raw.get("source_type", "file")

    @property
    def catalog(self) -> str:
        return self.raw["global"].get("catalog", "map_pulse_maa_digital_prod")

    @property
    def layer(self) -> str:
        return self.raw["global"].get("layer", "bronze")

    @property
    def timezone(self) -> str:
        return self.raw["global"].get("timezone", "Asia/Jakarta")

    @property
    def metadata_columns(self) -> List[str]:
        return self.raw["global"].get("metadata_columns", [
            "run_id", "processed_timestamp", "source_system", "country_code",
            "brand_code", "business_key_hash", "valid_from", "valid_to",
            "is_current", "is_anomaly", "anomaly_reason", "is_quarantined"
        ])

    @property
    def tables(self) -> List[Dict[str, Any]]:
        return self.raw["tables"]

    def get_table(self, table_name: Optional[str] = None) -> Dict[str, Any]:
        """Retrieve table config by name or return first table if not specified."""
        if not table_name:
            return self.tables[0]
        for tbl in self.tables:
            if tbl.get("table") == table_name:
                return tbl
        raise KeyError(f"Table '{table_name}' not found in contract {self.contract_id}")

    def get_business_keys(self, table_name: Optional[str] = None) -> List[str]:
        tbl = self.get_table(table_name)
        return tbl.get("business_key", [])

    def get_business_key_hash_expr(self, table_name: Optional[str] = None) -> str:
        """Returns Spark SQL expression for business_key_hash: sha2(concat_ws('||', ...), 256)."""
        b_keys = self.get_business_keys(table_name)
        if not b_keys:
            raise ValueError(f"No business_key specified for table in contract {self.contract_id}")
        elements = [f"COALESCE(CAST({c} AS STRING), '')" for c in b_keys]
        concat_part = f"concat_ws('||', {', '.join(elements)})"
        return f"sha2({concat_part}, 256)"

    def get_load_config(self, table_name: Optional[str] = None) -> Dict[str, Any]:
        tbl = self.get_table(table_name)
        return tbl.get("load", {"read": "full", "write": "append"})

    def get_expectation_rule_ids(self, table_name: Optional[str] = None) -> List[str]:
        """Returns rule IDs listed under the table expectations."""
        tbl = self.get_table(table_name)
        exp_list = tbl.get("expectations", [])
        rules = []
        for item in exp_list:
            if isinstance(item, str):
                rules.append(item)
            elif isinstance(item, dict) and "rule" in item:
                rules.append(item["rule"])
        return rules

    def get_column_definitions(self, table_name: Optional[str] = None) -> List[Dict[str, Any]]:
        tbl = self.get_table(table_name)
        return tbl.get("columns", [])

    def get_required_column_names(self, table_name: Optional[str] = None) -> List[str]:
        """Extract column names that must be present in the source."""
        cols = self.get_column_definitions(table_name)
        return [c["name"] for c in cols if c.get("name")]

    def get_governed_tags_map(self, table_name: Optional[str] = None) -> Dict[str, Dict[str, str]]:
        """
        Returns mapping of column_name -> {tag_name: tag_value, classification: ...}
        for automated Unity Catalog column tagging.
        """
        cols = self.get_column_definitions(table_name)
        tags_map = {}
        for c in cols:
            col_name = c["name"]
            tags = {}
            if "classification" in c and c["classification"]:
                tags["maa_digital_classification"] = c["classification"]
            if "tag" in c and c["tag"]:
                tags[c["tag"]] = "true"
            if tags:
                tags_map[col_name] = tags
        return tags_map

    def get_pyspark_schema(self, table_name: Optional[str] = None) -> Any:
        """Constructs a PySpark StructType schema from the contract column definitions."""
        if not PYSPARK_AVAILABLE:
            raise RuntimeError("PySpark is required to generate a PySpark StructType schema.")

        cols = self.get_column_definitions(table_name)
        fields = []
        for col_def in cols:
            name = col_def["name"]
            type_str = col_def.get("type", "STRING").upper()
            nullable = col_def.get("nullable", True)

            # Match type
            if type_str.startswith("DECIMAL"):
                # Parse precision and scale e.g. DECIMAL(18, 2)
                try:
                    inner = type_str[type_str.find("(") + 1 : type_str.find(")")]
                    precision, scale = [int(x.strip()) for x in inner.split(",")]
                    dt = DecimalType(precision, scale)
                except Exception:
                    dt = DecimalType(18, 2)
            elif type_str in ("BIGINT", "INT64"):
                dt = LongType()
            elif type_str in ("INT", "INT32", "INTEGER"):
                dt = IntegerType()
            elif type_str in ("FLOAT64", "DOUBLE"):
                dt = DoubleType()
            elif type_str in ("BOOL", "BOOLEAN"):
                dt = BooleanType()
            elif type_str in ("DATE",):
                dt = DateType()
            elif type_str in ("TIMESTAMP", "DATETIME", "TIMESTAMP_NTZ"):
                dt = TimestampType()
            else:
                dt = StringType()

            fields.append(StructField(name, dt, nullable))

        return StructType(fields)

    def generate_uc_tag_statements(self, table_name: Optional[str] = None) -> List[str]:
        """Generates SQL ALTER TABLE statements to apply governed column tags in Unity Catalog."""
        tbl = self.get_table(table_name)
        fq_table = f"{self.catalog}.{self.layer}.{tbl['table']}"
        tags_map = self.get_governed_tags_map(table_name)
        statements = []

        for col_name, tags in tags_map.items():
            for tag_name, tag_val in tags.items():
                stmt = f"ALTER TABLE {fq_table} ALTER COLUMN {col_name} SET TAGS ('{tag_name}' = '{tag_val}');"
                statements.append(stmt)
        return statements


def load_contract(file_path: str) -> DataContract:
    """Load and parse a data contract YAML file from path."""
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Data contract file not found: {file_path}")

    with open(file_path, "r", encoding="utf-8") as f:
        content = yaml.safe_load(f)

    return DataContract(content)

