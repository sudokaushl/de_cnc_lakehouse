import os
from collections import defaultdict
from pyspark.sql.types import (
    BooleanType, 
    DoubleType, 
    IntegerType,
    StringType, 
    StructField, 
    StructType
)
from pathlib import Path

SCHEMA_FILE = Path(__file__).parent.parent / "resources" / "data" / "schema.csv"

def _unknown_dtype():
    raise ValueError("Unknown dtype")

def get_schema(table:str, schema_file: str) -> StructType:
    dtypes_mapping = defaultdict(
        _unknown_dtype,
        {
            "boolean": BooleanType(),
            "double": DoubleType(),
            "integer": IntegerType(),
            "string": StringType(),
        }
    )

    with open(schema_file, 'r') as f:
        data = f.readlines()
        schema_rows = [r.split(',') for r in data[1:] if r.lower().startswith(table)]

    fields = []
    for i in schema_rows:
        column_name = i[1]
        dtype = dtypes_mapping[i[2]]
        is_nullable = int(i[3].strip('\n')) == 0

        fields.append(StructField(column_name, dtype, is_nullable))

    return StructType(fields)

    

TELEMETRY_SCHEMA = get_schema("telemetry", SCHEMA_FILE)
FAILURES_SCHEMA = get_schema("failures", SCHEMA_FILE)
MAINTENANCE_SCHEMA = get_schema("maintenance", SCHEMA_FILE)
QUALITY_SCHEMA = get_schema("quality", SCHEMA_FILE)
ORDERS_SCHEMA = get_schema("orders", SCHEMA_FILE)
ALERTS_SCHEMA = get_schema("alert", SCHEMA_FILE)

SCHEMA_LIST = [
    TELEMETRY_SCHEMA,
    FAILURES_SCHEMA,
    MAINTENANCE_SCHEMA,
    QUALITY_SCHEMA,
    ORDERS_SCHEMA,
    ALERTS_SCHEMA,
]

# print(FAILURES_SCHEMA)