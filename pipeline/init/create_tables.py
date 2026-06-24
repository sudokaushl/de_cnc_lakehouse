
from common.config import BRONZE, CATALOG, SILVER, GOLD, TOPIC_CONFIGS
from common.session import build_spark
from pyspark.sql import SparkSession

# TELEMETRY_DDL = f"""
# CREATE TABLE IF NOT EXISTS {CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.telemetry} (
#     machine_id STRING,
#     machine_type STRING,
#     site STRING,
#     line STRING,
#     timestamp STRING,
#     temperature DOUBLE,
#     vibration DOUBLE,
#     rpm INT,
#     power_consumption_kw DOUBLE,
#     hydraulic_pressure_bar DOUBLE,
#     coolant_flow_rate DOUBLE,
#     tool_wear_percentage DOUBLE,
#     spindle_load_percentage DOUBLE,
#     production_count INT,
#     maintenance_backlog_hours DOUBLE,
#     operator_id STRING,
#     status STRING,
#     source_topic STRING,
#     kafka_partition INT,
#     kafka_offset BIGINT,
#     kafka_timestamp TIMESTAMP,
#     ingest_ts TIMESTAMP,
#     raw_payload STRING
# ) USING iceberg
# PARTITIONED BY (days(ingest_ts))
# TBLPROPERTIES ('format-version'='2')
# """


def ensure_tables(spark):
    ddls = []
    for cfg in TOPIC_CONFIGS:
        table_schema = cfg["schema"].toDDL().replace(',', ',\n').replace(' NOT NULL', '')
        kafka_schema = """
source_topic STRING,
kafka_partition INT,
kafka_offset BIGINT,
kafka_timestamp TIMESTAMP,
ingest_ts TIMESTAMP,
ingest_date DATE,
raw_payload STRING
        """
        stmt = f"""
CREATE TABLE IF NOT EXISTS {cfg["table"]} (
{table_schema},
{kafka_schema}
)
USING iceberg
PARTITIONED BY (ingest_date)
TBLPROPERTIES ('format-version'='2')
        """

        ddls.append(stmt)

    for ddl in ddls:
        print(ddl)
        spark.sql(ddl)

SILVER_DDLS = [
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.telemetry} (
        machine_id STRING, machine_type STRING, site STRING, line STRING,
        event_ts TIMESTAMP, event_date DATE, shift STRING,
        temperature DOUBLE, vibration DOUBLE, rpm INT, power_consumption_kw DOUBLE,
        hydraulic_pressure_bar DOUBLE, coolant_flow_rate DOUBLE, tool_wear_percentage DOUBLE,
        spindle_load_percentage DOUBLE, production_count INT, maintenance_backlog_hours DOUBLE,
        operator_id STRING, status STRING, raw_payload STRING, ingest_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.failures} (
        event_id STRING, machine_id STRING, machine_type STRING,
        severity STRING, event_type STRING, message STRING,
        event_ts TIMESTAMP, recommended_action STRING, ingest_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.maintenance} (
        maintenance_id STRING, machine_id STRING, event_ts TIMESTAMP,
        maintenance_type STRING, priority STRING, crew_id STRING,
        estimated_duration_minutes INT, backlog_hours DOUBLE, status STRING, ingest_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.quality} (
        inspection_id STRING, machine_id STRING, event_ts TIMESTAMP,
        defect_rate DOUBLE, dimensional_accuracy_mm DOUBLE, passed BOOLEAN,
        camera_station STRING, inspector_id STRING, ingest_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.orders} (
        order_id STRING, machine_id STRING, product_id STRING, shift STRING,
        operator_id STRING, material_type STRING, quantity INT,
        cycle_time_seconds DOUBLE, scrap_rate DOUBLE, completed_units INT,
        event_ts TIMESTAMP, ingest_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.alerts} (
        alert_id STRING, machine_id STRING, event_ts TIMESTAMP,
        alert_type STRING, status STRING, temperature DOUBLE,
        vibration DOUBLE, message STRING, ingest_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.maintenance_dim} (
        maintenance_id STRING, machine_id STRING, event_ts TIMESTAMP,
        maintenance_type STRING, priority STRING, crew_id STRING,
        estimated_duration_minutes INT, backlog_hours DOUBLE, status STRING,
        last_updated_ts TIMESTAMP
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",
]

def ensure_silver_tables(spark: SparkSession) -> None:
    for ddl in SILVER_DDLS:
        print(ddl)
        spark.sql(ddl)

GOLD_DDLS = [
    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.efficiency} (
        event_date DATE, machine_id STRING, machine_type STRING, shift STRING,
        avg_power_consumption_kw DOUBLE, avg_spindle_load_pct DOUBLE, avg_tool_wear_pct DOUBLE,
        avg_temperature DOUBLE, avg_vibration DOUBLE, telemetry_intervals BIGINT,
        units_produced BIGINT, runtime_ratio DOUBLE, downtime_ratio DOUBLE
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.downtime} (
        event_date DATE, machine_id STRING, machine_type STRING,
        downtime_minutes BIGINT, alarm_intervals BIGINT, maintenance_intervals BIGINT
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.consumption} (
        event_date DATE, machine_id STRING, machine_type STRING, shift STRING,
        estimated_energy_kwh DOUBLE, peak_power_kw DOUBLE
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.maintenance} (
        event_date DATE, machine_id STRING, machine_type STRING,
        mean_temperature DOUBLE, max_temperature DOUBLE, mean_vibration DOUBLE,
        max_vibration DOUBLE, mean_tool_wear_pct DOUBLE, mean_spindle_load_pct DOUBLE,
        mean_backlog_hours DOUBLE, failure_events BIGINT, open_maintenance_events BIGINT
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.quality} (
        event_date DATE, machine_id STRING, camera_station STRING,
        avg_defect_rate DOUBLE, avg_dimensional_accuracy_mm DOUBLE,
        passed_count BIGINT, failed_count BIGINT
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",

    f"""CREATE TABLE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.performance} (
        event_date DATE, operator_id STRING, shift STRING, machine_id STRING,
        orders_processed BIGINT, completed_units BIGINT,
        avg_scrap_rate DOUBLE, avg_cycle_time_seconds DOUBLE
    ) USING iceberg TBLPROPERTIES ('format-version'='2')""",
]

def ensure_gold_tables(spark: SparkSession) -> None:
    for ddl in GOLD_DDLS:
        print(ddl)
        spark.sql(ddl)

def ensure_namespace(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{BRONZE.SCHEMA}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{SILVER.SCHEMA}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{GOLD.SCHEMA}")


if __name__ == "__main__":
    try:
        spark = build_spark('CNC - Prepare Namespaces and Tables')
        ensure_namespace(spark)
        ensure_tables(spark)
        ensure_silver_tables(spark)
        ensure_gold_tables(spark)
    except Exception as exc:
        raise
    finally:
        spark.stop()