import logging
from pyspark.sql import SparkSession
from common.session import build_spark
from common.config import CATALOG, BRONZE, SILVER
from common.utils import (
    get_watermark,
    set_watermark,
    ensure_watermark_table,
    new_watermark
)

logger = logging.getLogger(__name__)

_WATERMARK_TABLE = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.watermark}"
_DEFAULT_WHERE_FILTER = "machine_id IS NOT NULL"

# Common dedupe insert helper
def dedup_insert(
    spark: SparkSession,
    *,
    source_table: str,
    target_table: str,
    dedupe_key: str,
    dedup_order: str,
    select_cols: str,
    where_filter: str = "",
    extra_filter: str = "",
) -> None:
    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)
    logger.info("Loading %s from %s where ingest_ts > %s", target_table, source_table, watermark)

    new_max_ts = new_watermark(spark, source_table, 'ingest_ts', watermark)

    extra_clause = f"AND {extra_filter}" if extra_filter else ""
    insert_qry = f"""
        INSERT INTO {target_table}
        WITH ranked AS (
            SELECT 
            {select_cols},
            ROW_NUMBER() OVER(
                PARTITION BY {dedupe_key}
                ORDER BY {dedup_order}
            ) AS _row_num
            FROM {source_table}
            WHERE {where_filter if str(where_filter).strip() else _DEFAULT_WHERE_FILTER}
                AND ingest_ts > TIMESTAMP '{watermark}'
                {extra_clause}
        )
        SELECT * EXCEPT(_row_num) FROM ranked WHERE _row_num = 1
    """

    spark.sql(insert_qry)

    set_watermark(spark, target_table, new_max_ts, _WATERMARK_TABLE)
    logger.info("Watermark advanced to %s for %s", new_max_ts, target_table)

# load data
def load_telemetry(spark: SparkSession) -> None:
    source_table = f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.telemetry}"
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.telemetry}"
    dedup_insert(
        spark,
        source_table=source_table,
        target_table=target_table,
        dedupe_key="machine_id, timestamp",
        dedup_order="ingest_ts DESC, kafka_offset DESC",
        extra_filter="rpm >= 0 AND temperature BETWEEN 0 AND 150",
        select_cols="""
            machine_id,
            machine_type,
            site,
            line,
            TO_TIMESTAMP(timestamp)                     AS event_ts,
            DATE(TO_TIMESTAMP(timestamp))               AS event_date,
            CASE 
                WHEN HOUR(TO_TIMESTAMP(timestamp)) BETWEEN 6 AND 13 THEN 'DAY'
                WHEN HOUR(TO_TIMESTAMP(timestamp)) BETWEEN 14 AND 21 THEN 'SWING'
            ELSE 'NIGHT' END                            AS shift,
            CAST(temperature AS DOUBLE)                 AS temperature,
            CAST(vibration AS DOUBLE)                   AS vibration,
            CAST(rpm AS INT)                            AS rpm,
            CAST(power_consumption_kw AS DOUBLE)        AS power_consumption_kw,
            CAST(hydraulic_pressure_bar AS DOUBLE)      AS hydraulic_pressure_bar,
            CAST(coolant_flow_rate AS DOUBLE)           AS coolant_flow_rate,
            CAST(tool_wear_percentage AS DOUBLE)        AS tool_wear_percentage,
            CAST(spindle_load_percentage AS DOUBLE)     AS spindle_load_percentage,
            CAST(production_count AS INT)               AS production_count,
            CAST(maintenance_backlog_hours AS DOUBLE)   AS maintenance_backlog_hours,
            operator_id,
            CASE 
                WHEN UPPER(status) IN ('RUNNING','IDLE','SETUP','MAINTENANCE','ALARM','DOWN')
                THEN TRIM(status)
                ELSE 'ALARM'
            END                                         AS status,
            raw_payload,
            ingest_ts
        """,
    )


def load_failures(spark: SparkSession) -> None:
    source_table = f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.failures}"
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.failures}"
    dedup_insert(
        spark,
        source_table=source_table,
        target_table=target_table,
        dedupe_key="event_id",
        dedup_order="ingest_ts DESC",
        select_cols="""
            event_id,
            machine_id,
            machine_type,
            UPPER(severity)         AS severity,
            UPPER(event_type)       AS event_type,
            message,
            TO_TIMESTAMP(timestamp) AS event_ts,
            recommended_action,
            ingest_ts
        """,
    )


def load_maintenance(spark: SparkSession) -> None:
    source_table = f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.maintenance}"
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.maintenance}"
    dedup_insert(
        spark,
        source_table=source_table,
        target_table=target_table,
        dedupe_key="maintenance_id",
        dedup_order="ingest_ts DESC",
        select_cols="""
            maintenance_id,
            machine_id,
            TO_TIMESTAMP(timestamp)         AS event_ts,
            UPPER(maintenance_type)         AS maintenance_type,
            UPPER(priority)                 AS priority,
            crew_id,
            estimated_duration_minutes,
            backlog_hours,
            UPPER(status)                   AS status,
            ingest_ts
        """,
    )


def load_quality(spark: SparkSession) -> None:
    source_table = f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.quality}"
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.quality}"
    dedup_insert(
        spark,
        source_table=source_table,
        target_table=target_table,
        dedupe_key="inspection_id",
        dedup_order="ingest_ts DESC",
        select_cols="""
            inspection_id,
            machine_id,
            TO_TIMESTAMP(timestamp)     AS event_ts,
            defect_rate,
            dimensional_accuracy_mm,
            passed,
            camera_station,
            inspector_id,
            ingest_ts
        """,
    )


def load_orders(spark: SparkSession) -> None:
    source_table = f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.orders}"
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.orders}"
    dedup_insert(
        spark,
        source_table=source_table,
        target_table=target_table,
        dedupe_key="order_id",
        dedup_order="ingest_ts DESC",
        select_cols="""
            order_id,
            machine_id,
            product_id,
            UPPER(shift)            AS shift,
            operator_id,
            material_type,
            quantity,
            cycle_time_seconds,
            scrap_rate,
            completed_units,
            TO_TIMESTAMP(timestamp) AS event_ts,
            ingest_ts
        """,
    )


def load_alerts(spark: SparkSession) -> None:
    source_table = f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.alerts}"
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.alerts}"
    dedup_insert(
        spark,
        source_table=source_table,
        target_table=target_table,
        dedupe_key="alert_id",
        dedup_order="ingest_ts DESC",
        select_cols="""
            alert_id,
            machine_id,
            to_timestamp(timestamp) AS event_ts,
            alert_type,
            upper(status)           AS status,
            temperature,
            vibration,
            message,
            ingest_ts
        """,
    )


# Entrypoint
def main() -> None:
    spark = build_spark('CNC - Bronze2Silver')
    ensure_watermark_table(spark, _WATERMARK_TABLE)

    loaders = [
        load_telemetry,
        load_failures,
        load_maintenance,
        load_quality,
        load_orders,
        load_alerts
    ]

    errors = []
    for loader in loaders:
        try:
            loader(spark=spark)
        except Exception as exc:
            logger.error("Failed: %s — %s", loader.__name__, exc)
            errors.append((loader.__name__, exc))

    spark.stop()

    if errors:
        raise RuntimeError(f"bronze_to_silver failed for: {[n for n, _ in errors]}")
    
if __name__ == "__main__":
    main()

