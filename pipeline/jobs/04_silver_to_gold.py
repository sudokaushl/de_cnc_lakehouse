from pyspark.sql import SparkSession
from common.session import build_spark
from common.config import CATALOG, SILVER, GOLD
from common.utils import get_watermark, set_watermark, new_watermark

_WATERMARK_TABLE = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.watermark}"

# Share mart upsert helper
def merge_mart(
    spark: SparkSession,
    *,
    source_table: str,
    target_table: str,
    merge_keys: str,
    source_sql: str,
) -> None:

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)
    new_max_ts = new_watermark(spark, source_table, 'ingest_ts', watermark)

    if not new_max_ts:
        print(f"{target_table}: no new data")
        return
    
    merge_qry = f"""
        MERGE INTO {target_table} AS t
        USING ({source_sql.format(watermark=watermark)}) AS s
        ON {" AND ".join(f"t.{k.strip()} = s.{k.strip()}" for k in merge_keys)}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """

    spark.sql(merge_qry)
    set_watermark(spark, target_table, new_max_ts, _WATERMARK_TABLE)

# Per mart loader
def load_machine_efficiency(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.efficiency}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.telemetry}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)

    source_sql = f"""
    SELECT
        event_date,
        machine_id,
        machine_type,
        shift,
        ROUND(AVG(power_consumption_kw), 4)     AS avg_power_consumption_kw,
        ROUND(AVG(spindle_load_percentage), 4)  AS avg_spindle_load_pct,
        ROUND(AVG(tool_wear_percentage), 4)      AS avg_tool_wear_pct,
        ROUND(AVG(temperature), 4)               AS avg_temperature,
        ROUND(AVG(vibration), 4)                 AS avg_vibration,
        COUNT(*)                                 AS telemetry_intervals,
        SUM(production_count)                    AS units_produced,
        ROUND(SUM(CASE WHEN status = 'RUNNING'            THEN 1 ELSE 0 END) / COUNT(*), 4) AS runtime_ratio,
        ROUND(SUM(CASE WHEN status IN ('DOWN', 'ALARM')   THEN 1 ELSE 0 END) / COUNT(*), 4) AS downtime_ratio
    FROM {source_table}
    WHERE event_date IN (
        SELECT DISTINCT date(event_ts)
        FROM {source_table}
        WHERE ingest_ts > TIMESTAMP '{{watermark}}'
    )
    GROUP BY event_date, machine_id, machine_type, shift
    """

    merge_keys = ["event_date", "machine_id", "shift"]
    merge_mart(
        spark, 
        target_table=target_table, 
        source_table=source_table,
        merge_keys=merge_keys, 
        source_sql=source_sql
    )


def load_downtime_summary(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.downtime}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.telemetry}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)
    interval_minutes = 5 # TODO: make it env variable

    source_sql = f"""
    SELECT
        event_date,
        machine_id,
        machine_type,
        SUM(CASE WHEN status IN ('DOWN', 'ALARM', 'MAINTENANCE') THEN {interval_minutes} ELSE 0 END) AS downtime_minutes,
        SUM(CASE WHEN status = 'ALARM'       THEN 1 ELSE 0 END) AS alarm_intervals,
        SUM(CASE WHEN status = 'MAINTENANCE' THEN 1 ELSE 0 END) AS maintenance_intervals
    FROM {source_table}
    WHERE event_date IN (
        SELECT DISTINCT date(event_ts)
        FROM {source_table}
        WHERE ingest_ts > TIMESTAMP '{{watermark}}'
    )
    GROUP BY event_date, machine_id, machine_type
    """

    merge_keys = ["event_date", "machine_id",]
    merge_mart(
        spark, 
        target_table=target_table, 
        source_table=source_table,
        merge_keys=merge_keys, 
        source_sql=source_sql
    )


def load_energy_consumption(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.consumption}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.telemetry}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)

    source_sql = f"""
    SELECT
        event_date,
        machine_id,
        machine_type,
        shift,
        ROUND(SUM(power_consumption_kw) / 12.0, 2) AS estimated_energy_kwh,
        ROUND(MAX(power_consumption_kw), 4)         AS peak_power_kw
    FROM {source_table}
    WHERE event_date IN (
        SELECT DISTINCT date(event_ts)
        FROM {source_table}
        WHERE ingest_ts > TIMESTAMP '{{watermark}}'
    )
    GROUP BY event_date, machine_id, machine_type, shift
    """

    merge_keys = ["event_date", "machine_id", "shift"]
    merge_mart(
        spark, 
        target_table=target_table, 
        source_table=source_table,
        merge_keys=merge_keys, 
        source_sql=source_sql
    )


def load_predictive_maintenance_features(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.maintenance}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.telemetry}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)

    source_sql = f"""
    SELECT
        date(t.event_ts)                            AS event_date,
        t.machine_id,
        t.machine_type,
        ROUND(AVG(t.temperature), 4)                AS mean_temperature,
        ROUND(MAX(t.temperature), 4)                AS max_temperature,
        ROUND(AVG(t.vibration), 4)                  AS mean_vibration,
        ROUND(MAX(t.vibration), 4)                  AS max_vibration,
        ROUND(AVG(t.tool_wear_percentage), 4)       AS mean_tool_wear_pct,
        ROUND(AVG(t.spindle_load_percentage), 4)    AS mean_spindle_load_pct,
        ROUND(AVG(t.maintenance_backlog_hours), 4)  AS mean_backlog_hours,
        MAX(COALESCE(f.failure_events, 0))          AS failure_events,
        MAX(COALESCE(a.open_maintenance_events, 0)) AS open_maintenance_events
    FROM {source_table} t
    LEFT JOIN (
        SELECT date(event_ts) AS event_date, machine_id, COUNT(*) AS failure_events
        FROM {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.failures}
        GROUP BY date(event_ts), machine_id
    ) f ON date(t.event_ts) = f.event_date AND t.machine_id = f.machine_id
    LEFT JOIN (
        SELECT date(event_ts) AS event_date, machine_id, COUNT(*) AS open_maintenance_events
        FROM {CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.alerts}
        WHERE status IN ('OPEN', 'PLANNED', 'IN_PROGRESS')
        GROUP BY date(event_ts), machine_id
    ) a ON date(t.event_ts) = a.event_date AND t.machine_id = a.machine_id
    WHERE date(t.event_ts) IN (
        SELECT DISTINCT date(event_ts)
        FROM {source_table}
        WHERE ingest_ts > TIMESTAMP '{{watermark}}'
    )
    GROUP BY date(t.event_ts), t.machine_id, t.machine_type
    """

    merge_keys = ["event_date", "machine_id",]
    merge_mart(
        spark, 
        target_table=target_table, 
        source_table=source_table,
        merge_keys=merge_keys, 
        source_sql=source_sql
    )


def load_quality_defect_summary(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.quality}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.quality}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)

    source_sql = f"""
    SELECT
        date(event_ts)                              AS event_date,
        machine_id,
        camera_station,
        ROUND(AVG(defect_rate), 4)                 AS avg_defect_rate,
        ROUND(AVG(dimensional_accuracy_mm), 4)     AS avg_dimensional_accuracy_mm,
        SUM(CASE WHEN passed     THEN 1 ELSE 0 END) AS passed_count,
        SUM(CASE WHEN NOT passed THEN 1 ELSE 0 END) AS failed_count
    FROM {source_table}
    WHERE date(event_ts) IN (
        SELECT DISTINCT date(event_ts)
        FROM {source_table}
        WHERE ingest_ts > TIMESTAMP '{{watermark}}'
    )
    GROUP BY date(event_ts), machine_id, camera_station
    """

    merge_keys = ["event_date", "machine_id", "camera_station"]
    merge_mart(
        spark, 
        target_table=target_table, 
        source_table=source_table,
        merge_keys=merge_keys, 
        source_sql=source_sql
    )


def load_operator_performance(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{GOLD.SCHEMA}.{GOLD.TABLES.performance}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.orders}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)

    source_sql = f"""
    SELECT
        date(event_ts)                          AS event_date,
        operator_id,
        shift,
        machine_id,
        COUNT(*)                                AS orders_processed,
        SUM(completed_units)                    AS completed_units,
        ROUND(AVG(scrap_rate), 4)               AS avg_scrap_rate,
        ROUND(AVG(cycle_time_seconds), 4)       AS avg_cycle_time_seconds
    FROM {source_table}
    WHERE date(event_ts) IN (
        SELECT DISTINCT date(event_ts)
        FROM {source_table}
        WHERE ingest_ts > TIMESTAMP '{{watermark}}'
    )
    GROUP BY date(event_ts), operator_id, shift, machine_id
    """

    merge_keys = ["event_date", "operator_id", "shift", "machine_id"]
    merge_mart(
        spark, 
        target_table=target_table, 
        source_table=source_table,
        merge_keys=merge_keys, 
        source_sql=source_sql
    )


# Entrypoint
def main() -> None:
    spark = build_spark("CNC - Silver2Gold")

    loaders = [
        load_machine_efficiency,
        load_downtime_summary,
        load_energy_consumption,
        load_predictive_maintenance_features,
        load_quality_defect_summary,
        load_operator_performance,
    ]

    errors = []
    for loader in loaders:
        try:
            loader(spark)
        except Exception as e:
            print("Failed: {} — {}", loader.__name__, e)
            errors.append((loader.__name__, e))

    spark.stop()

    if errors:
        raise RuntimeError(f"silver_to_gold failed for: {[n for n, _ in errors]}")

if __name__ == "__main__":
    main()