from pyspark.sql import SparkSession
from common.session import build_spark
from common.config import CATALOG, SILVER
from common.utils import get_watermark, set_watermark, new_watermark

_WATERMARK_TABLE = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.watermark}"

def merge_maintenance_dimension(spark: SparkSession) -> None:
    target_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.maintenance_dim}"
    source_table = f"{CATALOG}.{SILVER.SCHEMA}.{SILVER.TABLES.maintenance}"

    watermark = get_watermark(spark, target_table, _WATERMARK_TABLE)
    new_max_ts = new_watermark(spark, source_table, 'ingest_ts', watermark)

    spark.sql(f"""
        MERGE INTO {target_table} AS t
        USING (
            SELECT
                maintenance_id,
                machine_id,
                event_ts,
                maintenance_type,
                priority,
                crew_id,
                estimated_duration_minutes,
                backlog_hours,
                status,
                CURRENT_TIMESTAMP() AS last_updated_ts
            FROM {source_table}
            WHERE ingest_ts > TIMESTAMP '{watermark}'
        ) AS s
        ON t.maintenance_id = s.maintenance_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT * 
    """)

    set_watermark(spark, target_table, new_max_ts, _WATERMARK_TABLE)


def main() -> None:
    spark = build_spark('CNC - Merge Maintenance')
    merge_maintenance_dimension(spark)
    spark.stop()

if __name__ == "__main__":
    main()