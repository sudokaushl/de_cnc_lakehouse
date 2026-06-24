import os
from pyspark.sql import SparkSession

def env(key: str, default: str = "") -> str:
    return os.environ.get(key, default)

# Watermark handler
def ensure_watermark_table(spark: SparkSession, watermark_table: str) -> None:
    query = f"""
        CREATE TABLE IF NOT EXISTS {watermark_table} (
            target_table    STRING,
            last_ingest_ts  TIMESTAMP
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
    """
    spark.sql(query)

def get_watermark(spark: SparkSession, target_table: str, watermark_table: str) -> str:
    try:
        query = f"""
            SELECT COALESCE(MAX(last_ingest_ts), TIMESTAMP '1970-01-01')
            FROM {watermark_table}
            WHERE target_table = '{target_table}'
        """
        row = spark.sql(query).collect()[0][0]
        return str(row)
    except Exception:
        return "1970-01-01 00:00:00"
    
def set_watermark(spark: SparkSession, target_table: str, watermark: str, watermark_table: str) -> None:
    query = f"""
        MERGE INTO {watermark_table} AS t
        USING (
            SELECT 
                '{target_table}' AS target_table,
                TIMESTAMP '{watermark}' AS last_ingest_ts
        ) AS s
        ON t.target_table = s.target_table
        WHEN MATCHED THEN UPDATE SET t.last_ingest_ts = s.last_ingest_ts
        WHEN NOT MATCHED THEN INSERT *
    """
    spark.sql(query)

def new_watermark(spark: SparkSession, source_table: str, watermark_col: str, watermark: str) -> str:
    query = f"""
        SELECT COALESCE(MAX({watermark_col}), TIMESTAMP '{watermark}')
        FROM {source_table}
        WHERE {watermark_col} > TIMESTAMP '{watermark}'
    """
    new_max_ts = spark.sql(query).collect()[0][0]
    return str(new_max_ts)