from dataclasses import asdict
from common.session import build_spark
from common.utils import env
from common.config import TOPIC_CONFIGS
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from typing import Dict

def prepare_stream(source: DataFrame, schema: str, topic_name: str) -> DataFrame:
    return (
        source.filter(F.col("topic") == topic_name)
        .withColumn("json_payload", F.col("value").cast("string"))
        .withColumn("payload", F.from_json(F.col("json_payload"), schema=schema))
        .select(
            F.col("payload.*"),
            F.col("topic").alias("source_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingest_ts"),
            F.current_date().alias("ingest_date"),
            F.col("json_payload").alias("raw_payload")
        )
    )

def main():
    spark = build_spark("kafka-to-bronze")

    topics_str = ",".join(cfg["topic"] for cfg in TOPIC_CONFIGS)

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", env("KAFKA_BROKER", "kafka:9092"))
        .option("subscribe", topics_str)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "5000")
        .option("failOnDataLoss", "false")
        .load()
    )

    for cfg in TOPIC_CONFIGS:
        prepare_stream(source, cfg["schema"], cfg["topic"]) \
        .writeStream \
        .option("checkpointLocation", cfg["checkpoint"]) \
        .outputMode("append") \
        .toTable(cfg["table"])

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()

