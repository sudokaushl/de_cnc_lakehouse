from dataclasses import dataclass
from common.schema import (
    TELEMETRY_SCHEMA,
    FAILURES_SCHEMA,
    MAINTENANCE_SCHEMA,
    ORDERS_SCHEMA,
    QUALITY_SCHEMA,
    ALERTS_SCHEMA
)

#-------------------------------------------------
# SCHEMA CONFIGURATIONS
#-------------------------------------------------
CATALOG = "lakehouse"

@dataclass(frozen=True)
class BRONZE:
    SCHEMA:str = "bronze"

    @dataclass(frozen=True)
    class TABLES:
        telemetry:str   = "machine_telemetry_raw"
        failures:str     = "machine_failures_raw"
        maintenance:str = "maintenance_alerts_raw"
        quality:str     = "quality_inspections_raw"
        orders:str      = "production_orders_raw"
        alerts:str      = "operational_alerts_raw"

@dataclass(frozen=True)
class SILVER:
    SCHEMA:str = "silver"

    @dataclass(frozen=True)
    class TABLES:
        watermark:str           = "bronze_watermarks"
        telemetry:str           = "machine_telemetry"
        failures:str            = "machine_failures"
        maintenance:str         = "maintenance_alerts"
        quality:str             = "quality_inspections"
        orders:str              = "production_orders"
        alerts:str              = "operational_alerts"
        maintenance_dim: str    = "maintenance_dim"

@dataclass(frozen=True)
class GOLD:
    SCHEMA:str = "gold"

    @dataclass(frozen=True)
    class TABLES:
        efficiency: str = "machine_efficiency_daily"
        downtime: str = "downtime_summary"
        consumption: str = "energy_consumption"
        maintenance: str = "predictive_maintenance_features"
        quality: str = "quality_defect_summary"
        performance: str = "operator_performance"


#-------------------------------------------------
# TOPIC CONFIGURATIONS
#-------------------------------------------------
@dataclass
class TOPICS:
    telemetry:str   = "cnc.telemetry"
    failures:str    = "cnc.failures"
    maintenance:str = "cnc.maintenance"
    quality:str     = "cnc.quality"
    orders:str      = "cnc.orders"
    alerts:str      = "cnc.alerts"


CHECKPOINT_BASE = "/workspace/cnc/logs/checkpoints/kafka-to-bronze"

TOPIC_CONFIGS = [
    {
        "topic"     : TOPICS.telemetry,
        "schema"    : TELEMETRY_SCHEMA,
        "table"     : f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.telemetry}",
        "checkpoint": f"{CHECKPOINT_BASE}/telemetry",
    },

    {
        "topic"     : TOPICS.failures,
        "schema"    : FAILURES_SCHEMA,
        "table"     : f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.failures}",
        "checkpoint": f"{CHECKPOINT_BASE}/failures",
    },

    {
        "topic"     : TOPICS.maintenance,
        "schema"    : MAINTENANCE_SCHEMA,
        "table"     : f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.maintenance}",
        "checkpoint": f"{CHECKPOINT_BASE}/maintenance",
    },

    {
        "topic"     : TOPICS.quality,
        "schema"    : QUALITY_SCHEMA,
        "table"     : f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.quality}",
        "checkpoint": f"{CHECKPOINT_BASE}/quality",
    },

    {
        "topic"     : TOPICS.orders,
        "schema"    : ORDERS_SCHEMA,
        "table"     : f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.orders}",
        "checkpoint": f"{CHECKPOINT_BASE}/orders",
    },

    {
        "topic"     : TOPICS.alerts,
        "schema"    : ALERTS_SCHEMA,
        "table"     : f"{CATALOG}.{BRONZE.SCHEMA}.{BRONZE.TABLES.alerts}",
        "checkpoint": f"{CHECKPOINT_BASE}/alerts",
    },
]