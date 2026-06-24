from dataclasses import dataclass
import os


@dataclass(frozen=True)
class DataSimulatorSetting:
    kafka_broker: str = os.getenv("KAFKA_BROKER", "localhost:9092")
    telemetry_topic: str = os.getenv("KAFKA_TOPIC_TELEMETRY", "cnc.telemetry")
    failures_topic: str = os.getenv("KAFKA_TOPIC_FAILURES", "cnc.failures")
    maintenance_topic: str = os.getenv("KAFKA_TOPIC_MAINTENANCE", "cnc.maintenance")
    quality_topic: str = os.getenv("KAFKA_TOPIC_MAINTENANCE", "cnc.maintenance")
    orders_topic: str = os.getenv("KAFKA_TOPIC_ORDERS", "cnc.orders")
    alerts_topic: str = os.getenv("KAFKA_TOPIC_FAILURES", "cnc.alerts")

    event_rate_per_second: int = int(os.getenv("SIMULATOR_EVENT_RATE_PER_SECOND", "15"))
    failure_probability: float = float(os.getenv("SIMULATOR_FAILURE_PROBABILITY", "0.02"))
    quality_probability: float = float(os.getenv("SIMULATOR_QUALITY_PROBABILITY", "0.20"))
    order_probability: float = float(os.getenv("SIMULATOR_ORDER_PROBABILITY", "0.12"))
    maintenance_probability: float = float(os.getenv("SIMULATOR_MAINTENANCE_PROBABILITY", "0.04"))