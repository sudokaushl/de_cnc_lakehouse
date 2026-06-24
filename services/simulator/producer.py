import json
import logging

from kafka import KafkaProducer
from tenacity import retry, stop_after_attempt, wait_fixed
from typing import Dict

LOGGER = logging.getLogger(__name__)

class EventProducer:
    def __init__(self, broker: str) -> None:
        self._producer = KafkaProducer(
            bootstrap_servers=broker,
            acks="all",
            linger_ms=100,
            value_serializer=lambda payload: json.dumps(payload).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
        )

    @retry(wait=wait_fixed(2), stop=stop_after_attempt, reraise=True)
    def publish(self, topic: str, key: str, payload: Dict) -> None:
        future = self._producer.send(topic=topic, key=key, value=payload)
        meta = future.get(timeout=10)
        LOGGER.debug(
            "Published topic=%s partition=%s offset=%s key=%s",
            meta.topic,
            meta.partition,
            meta.offset,
            key,
        )

    def flush(self) -> None:
        self._producer.flush()