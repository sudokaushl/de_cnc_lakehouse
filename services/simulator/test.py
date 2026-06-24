# tests/test_simulator_integration.py
from producer import EventProducer
from generator import FactoryEventGenerator
from config import DataSimulatorSetting

def test_produce_events():
    settings = DataSimulatorSetting()
    producer = EventProducer(settings.kafka_broker)
    generator = FactoryEventGenerator(settings)
    
    message_count = 0
    for topic, event in generator.iter_events():
        producer.publish(
            topic=topic,
            key=event.get("machine_id", "unknown"),
            payload=event
        )
        message_count += 1
        print(f"✓ Published to {topic}: {event.get('machine_id')}")
    
    producer.flush()
    print(f"\n✓ Total messages published: {message_count}")

if __name__ == "__main__":
    test_produce_events()