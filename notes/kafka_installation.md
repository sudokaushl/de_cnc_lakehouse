# Kafka KRaft Mode — Project Setup

---

## Docker Image
- `confluentinc/cp-kafka:latest`
- KRaft mode (no ZooKeeper)
- Single node acting as both `controller` and `broker`

## Container Configuration
```
KAFKA_KRAFT_MODE=true
KAFKA_PROCESS_ROLES=controller,broker
KAFKA_NODE_ID=1
KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093
KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
KAFKA_LOG_DIRS=/var/lib/kafka/data
KAFKA_AUTO_CREATE_TOPICS_ENABLE=true
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
KAFKA_LOG_RETENTION_HOURS=168
KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0
CLUSTER_ID=Mk3OEYBSD34fcwNTJENDM2Qk
KAFKA_HEAP_OPTS=-Xmx2G -Xms2G
```

Health check: `kafka-topics --list --bootstrap-server localhost:9092`

## Topics Created
6 topics, each with 3 partitions, replication factor 1:

| Topic | Domain |
|---|---|
| `cnc.telemetry` | Machine sensor readings |
| `cnc.failures` | Machine failure events |
| `cnc.maintenance` | Maintenance alerts |
| `cnc.quality` | Quality inspections |
| `cnc.orders` | Production orders |
| `cnc.alerts` | Operational alerts |

## Bootstrap Server Addressing
| Context | Address |
|---|---|
| Inside Docker network | `kafka:9092` |
| From host (`docker exec`) | `localhost:9092` |
| From host via network | Add `127.0.0.1 kafka` to `/etc/hosts` |

## Useful Commands

```bash
# List topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe a topic
docker exec kafka kafka-topics --describe --topic cnc.telemetry --bootstrap-server localhost:9092

# Consume messages
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic cnc.telemetry \
  --from-beginning \
  --max-messages 10

# Check message counts per topic
docker exec kafka kafka-log-dirs \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic-list cnc.telemetry,cnc.failures,cnc.maintenance,cnc.quality,cnc.orders,cnc.alerts

# Delete all records in a topic
docker exec kafka kafka-delete-records \
  --bootstrap-server localhost:9092 \
  --offset-json-file /tmp/delete-records.json
# Use offset=-1 to delete everything

# Delete and recreate topics (requires delete.topic.enable=true)
for topic in cnc.telemetry cnc.failures cnc.maintenance cnc.quality cnc.orders cnc.alerts; do
  docker exec kafka kafka-topics --delete --topic "$topic" --bootstrap-server localhost:9092
done
```

## Data Directory Structure

```
/var/lib/kafka/data/
├── meta.properties                  ← broker identity (node.id, cluster.id)
├── __consumer_offsets-0/           ← internal: committed offsets
├── __cluster_metadata-0/           ← KRaft metadata log
└── cnc.telemetry-0/               ← your topic, partition 0
    ├── 00000000000000000000.log    ← messages (binary)
    ├── 00000000000000000000.index  ← offset→byte-position index
    ├── 00000000000000000000.timeindex ← timestamp index
    ├── leader-epoch-checkpoint
    └── partition.metadata
```

Key files:
- `meta.properties` — If deleted or mismatched, Kafka refuses to start (fix: delete `./data` and restart)
- `.index` files — Pre-allocated at 10MB (`log.index.size.max.bytes`), sparse on disk
- `leader-epoch-checkpoint` — Tracks leader election epochs for consistency after failover
