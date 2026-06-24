locals {
  project_root  = var.project_root != null ? var.project_root : abspath("${path.module}/../..")
  minio_volumes = var.minio_data_host_path != null ? [
    {
      host_path      = var.minio_data_host_path
      container_path = "/data"
    }
  ] : []
}

# --- MinIO ---
resource "docker_container" "minio" {
  name    = "minio"
  image   = docker_image.minio.image_id
  command = ["server", "/data", "--console-address", ":9001"]

  env = [
    "MINIO_ROOT_USER=${var.minio_root_user}",
    "MINIO_ROOT_PASSWORD=${var.minio_root_password}",
  ]

  ports {
    internal = 9000
    external = 9000
  }
  ports {
    internal = 9001
    external = 9001
  }

  dynamic "volumes" {
    for_each = local.minio_volumes
    content {
      host_path      = volumes.value.host_path
      container_path = volumes.value.container_path
    }
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  healthcheck {
    test         = ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
    interval     = "10s"
    timeout      = "30s"
    retries      = 5
    start_period = "30s"
  }

  remove_volumes = false
}

# --- Catalog Database (Postgres) ---
resource "docker_container" "catalog_db" {
  name  = "polaris-db"
  image = docker_image.postgres.image_id

  env = [
    "POSTGRES_DB=${var.polaris_backend_db}",
    "POSTGRES_USER=${var.postgres_user}",
    "POSTGRES_PASSWORD=${var.postgres_password}",
  ]

  volumes {
    volume_name    = docker_volume.pg_data.name
    container_path = "/var/lib/postgresql/data"
  }

  networks_advanced {
    name    = docker_network.lakehouse.name
    aliases = ["catalog-db"]
  }

  healthcheck {
    test         = ["CMD-SHELL", "pg_isready -U ${var.postgres_user}"]
    interval     = "5s"
    retries      = 10
  }

  remove_volumes = false
}

# --- Catalog Bootstrap (one-shot) ---
resource "docker_container" "catalog_bootstrap" {
  name  = "catalog-bootstrap"
  image = docker_image.polaris_admin_tool.image_id

  env = [
    "polaris.persistence.type=relational-jdbc",
    "quarkus.datasource.username=${var.postgres_user}",
    "quarkus.datasource.password=${var.postgres_password}",
    "quarkus.datasource.jdbc.url=jdbc:postgresql://catalog-db:5432/${var.polaris_backend_db}",
  ]

  command = [
    "bootstrap",
    "-r", var.polaris_realm,
    "-c", "${var.polaris_realm},${var.polaris_admin_user},${var.polaris_admin_password}",
  ]

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  must_run   = false
  rm         = true
  start      = true

  depends_on = [
    docker_container.catalog_db,
  ]
}

# --- Polaris Catalog ---
resource "docker_container" "catalog" {
  name  = "polaris"
  image = docker_image.polaris.image_id

  env = [
    "polaris.persistence.type=relational-jdbc",
    "quarkus.datasource.username=${var.postgres_user}",
    "quarkus.datasource.password=${var.postgres_password}",
    "quarkus.datasource.jdbc.url=jdbc:postgresql://catalog-db:5432/${var.polaris_backend_db}",
    "AWS_ACCESS_KEY_ID=${var.minio_root_user}",
    "AWS_SECRET_ACCESS_KEY=${var.minio_root_password}",
  ]

  ports {
    internal = 8181
    external = 8181
  }
  ports {
    internal = 8182
    external = 8182
  }

  volumes {
    volume_name    = docker_volume.polaris_data.name
    container_path = "/opt/polaris"
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  healthcheck {
    test         = ["CMD", "curl", "-f", "http://localhost:8182/q/health"]
    interval     = "10s"
    timeout      = "30s"
    retries      = 5
    start_period = "30s"
  }

  depends_on = [
    docker_container.catalog_db,
    docker_container.minio,
    docker_container.catalog_bootstrap,
  ]

  remove_volumes = false
}

# --- Kafka (KRaft mode) ---
resource "docker_container" "kafka" {
  name  = "kafka"
  image = docker_image.kafka.image_id

  env = [
    "KAFKA_KRAFT_MODE=true",
    "KAFKA_PROCESS_ROLES=controller,broker",
    "KAFKA_NODE_ID=1",
    "KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093",
    "KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
    "KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT",
    "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
    "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092",
    "KAFKA_LOG_DIRS=/var/lib/kafka/data",
    "KAFKA_AUTO_CREATE_TOPICS_ENABLE=true",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
    "KAFKA_LOG_RETENTION_HOURS=168",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
    "CLUSTER_ID=${var.kafka_cluster_id}",
    "KAFKA_HEAP_OPTS=${var.kafka_heap_opts}",
  ]

  ports {
    internal = 9092
    external = 9092
  }
  ports {
    internal = 9093
    external = 9093
  }

  volumes {
    volume_name    = docker_volume.kafka_data.name
    container_path = "/var/lib/kafka/data"
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  healthcheck {
    test         = ["CMD", "kafka-topics", "--list", "--bootstrap-server", "localhost:9092"]
    interval     = "30s"
    timeout      = "10s"
    retries      = 5
    start_period = "10s"
  }

  remove_volumes = false
}

# --- Spark Master ---
resource "docker_container" "spark_master" {
  name  = "spark-master"
  image = docker_image.spark.image_id

  command = [
    "/opt/spark/bin/spark-class",
    "org.apache.spark.deploy.master.Master",
  ]

  env = [
    "SPARK_MODE=master",
    "SPARK_MASTER_HOST=spark-master",
    "SPARK_MASTER_PORT=7077",
    "SPARK_MASTER_WEBUI_PORT=8080",
    "PYSPARK_PYTHON=python3",
    "AWS_ACCESS_KEY_ID=${var.minio_root_user}",
    "AWS_SECRET_ACCESS_KEY=${var.minio_root_password}",
  ]

  ports {
    internal = 7077
    external = 7077
  }
  ports {
    internal = 8080
    external = 8080
  }

  volumes {
    host_path      = local.project_root
    container_path = "/workspace/cnc"
  }
  volumes {
    host_path      = "${local.project_root}/conf/spark/spark-defaults.conf"
    container_path = "/opt/spark/conf/spark-defaults.conf"
  }
  volumes {
    volume_name    = docker_volume.ivy2_cache.name
    container_path = "/opt/spark/.ivy2"
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  depends_on = [
    docker_container.minio,
    docker_container.catalog,
    docker_container.kafka,
  ]

  remove_volumes = false
}

# --- Spark Worker ---
resource "docker_container" "spark_worker" {
  name  = "spark-worker"
  image = docker_image.spark.image_id

  command = [
    "/opt/spark/bin/spark-class",
    "org.apache.spark.deploy.worker.Worker",
    "spark://spark-master:7077",
  ]

  env = [
    "SPARK_MODE=worker",
    "SPARK_MASTER_URL=spark://spark-master:7077",
    "SPARK_WORKER_MEMORY=${var.spark_worker_memory}",
    "SPARK_WORKER_CORES=${var.spark_worker_cores}",
    "PYSPARK_PYTHON=python3",
    "AWS_ACCESS_KEY_ID=${var.minio_root_user}",
    "AWS_SECRET_ACCESS_KEY=${var.minio_root_password}",
  ]

  volumes {
    host_path      = local.project_root
    container_path = "/workspace/cnc"
  }
  volumes {
    host_path      = "${local.project_root}/conf/spark/spark-defaults.conf"
    container_path = "/opt/spark/conf/spark-defaults.conf"
  }
  volumes {
    volume_name    = docker_volume.ivy2_cache.name
    container_path = "/opt/spark/.ivy2"
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  depends_on = [
    docker_container.spark_master,
  ]

  remove_volumes = false
}

# --- Data Simulator ---
resource "docker_container" "simulator" {
  name  = "data-simulator"
  image = docker_image.python.image_id

  command = [
    "sh", "-c",
    "pip install -q kafka-python faker python-dotenv tenacity && while true; do python3 /workspace/cnc/services/simulator/test.py; sleep 5; done"
  ]

  env = [
    "KAFKA_BROKER=kafka:9092",
    "KAFKA_TOPIC_TELEMETRY=cnc.telemetry",
    "KAFKA_TOPIC_FAILURES=cnc.failures",
    "KAFKA_TOPIC_MAINTENANCE=cnc.maintenance",
    "KAFKA_TOPIC_QUALITY=cnc.quality",
    "KAFKA_TOPIC_ORDERS=cnc.orders",
    "KAFKA_TOPIC_ALERTS=cnc.alerts",
    "SIMULATOR_EVENT_RATE_PER_SECOND=15",
    "SIMULATOR_FAILURE_PROBABILITY=0.02",
    "SIMULATOR_QUALITY_PROBABILITY=0.20",
    "SIMULATOR_ORDER_PROBABILITY=0.12",
    "SIMULATOR_MAINTENANCE_PROBABILITY=0.04",
  ]

  volumes {
    host_path      = local.project_root
    container_path = "/workspace/cnc"
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  depends_on = [
    docker_container.kafka,
  ]

  remove_volumes = false
}