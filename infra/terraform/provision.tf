# Health Checks
resource "null_resource" "wait_for_minio" {
  triggers = {
    container_id = docker_container.minio.id
  }
  provisioner "local-exec" {
    command = <<EOF
      echo "Waiting for MinIO..."
      for i in $(seq 1 30); do
        curl -sf http://localhost:9000/minio/health/live && break
        sleep 2
      done
      curl -sf http://localhost:9000/minio/health/live
    EOF
  }
  depends_on = [docker_container.minio]
}

resource "null_resource" "wait_for_kafka" {
  triggers = {
    container_id = docker_container.kafka.id
  }
  provisioner "local-exec" {
    command = <<EOF
      echo "Waiting for Kafka broker to be ready..."
      for i in $(seq 1 60); do
        docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 >/dev/null 2>&1 && break
        sleep 3
      done
      docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
    EOF
  }
  depends_on = [docker_container.kafka]
}

resource "null_resource" "wait_for_polaris" {
  triggers = {
    container_id = docker_container.catalog.id
  }
  provisioner "local-exec" {
    command = <<EOF
      echo "Waiting for Polaris to be healthy..."
      for i in $(seq 1 60); do
        status=$(docker inspect --format='{{.State.Health.Status}}' polaris 2>/dev/null)
        if [ "$status" = "healthy" ]; then
          echo "Polaris container is healthy"
          break
        fi
        if [ "$status" = "unhealthy" ]; then
          echo "Polaris container is unhealthy - check logs: docker logs polaris"
          exit 1
        fi
        printf "."
        sleep 5
      done
    EOF
  }
  depends_on = [docker_container.catalog]
}

# Minio buckets
resource "null_resource" "minio_buckets" {
  triggers = {
    minio_id = docker_container.minio.id
  }
  provisioner "local-exec" {
    command = <<EOF
      docker exec minio mc alias set local http://localhost:9000 "$MINIO_USER" "$MINIO_PASSWORD"
      for bucket in warehouse cnc-raw; do
        docker exec minio mc mb "local/$bucket" --ignore-existing
      done
    EOF
    environment = {
      MINIO_USER     = var.minio_root_user
      MINIO_PASSWORD = var.minio_root_password
    }
  }
  depends_on = [null_resource.wait_for_minio]
}

# Kafka topics
resource "null_resource" "kafka_topics" {
  triggers = {
    kafka_id = docker_container.kafka.id
  }
  provisioner "local-exec" {
    command = <<EOF
      for topic in cnc.telemetry cnc.failures cnc.maintenance cnc.quality cnc.orders cnc.alerts; do
        docker exec kafka kafka-topics --create \
          --topic "$topic" \
          --bootstrap-server localhost:9092 \
          --partitions 3 \
          --replication-factor 1 \
          --if-not-exists
      done
    EOF
  }
  depends_on = [null_resource.wait_for_kafka]
}

# Polaris catalog bootstrap
resource "null_resource" "polaris_bootstrap" {
  triggers = {
    script_hash = filesha256("${local.project_root}/bootstrap.py")
    realm       = var.polaris_realm
  }
  provisioner "local-exec" {
    working_dir = local.project_root
    command     = "python3 bootstrap.py"
  }
  depends_on = [null_resource.wait_for_polaris]
}

# Spark namespace & table init
resource "null_resource" "spark_init" {
  triggers = {
    spark_id           = docker_container.spark_master.id
    bootstrap_hash     = filesha256("${local.project_root}/bootstrap.py")
  }
  provisioner "local-exec" {
    working_dir = local.project_root
    command = <<EOF
      docker cp conf/spark/spark-defaults.conf spark-master:/opt/spark/conf/spark-defaults.conf
      docker cp conf/spark/spark-defaults.conf spark-worker:/opt/spark/conf/spark-defaults.conf
      docker exec -e PYTHONPATH=/workspace/cnc/pipeline spark-master /opt/spark/bin/spark-submit /workspace/cnc/pipeline/init/create_tables.py
    EOF
  }
  depends_on = [
    docker_container.spark_master,
    null_resource.polaris_bootstrap,
    null_resource.kafka_topics,
    null_resource.minio_buckets,
  ]
}
