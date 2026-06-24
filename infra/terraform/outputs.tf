output "network" {
  description = "Docker network name"
  value       = docker_network.lakehouse.name
}

output "minio_console_url" {
  description = "MinIO web console URL"
  value       = "http://localhost:9001"
}

output "minio_api_url" {
  description = "MinIO S3 API URL"
  value       = "http://localhost:9000"
}

output "polaris_url" {
  description = "Polaris catalog URL"
  value       = "http://localhost:8181"
}

output "polaris_health_url" {
  description = "Polaris health check URL"
  value       = "http://localhost:8182/q/health"
}

output "kafka_bootstrap_server" {
  description = "Kafka bootstrap server"
  value       = "localhost:9092"
}

output "spark_master_url" {
  description = "Spark master URL"
  value       = "spark://localhost:7077"
}

output "spark_webui_url" {
  description = "Spark master web UI"
  value       = "http://localhost:8080"
}

output "catalog_db_connection" {
  description = "Catalog database JDBC connection string"
  value       = "jdbc:postgresql://localhost:5432/${var.polaris_backend_db}"
  sensitive   = true
}
