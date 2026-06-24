variable "aws_access_key" {
    description = "MINIO AWS Access Key"
    type = string
}

variable "aws_secret_key" {
    description = "MINIO AWS Access Key"
    type = string
    sensitive = true
}

variable "aws_region" {
    description = "MINIO AWS Region"
    type = string
    default = "us-east-1"
}

variable "docker_host" {
    description = "Docker daemon socket to connect to"
    type = string
    default = "unix:///var/run/docker.sock"
}

variable "kafka_cluster_id" {
    description = "Kafka cluster id for KRaft mode"
    type = string
    default = "Mk3OEYBSD34fcwNTJENDM2Qk"
}

variable "kafka_heap_opts" {
    description = "Kafka JVM heap options"
    type = string
    default = "-Xmx2G -Xms2G"
}

variable "minio_root_user" {
    description = "MiniIO root user"
    type = string
    sensitive = false
    default = "minio"
}

variable "minio_root_password" {
    description = "MiniIO root user password"
    type = string
    sensitive = true
}

variable "minio_data_host_path" {
    description = "Host path to mount for Minio"
    type = string
    default = null # Using docker volume
}

variable "network_name" {
    description = "value"
    type = string
    default = "lakehouse"
}



variable "polaris_admin_user" {
    description = "Polaris admin principal"
    type = string
    default = "polaris"
}

variable "polaris_admin_password" {
    description = "Polaris admin password"
    type = string
    sensitive = true
}

variable "polaris_backend_db" {
    description = "Polaris backedn database name"
    type = string
    default = "polaris"
}

variable "polaris_realm" {
    description = "Polaris admin realm name"
    type = string
    default = "POLARIS"
}

variable "postgres_user" {
    description = "Postgres user"
    type = string
    default = "postgres"
}

variable "postgres_password" {
    description = "Postgres password"
    type = string
    sensitive = true
}

variable "project_root" {
  description = "Project root directory for bind mounts (default: auto-detected from path)"
  type        = string
  default     = null
}

variable "spark_worker_cores" {
    description = "Spark workers cores"
    type = string
    default = "2"
}

variable "spark_worker_memory" {
    description = "Spark workers memory"
    type = string
    default = "4G"
}