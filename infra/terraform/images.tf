resource "docker_image" "kafka" {
  name = "confluentinc/cp-kafka:latest"
  keep_locally = true
}

resource "docker_image" "minio" {
  name = "minio/minio:latest"
  keep_locally = true
}

resource "docker_image" "polaris" {
  name = "apache/polaris:latest"
  keep_locally = true
}

resource "docker_image" "polaris_admin_tool" {
  name = "apache/polaris-admin-tool:latest"
  keep_locally = true
}

resource "docker_image" "postgres" {
  name = "postgres:16-alpine"
  keep_locally = true
}

resource "docker_image" "python" {
  name = "python:3.12-slim"
  keep_locally = true
}

resource "docker_image" "spark" {
  name = "spark-custom:latest"
  keep_locally = true

  build {
    context = local.project_root
    dockerfile = "infra/docker/spark/Dockerfile"
    tag = ["spark-custom:latest"]
  }
}