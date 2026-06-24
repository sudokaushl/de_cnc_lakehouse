resource "docker_volume" "kafka_data" {
    name = "kafka-data"
}

resource "docker_volume" "pg_data" {
    name = "pg-data"
}

resource "docker_volume" "polaris_data" {
    name = "polaris-data"
}

resource "docker_volume" "ivy2_cache" {
    name = "ivy2-cache"
}