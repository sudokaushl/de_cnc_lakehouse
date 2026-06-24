resource "docker_network" "lakehouse" {
    name = var.network_name
    driver = "bridge"
}