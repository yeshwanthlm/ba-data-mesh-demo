# =============================================================================
# Standard Kafka cluster (supports RBAC, required for role-binding based
# domain isolation) + Flink compute pool for stream processing.
# =============================================================================

resource "confluent_kafka_cluster" "standard" {
  display_name = "${local.name_prefix}-data-mesh-cluster"
  availability = "SINGLE_ZONE"
  cloud        = var.cloud_provider
  region       = var.cloud_region

  standard {}

  environment {
    id = confluent_environment.main.id
  }

  lifecycle {
    prevent_destroy = false
  }
}

# Flink region metadata (REST endpoint used to submit statements).
data "confluent_flink_region" "main" {
  cloud  = var.cloud_provider
  region = var.cloud_region
}

# Principle 3: Self-Serve Platform - a Flink compute pool the Statistik domain
# uses to build analytical products without a central data-engineering team.
resource "confluent_flink_compute_pool" "main" {
  display_name = "${local.name_prefix}-flink-pool"
  cloud        = var.cloud_provider
  region       = var.cloud_region
  max_cfu      = var.flink_max_cfu

  environment {
    id = confluent_environment.main.id
  }

  lifecycle {
    prevent_destroy = false
  }
}
