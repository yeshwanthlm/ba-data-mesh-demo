# =============================================================================
# Kafka topics (Principle 2: Data as a Product)
# Operational topics are created here. The analytical product
# (statistik.arbeitssuchende.person360) is created by Flink DDL instead so the
# Statistik domain fully owns its product definition.
# =============================================================================

# Kafka API key for the env-manager account, used to administer topics.
resource "confluent_api_key" "env_manager_kafka" {
  display_name = "${local.name_prefix}-env-manager-kafka-key"
  description  = "Kafka API key used by Terraform to create/administer topics"

  owner {
    id          = confluent_service_account.env_manager.id
    api_version = confluent_service_account.env_manager.api_version
    kind        = confluent_service_account.env_manager.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.standard.id
    api_version = confluent_kafka_cluster.standard.api_version
    kind        = confluent_kafka_cluster.standard.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [confluent_role_binding.env_manager_admin]
}

resource "confluent_kafka_topic" "operational" {
  for_each = local.python_topics

  kafka_cluster {
    id = confluent_kafka_cluster.standard.id
  }
  topic_name       = each.key
  partitions_count = var.topic_partitions
  rest_endpoint    = confluent_kafka_cluster.standard.rest_endpoint

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "604800000" # 7 days
  }

  credentials {
    key    = confluent_api_key.env_manager_kafka.id
    secret = confluent_api_key.env_manager_kafka.secret
  }

  lifecycle {
    prevent_destroy = false
  }
}
