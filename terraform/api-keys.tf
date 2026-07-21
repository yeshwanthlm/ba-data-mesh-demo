# =============================================================================
# API Keys (authentication for each service account)
#  - Per-domain Kafka keys: used by the Python producers.
#  - Per-domain Schema Registry keys: used to serialize Avro on produce.
#  - env-manager SR key: used by Terraform to register schemas/tags/metadata.
#  - env-manager Flink key: used by Terraform to submit Flink statements.
# =============================================================================

# --- Per-domain Kafka API keys ---
resource "confluent_api_key" "domain_kafka" {
  for_each = local.domains

  display_name = "${local.name_prefix}-${each.key}-kafka-key"
  description  = "Kafka API key for the ${each.value.display_name} domain service account"

  owner {
    id          = confluent_service_account.domain[each.key].id
    api_version = confluent_service_account.domain[each.key].api_version
    kind        = confluent_service_account.domain[each.key].kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.standard.id
    api_version = confluent_kafka_cluster.standard.api_version
    kind        = confluent_kafka_cluster.standard.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  # Role bindings must exist first so the key can actually be used.
  depends_on = [confluent_role_binding.domain]
}

# --- Per-domain Schema Registry API keys ---
resource "confluent_api_key" "domain_sr" {
  for_each = local.domains

  display_name = "${local.name_prefix}-${each.key}-sr-key"
  description  = "Schema Registry API key for the ${each.value.display_name} domain service account"

  owner {
    id          = confluent_service_account.domain[each.key].id
    api_version = confluent_service_account.domain[each.key].api_version
    kind        = confluent_service_account.domain[each.key].kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.main.id
    api_version = data.confluent_schema_registry_cluster.main.api_version
    kind        = data.confluent_schema_registry_cluster.main.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [confluent_role_binding.domain]
}

# --- Platform account: Schema Registry key (schema/tag/business-metadata mgmt) ---
resource "confluent_api_key" "env_manager_sr" {
  display_name = "${local.name_prefix}-env-manager-sr-key"
  description  = "Schema Registry API key used by Terraform for schema + catalog governance"

  owner {
    id          = confluent_service_account.env_manager.id
    api_version = confluent_service_account.env_manager.api_version
    kind        = confluent_service_account.env_manager.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.main.id
    api_version = data.confluent_schema_registry_cluster.main.api_version
    kind        = data.confluent_schema_registry_cluster.main.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [confluent_role_binding.env_manager_admin]
}

# --- Platform account: Flink API key (statement submission) ---
resource "confluent_api_key" "env_manager_flink" {
  display_name = "${local.name_prefix}-env-manager-flink-key"
  description  = "Flink API key used by Terraform to submit Flink statements"

  owner {
    id          = confluent_service_account.env_manager.id
    api_version = confluent_service_account.env_manager.api_version
    kind        = confluent_service_account.env_manager.kind
  }

  managed_resource {
    id          = data.confluent_flink_region.main.id
    api_version = data.confluent_flink_region.main.api_version
    kind        = data.confluent_flink_region.main.kind

    environment {
      id = confluent_environment.main.id
    }
  }

  depends_on = [
    confluent_role_binding.env_manager_admin,
    confluent_role_binding.env_manager_assigner_statistik,
  ]
}
