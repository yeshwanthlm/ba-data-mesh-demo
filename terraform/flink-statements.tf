# =============================================================================
# Flink SQL statements (Principle 3: Self-Serve stream processing)
# The Statistik domain (principal = statistik-sa) creates and populates the
# Arbeitssuchender 360 analytical data product. Statements are submitted with
# the env-manager Flink API key.
# =============================================================================

locals {
  flink_properties = {
    "sql.current-catalog"  = confluent_environment.main.display_name
    "sql.current-database" = confluent_kafka_cluster.standard.display_name
  }
}

# Step 1: DDL that creates the person360 product table (topic + Avro schemas).
resource "confluent_flink_statement" "create_person360" {
  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = confluent_environment.main.id
  }
  compute_pool {
    id = confluent_flink_compute_pool.main.id
  }
  principal {
    id = confluent_service_account.domain["statistik"].id
  }

  statement_name = "${local.name_prefix}-create-person360"
  statement      = file("${path.module}/flink/01_create_person360.sql")
  properties     = local.flink_properties
  rest_endpoint  = data.confluent_flink_region.main.rest_endpoint

  credentials {
    key    = confluent_api_key.env_manager_flink.id
    secret = confluent_api_key.env_manager_flink.secret
  }

  depends_on = [
    confluent_role_binding.statistik_flink_developer,
    confluent_role_binding.env_manager_assigner_statistik,
    confluent_kafka_topic.operational,
    confluent_schema.value,
  ]
}

# Step 2: Continuous INSERT that populates the product from all source domains.
resource "confluent_flink_statement" "insert_person360" {
  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = confluent_environment.main.id
  }
  compute_pool {
    id = confluent_flink_compute_pool.main.id
  }
  principal {
    id = confluent_service_account.domain["statistik"].id
  }

  statement_name = "${local.name_prefix}-insert-person360"
  statement      = file("${path.module}/flink/02_insert_person360.sql")
  properties     = local.flink_properties
  rest_endpoint  = data.confluent_flink_region.main.rest_endpoint

  credentials {
    key    = confluent_api_key.env_manager_flink.id
    secret = confluent_api_key.env_manager_flink.secret
  }

  depends_on = [
    confluent_flink_statement.create_person360,
    # The upsert sink is transactional; its transactional-id + topic write
    # bindings must exist before the pipeline starts.
    confluent_role_binding.domain,
  ]
}
