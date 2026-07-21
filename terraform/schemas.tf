# =============================================================================
# Avro value schemas (Principle 2/4: trustworthy, self-describing contracts)
# Registered under <topic>-value with BACKWARD compatibility (Confluent default,
# safe for consumer evolution). Only operational topics are registered here;
# Flink registers the person360 value schema when it creates the product table.
# =============================================================================

resource "confluent_schema" "value" {
  for_each = local.python_topics

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.main.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.main.rest_endpoint

  subject_name = "${each.key}-value"
  format       = "AVRO"
  schema       = file("${path.module}/schemas/avro/${each.value.schema_file}")

  credentials {
    key    = confluent_api_key.env_manager_sr.id
    secret = confluent_api_key.env_manager_sr.secret
  }

  lifecycle {
    prevent_destroy = false
  }
}
