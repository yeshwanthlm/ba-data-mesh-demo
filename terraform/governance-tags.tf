# =============================================================================
# Stream Catalog Tags (Principle 4: Federated Governance)
# Standardized, org-wide classification tags applied to topics. Requires the
# ADVANCED Stream Governance package.
# =============================================================================

locals {
  # Catalog identifiers
  sr_cluster_id = data.confluent_schema_registry_cluster.main.id
  kafka_id      = confluent_kafka_cluster.standard.id

  # Human-readable descriptions for every tag used across the model.
  tag_definitions = {
    PII             = "Contains personally identifiable information (GDPR Art. 4)."
    GDPR            = "Subject to GDPR / DSGVO processing and retention rules."
    Sensitive       = "Sensitive data (e.g. financial) requiring elevated protection."
    Operational     = "Operational source event stream owned by a domain."
    Analytics       = "Analytical data set intended for reporting / ML consumption."
    CoreDataProduct = "Certified core data product with an owner and SLA."
    Governance      = "Governance / compliance monitoring stream."
  }

  # Flatten topics -> tags into one binding per (topic, tag).
  tag_bindings = merge([
    for topic_name, topic in local.topics : {
      for tag in topic.tags :
      "${topic_name}|${tag}" => {
        topic = topic_name
        tag   = tag
      }
    }
  ]...)
}

resource "confluent_tag" "definition" {
  for_each = local.tag_definitions

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.main.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.env_manager_sr.id
    secret = confluent_api_key.env_manager_sr.secret
  }

  name        = each.key
  description = each.value
}

resource "confluent_tag_binding" "topic" {
  for_each = local.tag_bindings

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.main.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.env_manager_sr.id
    secret = confluent_api_key.env_manager_sr.secret
  }

  tag_name    = confluent_tag.definition[each.value.tag].name
  entity_name = "${local.sr_cluster_id}:${local.kafka_id}:${each.value.topic}"
  entity_type = "kafka_topic"

  # Ensure both operational topics and the Flink-created product exist first.
  depends_on = [
    confluent_kafka_topic.operational,
    confluent_flink_statement.create_person360,
  ]
}
