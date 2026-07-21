# =============================================================================
# Stream Catalog Business Metadata (Principle 2/4: self-describing products)
# A single "DataProduct" business metadata type with standardized attributes is
# bound to every topic, giving each data product a clear owner, contact, SLA,
# classification and update frequency in the Data Portal.
# =============================================================================

resource "confluent_business_metadata" "data_product" {
  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.main.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.env_manager_sr.id
    secret = confluent_api_key.env_manager_sr.secret
  }

  name        = "DataProduct"
  description = "Standardized BA data product metadata (domain, ownership, SLA, classification)."

  attribute_definition {
    name = "domain"
  }
  attribute_definition {
    name = "owner"
  }
  attribute_definition {
    name = "owner_email"
  }
  attribute_definition {
    name = "data_classification"
  }
  attribute_definition {
    name = "sla"
  }
  attribute_definition {
    name = "update_frequency"
  }
  attribute_definition {
    name = "description"
  }
}

resource "confluent_business_metadata_binding" "topic" {
  for_each = local.topics

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.main.id
  }
  rest_endpoint = data.confluent_schema_registry_cluster.main.rest_endpoint
  credentials {
    key    = confluent_api_key.env_manager_sr.id
    secret = confluent_api_key.env_manager_sr.secret
  }

  business_metadata_name = confluent_business_metadata.data_product.name
  entity_name            = "${local.sr_cluster_id}:${local.kafka_id}:${each.key}"
  entity_type            = "kafka_topic"

  attributes = {
    domain              = local.domains[each.value.domain].display_name
    owner               = local.domains[each.value.domain].owner
    owner_email         = local.domains[each.value.domain].owner_email
    data_classification = each.value.classification
    sla                 = each.value.sla
    update_frequency    = each.value.update_frequency
    description         = each.value.description
  }

  depends_on = [
    confluent_kafka_topic.operational,
    confluent_flink_statement.create_person360,
  ]
}
