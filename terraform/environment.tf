# =============================================================================
# Environment + Schema Registry (Principle 4: Federated Governance)
# The ADVANCED Stream Governance package unlocks business metadata, tags and
# the Data Portal used to demonstrate self-service discovery.
# =============================================================================

resource "confluent_environment" "main" {
  display_name = var.environment_name

  stream_governance {
    package = var.stream_governance_package
  }

  lifecycle {
    prevent_destroy = false
  }
}

# Schema Registry is auto-provisioned with the environment. We read it back so
# we can register schemas, tags and business metadata against it.
data "confluent_schema_registry_cluster" "main" {
  environment {
    id = confluent_environment.main.id
  }

  depends_on = [
    confluent_kafka_cluster.standard
  ]
}
