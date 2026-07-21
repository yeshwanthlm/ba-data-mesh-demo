# =============================================================================
# Outputs - consumed by the Python producers (via `terraform output -json`) and
# for human reference. Sensitive values are marked accordingly.
# =============================================================================

output "environment_id" {
  description = "Confluent Cloud environment ID"
  value       = confluent_environment.main.id
}

output "kafka_cluster_id" {
  description = "Kafka cluster ID"
  value       = confluent_kafka_cluster.standard.id
}

output "kafka_bootstrap_endpoint" {
  description = "Kafka bootstrap servers (strip the SASL_SSL:// prefix for clients)"
  value       = confluent_kafka_cluster.standard.bootstrap_endpoint
}

output "kafka_rest_endpoint" {
  description = "Kafka REST endpoint"
  value       = confluent_kafka_cluster.standard.rest_endpoint
}

output "schema_registry_id" {
  description = "Schema Registry cluster ID"
  value       = data.confluent_schema_registry_cluster.main.id
}

output "schema_registry_rest_endpoint" {
  description = "Schema Registry REST endpoint"
  value       = data.confluent_schema_registry_cluster.main.rest_endpoint
}

output "flink_compute_pool_id" {
  description = "Flink compute pool ID"
  value       = confluent_flink_compute_pool.main.id
}

output "flink_rest_endpoint" {
  description = "Flink region REST endpoint"
  value       = data.confluent_flink_region.main.rest_endpoint
}

output "topics" {
  description = "All topics in the data mesh keyed by name"
  value       = keys(local.topics)
}

# --- Per-domain credentials (sensitive) - used by the Python producers ---
output "domain_kafka_api_keys" {
  description = "Per-domain Kafka API key IDs"
  value       = { for k, v in confluent_api_key.domain_kafka : k => v.id }
  sensitive   = true
}

output "domain_kafka_api_secrets" {
  description = "Per-domain Kafka API key secrets"
  value       = { for k, v in confluent_api_key.domain_kafka : k => v.secret }
  sensitive   = true
}

output "domain_sr_api_keys" {
  description = "Per-domain Schema Registry API key IDs"
  value       = { for k, v in confluent_api_key.domain_sr : k => v.id }
  sensitive   = true
}

output "domain_sr_api_secrets" {
  description = "Per-domain Schema Registry API key secrets"
  value       = { for k, v in confluent_api_key.domain_sr : k => v.secret }
  sensitive   = true
}

# --- Consolidated connection bundle for the producers (single sensitive blob) ---
output "producer_connection" {
  description = "Everything the Python producers need. Read with: terraform output -json producer_connection"
  sensitive   = true
  value = {
    bootstrap_servers   = replace(confluent_kafka_cluster.standard.bootstrap_endpoint, "SASL_SSL://", "")
    schema_registry_url = data.confluent_schema_registry_cluster.main.rest_endpoint
    schema_registry_id  = data.confluent_schema_registry_cluster.main.id
    kafka_cluster_id    = confluent_kafka_cluster.standard.id
    domains = {
      for k, v in local.domains : k => {
        kafka_key    = confluent_api_key.domain_kafka[k].id
        kafka_secret = confluent_api_key.domain_kafka[k].secret
        sr_key       = confluent_api_key.domain_sr[k].id
        sr_secret    = confluent_api_key.domain_sr[k].secret
      }
    }
  }
}
