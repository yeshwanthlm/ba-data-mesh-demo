# =============================================================================
# Service accounts (Principle 1: Domain Ownership)
# One least-privilege service account per domain, plus a platform/env manager
# account used by Terraform for schema, catalog and Flink orchestration.
# =============================================================================

# One service account per domain.
resource "confluent_service_account" "domain" {
  for_each = local.domains

  display_name = "${local.name_prefix}-${each.key}-sa"
  description  = "Domain service account for ${each.value.display_name} (${each.value.description})"
}

# Platform/orchestration account. Owns schema-registry + Flink management keys
# and is used to register schemas, tags, business metadata and Flink statements.
resource "confluent_service_account" "env_manager" {
  display_name = "${local.name_prefix}-env-manager-sa"
  description  = "Platform account: manages schemas, catalog metadata and Flink statements"
}
