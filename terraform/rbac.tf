# =============================================================================
# RBAC role bindings (Principle 4: Federated Governance + Principle 1 isolation)
# Wildcard, prefix-based bindings enforce least privilege per domain and rely
# on the domain.entity.event naming convention.
# =============================================================================

data "confluent_organization" "main" {}

locals {
  # CRN roots used to build role-binding patterns.
  kafka_crn = "${confluent_kafka_cluster.standard.rbac_crn}/kafka=${confluent_kafka_cluster.standard.id}"
  sr_crn    = data.confluent_schema_registry_cluster.main.resource_name

  # Declarative domain permission matrix (mirrors the ASK.md RBAC table).
  # Each entry becomes one confluent_role_binding.
  role_bindings = {
    # --- Arbeitsvermittlung: owns arbeitsvermittlung.*, reads leistungserbringung.* ---
    av_write_own = {
      sa = "arbeitsvermittlung", role = "DeveloperWrite", crn = "${local.kafka_crn}/topic=arbeitsvermittlung.*"
    }
    av_read_own = {
      sa = "arbeitsvermittlung", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=arbeitsvermittlung.*"
    }
    av_read_leistung = {
      sa = "arbeitsvermittlung", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=leistungserbringung.*"
    }
    av_group = {
      sa = "arbeitsvermittlung", role = "DeveloperRead", crn = "${local.kafka_crn}/group=arbeitsvermittlung.*"
    }
    av_sr_write = {
      sa = "arbeitsvermittlung", role = "DeveloperWrite", crn = "${local.sr_crn}/subject=arbeitsvermittlung.*"
    }
    av_sr_read_leistung = {
      sa = "arbeitsvermittlung", role = "DeveloperRead", crn = "${local.sr_crn}/subject=leistungserbringung.*"
    }

    # --- Leistungserbringung: owns leistungserbringung.*, reads arbeitsvermittlung.* ---
    le_write_own = {
      sa = "leistungserbringung", role = "DeveloperWrite", crn = "${local.kafka_crn}/topic=leistungserbringung.*"
    }
    le_read_own = {
      sa = "leistungserbringung", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=leistungserbringung.*"
    }
    le_read_arbeit = {
      sa = "leistungserbringung", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=arbeitsvermittlung.*"
    }
    le_group = {
      sa = "leistungserbringung", role = "DeveloperRead", crn = "${local.kafka_crn}/group=leistungserbringung.*"
    }
    le_sr_write = {
      sa = "leistungserbringung", role = "DeveloperWrite", crn = "${local.sr_crn}/subject=leistungserbringung.*"
    }
    le_sr_read_arbeit = {
      sa = "leistungserbringung", role = "DeveloperRead", crn = "${local.sr_crn}/subject=arbeitsvermittlung.*"
    }

    # --- Statistik: reads source domains, owns statistik.* (Flink creates the product) ---
    st_read_arbeit = {
      sa = "statistik", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=arbeitsvermittlung.*"
    }
    st_read_leistung = {
      sa = "statistik", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=leistungserbringung.*"
    }
    # ResourceOwner lets Flink create + own the person360 topic under statistik.*
    st_own_statistik = {
      sa = "statistik", role = "ResourceOwner", crn = "${local.kafka_crn}/topic=statistik.*"
    }
    # The upsert changelog sink uses Kafka transactions (exactly-once), so the
    # statement principal needs write access on the transactional-id resource.
    st_txn_write = {
      sa = "statistik", role = "DeveloperWrite", crn = "${local.kafka_crn}/transactional-id=*"
    }
    st_group = {
      sa = "statistik", role = "DeveloperRead", crn = "${local.kafka_crn}/group=statistik.*"
    }
    st_sr_read_arbeit = {
      sa = "statistik", role = "DeveloperRead", crn = "${local.sr_crn}/subject=arbeitsvermittlung.*"
    }
    st_sr_read_leistung = {
      sa = "statistik", role = "DeveloperRead", crn = "${local.sr_crn}/subject=leistungserbringung.*"
    }
    st_sr_own_statistik = {
      sa = "statistik", role = "ResourceOwner", crn = "${local.sr_crn}/subject=statistik.*"
    }

    # --- Governance: cross-domain read on everything, owns governance.* ---
    gov_read_all = {
      sa = "governance", role = "DeveloperRead", crn = "${local.kafka_crn}/topic=*"
    }
    gov_write_own = {
      sa = "governance", role = "DeveloperWrite", crn = "${local.kafka_crn}/topic=governance.*"
    }
    gov_group = {
      sa = "governance", role = "DeveloperRead", crn = "${local.kafka_crn}/group=governance.*"
    }
    gov_sr_read_all = {
      sa = "governance", role = "DeveloperRead", crn = "${local.sr_crn}/subject=*"
    }
    gov_sr_write_own = {
      sa = "governance", role = "DeveloperWrite", crn = "${local.sr_crn}/subject=governance.*"
    }
  }
}

resource "confluent_role_binding" "domain" {
  for_each = local.role_bindings

  principal   = "User:${confluent_service_account.domain[each.value.sa].id}"
  role_name   = each.value.role
  crn_pattern = each.value.crn
}

# --- Statistik domain runs Flink statements (self-service processing) ---
resource "confluent_role_binding" "statistik_flink_developer" {
  principal   = "User:${confluent_service_account.domain["statistik"].id}"
  role_name   = "FlinkDeveloper"
  crn_pattern = confluent_environment.main.resource_name
}

# --- Platform account: broad admin for orchestration + ability to submit
#     Flink statements that run as the statistik principal (Assigner). ---
resource "confluent_role_binding" "env_manager_admin" {
  principal   = "User:${confluent_service_account.env_manager.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.main.resource_name
}

resource "confluent_role_binding" "env_manager_assigner_statistik" {
  principal   = "User:${confluent_service_account.env_manager.id}"
  role_name   = "Assigner"
  crn_pattern = "${data.confluent_organization.main.resource_name}/service-account=${confluent_service_account.domain["statistik"].id}"
}
