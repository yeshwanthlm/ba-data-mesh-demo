# =============================================================================
# BA Data Mesh - Domain & Data Product model
# -----------------------------------------------------------------------------
# Everything downstream (service accounts, RBAC, topics, schemas, catalog
# metadata) is generated from these two maps so the four Data Mesh principles
# stay consistent and DRY.
# =============================================================================

locals {
  # ---------------------------------------------------------------------------
  # Principle 1: Domain-Oriented Decentralized Ownership
  # Each domain owns a topic prefix and has one least-privilege service account.
  # ---------------------------------------------------------------------------
  domains = {
    arbeitsvermittlung = {
      display_name = "Arbeitsvermittlung"
      description  = "Job Placement - registrations, qualifications, placements"
      owner        = "Team Arbeitsvermittlung"
      owner_email  = "arbeitsvermittlung-data@arbeitsagentur.example.de"
    }
    leistungserbringung = {
      display_name = "Leistungserbringung"
      description  = "Benefits Delivery - applications, approvals, payments"
      owner        = "Team Leistungserbringung"
      owner_email  = "leistungserbringung-data@arbeitsagentur.example.de"
    }
    statistik = {
      display_name = "Statistik"
      description  = "Analytics - consumes cross-domain data, builds person 360"
      owner        = "Team Statistik"
      owner_email  = "statistik-data@arbeitsagentur.example.de"
    }
    governance = {
      display_name = "Governance"
      description  = "Data Governance - data quality, PII scans, lineage, compliance"
      owner        = "Team Data Governance"
      owner_email  = "data-governance@arbeitsagentur.example.de"
    }
  }

  # ---------------------------------------------------------------------------
  # Principle 2: Data as a Product
  # Naming convention: domain.entity.event  (enables wildcard RBAC + catalog).
  # `produced_by_python` marks operational topics fed by the sample producers.
  # The analytical product (person360) is created & owned by Flink instead.
  # ---------------------------------------------------------------------------
  topics = {
    "arbeitsvermittlung.arbeitssuchende.registriert" = {
      domain             = "arbeitsvermittlung"
      description        = "Job seeker registration events (Arbeitssuchende Erstregistrierung)"
      schema_file        = "arbeitssuchende_registriert.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "PII"
      tags               = ["PII", "Operational", "GDPR"]
      sla                = "99% availability, < 5s end-to-end latency"
      update_frequency   = "Real-time (event stream)"
    }
    "arbeitsvermittlung.arbeitssuchende.aktualisiert" = {
      domain             = "arbeitsvermittlung"
      description        = "Job seeker profile update events (Profilaktualisierung)"
      schema_file        = "arbeitssuchende_aktualisiert.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "PII"
      tags               = ["PII", "Operational", "GDPR"]
      sla                = "99% availability, < 5s end-to-end latency"
      update_frequency   = "Real-time (event stream)"
    }
    "arbeitsvermittlung.qualifizierungen.abgeschlossen" = {
      domain             = "arbeitsvermittlung"
      description        = "Completed training/qualification program events"
      schema_file        = "qualifizierung_abgeschlossen.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "Internal"
      tags               = ["Operational"]
      sla                = "99% availability"
      update_frequency   = "Real-time (event stream)"
    }
    "arbeitsvermittlung.vermittlungen.erfolgt" = {
      domain             = "arbeitsvermittlung"
      description        = "Successful job placement events (Vermittlung erfolgt)"
      schema_file        = "vermittlung_erfolgt.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "Internal"
      tags               = ["Operational"]
      sla                = "99% availability"
      update_frequency   = "Real-time (event stream)"
    }
    "leistungserbringung.antraege.eingegangen" = {
      domain             = "leistungserbringung"
      description        = "Benefit application received events (Antrag eingegangen)"
      schema_file        = "antrag_eingegangen.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "PII"
      tags               = ["PII", "Operational", "GDPR"]
      sla                = "99% availability"
      update_frequency   = "Real-time (event stream)"
    }
    "leistungserbringung.antraege.bewilligt" = {
      domain             = "leistungserbringung"
      description        = "Benefit application approved events (Antrag bewilligt)"
      schema_file        = "antrag_bewilligt.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "PII"
      tags               = ["PII", "Operational", "GDPR"]
      sla                = "99% availability"
      update_frequency   = "Real-time (event stream)"
    }
    "leistungserbringung.zahlungen.ausgefuehrt" = {
      domain             = "leistungserbringung"
      description        = "Benefit payment executed events (Zahlung ausgefuehrt)"
      schema_file        = "zahlung_ausgefuehrt.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "Sensitive-Financial"
      tags               = ["PII", "Sensitive", "GDPR", "Operational"]
      sla                = "99.9% availability, financial-grade"
      update_frequency   = "Real-time (event stream)"
    }
    "governance.datenqualitaet.befunde" = {
      domain             = "governance"
      description        = "Data quality findings raised by the Governance domain"
      schema_file        = "datenqualitaet_befund.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "Internal"
      tags               = ["Governance"]
      sla                = "Best effort"
      update_frequency   = "Real-time (event stream)"
    }
    "governance.pii.scans" = {
      domain             = "governance"
      description        = "PII scan completion events across domains"
      schema_file        = "pii_scan.avsc"
      produced_by_python = true
      created_by_flink   = false
      classification     = "Internal"
      tags               = ["Governance", "GDPR"]
      sla                = "Best effort"
      update_frequency   = "Real-time (event stream)"
    }
    # Analytical Data Product - created and owned by Flink (see flink-statements.tf)
    "statistik.arbeitssuchende.person360" = {
      domain             = "statistik"
      description        = "Consolidated real-time 360-degree view per job seeker (Arbeitssuchender 360)"
      schema_file        = null
      produced_by_python = false
      created_by_flink   = true
      classification     = "PII"
      tags               = ["PII", "Analytics", "CoreDataProduct", "GDPR"]
      sla                = "95% availability, real-time streaming refresh"
      update_frequency   = "Real-time (streaming)"
    }
  }

  # Convenience subsets
  python_topics = { for k, v in local.topics : k => v if v.produced_by_python }
  flink_topics  = { for k, v in local.topics : k => v if v.created_by_flink }

  # Standardized resource naming prefix
  name_prefix = var.prefix
}
