# STS Requirements Document: BA Data Mesh Demo on Confluent Cloud
**Date:** 2026-07-09   
**Target Audience:** Software / Solution Architect and Decision Makers at Bundesagentur für Arbeit  

---

## Executive Summary

### Objective
Build a **production-ready Data Mesh demonstration** on Confluent Cloud for Bundesagentur für Arbeit (BA) that showcases all 4 Data Mesh principles using a realistic BA use case. The demo will serve as a discussion point for a reference architecture for BA's data streaming transformation and will be presented to a Software and Solution Architect first, and then it maybe will be used for a presentation for his management / decision makers.

1. Domain Ownership
2. Data-as-a-product
3. Self-Service Portal (Confluent Cloud UI, Stream Catalog, etc.)
4. Federated-Governance

### Scope
- **Deliverable 1:** Fully functional Confluent Cloud environment with 4 domains demonstrating Data Mesh architecture
- **Deliverable 2 (optional):** Architecture diagram showing current implementation and/or possible Best Practices
- **Timeline:** Until End of July 2026

### Key Requirements
1. **Realistic BA Use Case:** "Arbeitssuchender 360" (Job Seeker person 360) analytical data product
2. **Complete Data Mesh:** Demonstrate all 4 principles (Domain Ownership, Data as Product, Self-Service, Federated Governance)
3. **Flink Processing:** Use Apache Flink for stream processing to create analytical data product
4. **Stream Catalog Integration:** Enrich topics/schemas with business metadata from BA domain context. Business Metadata like owner of the Product, email Adress of the owner, whatever make sense.
5. **Best Practices:** Naming conventions, RBAC patterns, service account structure aligned with Confluent recommendations

---

## Business Context

### Current State (BA)
- **Challenge:** Data silos across multiple domains (Arbeitsvermittlung, Leistungserbringung, Statistik, Governance)
- **Problem:** Manual data aggregation for analytics; no consolidated view of job seekers (Arbeitssuchende); inconsistent data quality and governance
- **Goal:** Implement Data Mesh architecture to enable domain-oriented, self-service data access with federated governance

### Target State (After Data Mesh)
- **Outcome:** Real-time analytical data products built from operational event streams
- **Benefit:** Statistik domain can self-service build "Arbeitssuchender 360" view without manual ETL

---

## Use Case: Arbeitssuchender 360 (Job Seeker person 360) - only a suggestion from my side

### Business Requirement

**Goal:** Create a consolidated, real-time analytical view of every job seeker (Arbeitssuchender) that aggregates data from multiple BA domains.

**Stakeholders:**
- **Arbeitsvermittlung Domain** (Job Placement): Publishes job seeker registrations, qualifications, placements
- **Leistungserbringung Domain** (Benefits Delivery): Publishes benefit applications, payments
- **Statistik Domain** (Analytics): Consumes cross-domain data to build person 360 analytical product
- **Governance Domain** (Data Governance): Monitors data quality, enriches business metadata, tracks data lineage, enforces compliance policies

### Data Flow

**This is just a suggestion, open for any suggestion or guidline in relation to best practices**

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        OPERATIONAL DOMAINS                              │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  Domain: Arbeitsvermittlung (Job Placement)                            │
│  ├─ arbeitsvermittlung.arbeitssuchende.registriert                     │
│  ├─ arbeitsvermittlung.qualifizierungen.abgeschlossen                  │
│  └─ arbeitsvermittlung.vermittlungen.erfolgt                           │
│                                                                         │
│  Domain: Leistungserbringung (Benefits Delivery)                       │
│  ├─ leistungserbringung.antraege.eingegangen                          │
│  ├─ leistungserbringung.antraege.bewilligt                            │
│  └─ leistungserbringung.zahlungen.ausgefuehrt                         │
│                                                                         │
│  Domain: Governance (Data Governance)                                  │
│  ├─ governance.schema-changes.detected                                │
│  ├─ governance.data-quality.findings                                  │
│  └─ governance.pii-scans.completed                                    │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
        ┌───────────────────────────────────────────────┐
        │      APACHE FLINK STREAM PROCESSING           │
        │                                               │
        │  Flink SQL Job:                               │
        │  - Consume from 6 source topics               │
        │  - JOIN on arbeitssuchender_id                │
        │  - GROUP BY arbeitssuchender_id               │
        │  - Aggregate metrics per person               │
        │  - Enrich with dimensional data               │
        │                                               │
        └───────────────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│                     ANALYTICAL DATA PRODUCT                            │
├────────────────────────────────────────────────────────────────────────┤
│                                                                        │
│  Topic: statistik.arbeitssuchende.person360                          │
│                                                                        │
│  Schema (Avro):                                                        │
│    - arbeitssuchender_id (KEY)                                         │
│    - stammdaten:                                                       │
│        - name, geburtsdatum, qualifikation                             │
│    - aggregationen:                                                    │
│        - anzahl_qualifizierungen                                       │
│        - anzahl_vermittlungen                                          │
│        - gesamte_leistungen_euro                                       │
│        - aktiver_fall (boolean)                                        │
│    - zeitstempel:                                                      │
│        - erstregistrierung                                             │
│        - letztes_update                                                │
│                                                                        │
│  Business Metadata (Stream Catalog):                                   │
│    - Domain: "Statistik"                                               │
│    - Owner: "email adress" / "contact" / whatever makes sense          │
│    - Data Classification: "PII"                                        │
│    - SLA: "95% availability"                                           │
│    - Update Frequency: "Real-time (streaming)"                         │
│                                                                        │
└────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
                      ┌────────────────────────────┐
                      │  CONSUMERS                 │
                      │  - BI Dashboards           │
                      │  - ML/AI Pipelines         │
                      │  - Management Reports      │
                      └────────────────────────────┘
```

### Sample Data

Maybe we have some kind of reference case which we could apply.

---

## Data Mesh Architecture: Possible Example (open for suggestions / best practices). This is just a suggestion

### Principle 1: Domain-Oriented Decentralized Data Ownership

**Implementation:**
- **4 Domains:** Arbeitsvermittlung, Leistungserbringung, Statistik, Governance
- **Domain Isolation:** Each domain has dedicated service account with least-privilege RBAC
- **Clear Ownership:** Each topic has designated domain owner in Business Metadata

**Domain Model:**

| Domain | Service Account | Owned Topics | RBAC Permissions |
|--------|----------------|--------------|------------------|
| **Arbeitsvermittlung** | `arbeitsvermittlung-sa` | `arbeitsvermittlung.*` | DeveloperWrite on `arbeitsvermittlung.*` DeveloperRead on `leistungserbringung.*` (for correlation) |
| **Leistungserbringung** | `leistungserbringung-sa` | `leistungserbringung.*` | DeveloperWrite on `leistungserbringung.*` DeveloperRead on `arbeitsvermittlung.*` (for correlation) |
| **Statistik** | `statistik-sa` | `statistik.*` | DeveloperRead on `arbeitsvermittlung.*`, `leistungserbringung.*` DeveloperWrite on `statistik.*` |
| **Governance** | `governance-sa` | `governance.*` | DeveloperRead on `*` (all topics - cross-domain monitoring) DeveloperWrite on `governance.*` |

**RBAC Enforcement:**
- Service accounts authenticate via API Keys (Confluent Cloud native)
- Role bindings enforce topic-level access control
- No cross-domain writes (read-only for consumers)

### Principle 2: Data as a Product

**Data Products:**

1. **Operational Data Products** (Source Domains):
   - `arbeitsvermittlung.arbeitssuchende.registriert` - Job seeker registration events
   - `arbeitsvermittlung.qualifizierungen.abgeschlossen` - Completed training programs
   - `leistungserbringung.zahlungen.ausgefuehrt` - Benefit payments

2. **Analytical Data Product** (Derived):
   - `statistik.arbeitssuchende.person360` - Consolidated job seeker view

**Data Product Characteristics:**
-  **Discoverable:** Registered in Stream Catalog with business metadata
-  **Addressable:** Clear topic naming convention (domain.entity.event)
-  **Trustworthy:** Schema Registry enforces Avro contracts, compatibility rules
-  **Self-Describing:** Business metadata includes owner, SLA, classification
-  **Secure:** RBAC controls access, PII data tagged

**Schema Registry:**
- All topics use schemas
- Compatibility mode: BACKWARD (or just according to best practices)
- Schema versioning tracked in Stream Catalog

**Stream Catalog Enrichment:**
- Business Metadata on topics: Domain, Owner, Data Classification, SLA, Update Frequency - whatever could make sense in this context
- Tags: `PII`, `Analytics`, `Core-Data-Product`

### Principle 3: Self-Serve Data Infrastructure as a Platform

**Self-Service Capabilities:**

1. **Apache Flink SQL Client:**
   - Statistik domain can write Flink SQL queries to create analytical products
   - No dependency on centralized data engineering team
   - Interactive query and job submission

2. **Stream Catalog (Data Portal):**
   - Discover available data products
   - Browse schemas and business metadata
   - Understand data lineage

3. **Schema Registry:**
   - Self-service schema registration
   - Compatibility validation
   - Schema evolution management

### Principle 4: Federated Computational Governance

**Governance Mechanisms:**

1. **Schema Registry:**
   - Centralized schema management
   - Compatibility rules prevent breaking changes
   - Schema versioning and lineage

2. **Stream Catalog (Business Metadata):**
   - Standardized metadata attributes across all domains
   - PII tagging for GDPR compliance
   - Owner and SLA tracking

3. **RBAC (Role-Based Access Control):**
   - Centralized policy enforcement via Confluent Cloud
   - Least-privilege access per domain
   - Audit trail of all access

4. **Naming Convention Standards:**
   - Enforced pattern: `domain.entity.event` (or whatever is best practices or our recommendation)
   - Prevents topic sprawl
   - Enables wildcard RBAC (`arbeitsvermittlung.*`)

**Governance Model:**

---

## Domain Model

### Domain 1: Arbeitsvermittlung (Job Placement Service)

**Responsibility:** Manage job seeker registrations, qualifications, and job placements

**Topics Owned:**
- `arbeitsvermittlung.arbeitssuchende.registriert` - Job seeker registration
- `arbeitsvermittlung.arbeitssuchende.aktualisiert` - Job seeker profile updates
- `arbeitsvermittlung.qualifizierungen.abgeschlossen` - Completed training programs
- `arbeitsvermittlung.vermittlungen.erfolgt` - Successful job placements
- again, whatever could make sense, this is not set in stone at all

**Service Account:** `arbeitsvermittlung-sa`

**RBAC Permissions:**
- DeveloperWrite on `arbeitsvermittlung.*