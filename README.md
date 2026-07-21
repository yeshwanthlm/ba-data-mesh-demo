# BA Data Mesh Demo on Confluent Cloud

A production-style **Data Mesh** reference implementation for the
**Bundesagentur für Arbeit (BA)** — Germany's Federal Employment Agency — built
entirely with Terraform on **Confluent Cloud Kafka + Apache Flink**.

It demonstrates all four Data Mesh principles with a realistic BA use case:
**Arbeitssuchender 360** (a real-time, consolidated 360° view of every job
seeker), assembled from operational event streams across four domains.

---

## Why this matters for the BA

The BA runs employment services, unemployment insurance and benefit
administration (ALG I / Bürgergeld etc.) for millions of people, plus the
official German labour-market **statistics**. To decide *whether someone is
genuinely unemployed and eligible for a subsidy/benefit*, caseworkers and
analysts need a consolidated picture that today lives in **separate silos**:

- **Arbeitsvermittlung** (Job Placement) — who registered, their
  qualifications, and whether they were placed into a job.
- **Leistungserbringung** (Benefits Delivery) — benefit applications,
  approvals and the payments actually made.
- **Statistik** (Analytics) — needs a cross-domain view but today relies on
  manual ETL.
- **Governance** — data quality, PII/GDPR compliance and lineage.

This demo turns those silos into **owned, governed, self-describing data
products** and builds the `Arbeitssuchender 360` product in real time with
Flink — exactly the consolidated signal needed to assess eligibility (active
case? benefits paid? placed into work? qualified?) without hand-built ETL.

> All data is **synthetic**. Names, IDs and amounts are randomly generated.

---

## The four Data Mesh principles, mapped to code

| Principle | How it is implemented | Where |
|---|---|---|
| **1. Domain Ownership** | One service account per domain with least-privilege, prefix-based RBAC on `domain.*` | `service-accounts.tf`, `rbac.tf` |
| **2. Data as a Product** | `domain.entity.event` topics, Avro contracts in Schema Registry, business metadata + tags per product | `topics.tf`, `schemas.tf`, `governance-*.tf` |
| **3. Self-Serve Platform** | Flink compute pool + Flink SQL the Statistik domain uses to build its own product | `cluster.tf`, `flink-statements.tf`, `flink/*.sql` |
| **4. Federated Governance** | ADVANCED Stream Governance: standardized tags, a `DataProduct` business-metadata type, Schema Registry compatibility, centralized RBAC | `environment.tf`, `governance-tags.tf`, `governance-business-metadata.tf` |

---

## Architecture

```
 OPERATIONAL DOMAINS (own their topics, publish with their own service account)

  Arbeitsvermittlung                 Leistungserbringung           Governance
  ├ arbeitssuchende.registriert      ├ antraege.eingegangen        ├ datenqualitaet.befunde
  ├ arbeitssuchende.aktualisiert     ├ antraege.bewilligt          └ pii.scans
  ├ qualifizierungen.abgeschlossen   └ zahlungen.ausgefuehrt
  └ vermittlungen.erfolgt
                       \                    |                    /
                        \                   |                   /
                         v                  v                  v
                 ┌───────────────────────────────────────────────┐
                 │     APACHE FLINK (Confluent Cloud) — SQL        │
                 │  JOIN + aggregate per arbeitssuchender_id       │
                 │  (principal = statistik-sa, self-service)       │
                 └───────────────────────────────────────────────┘
                                        |
                                        v
                 ANALYTICAL DATA PRODUCT (owned by Statistik)
                 └ statistik.arbeitssuchende.person360  (upsert / Avro)
                    tags: PII, Analytics, CoreDataProduct, GDPR
                    business metadata: owner, email, SLA, classification
                                        |
                                        v
                        BI dashboards · ML pipelines · reports
```

---

## Topics & where their data comes from

There are **10 topics**. Nine are operational source streams filled by the
Python producer (`./produce.sh`); the tenth is the analytical product, built
**by Flink** from the other nine.

> **Source legend:** 🐍 **Producer** = written by `producers/produce.py`.
> ⚙️ **Flink** = written by a Flink SQL statement.

| Topic | Source | Contents | Per-seeker volume |
|---|---|---|---|
| `arbeitsvermittlung.arbeitssuchende.registriert` | 🐍 Producer | Job-seeker registration: name, DOB, PLZ, qualification, education level | exactly 1 |
| `arbeitsvermittlung.arbeitssuchende.aktualisiert` | 🐍 Producer | Profile changes (field, old/new value) | 0–2 (looks sparse) |
| `arbeitsvermittlung.qualifizierungen.abgeschlossen` | 🐍 Producer | Completed training / qualification programs | 0–3 |
| `arbeitsvermittlung.vermittlungen.erfolgt` | 🐍 Producer | Successful job placements: employer, role, salary | only ~45% get placed |
| `leistungserbringung.antraege.eingegangen` | 🐍 Producer | Benefit applications received: type, amount requested | ~80% apply |
| `leistungserbringung.antraege.bewilligt` | 🐍 Producer | Application decisions: `BEWILLIGT` / `TEILBEWILLIGT` / `ABGELEHNT`, amount approved | 1 per application |
| `leistungserbringung.zahlungen.ausgefuehrt` | 🐍 Producer | Actual benefit payments made | 1–6 per approved application |
| `governance.datenqualitaet.befunde` | 🐍 Producer | Data-quality findings (rule, severity) across domains | ~count/10 total |
| `governance.pii.scans` | 🐍 Producer | PII scan results per source topic | 1 per source topic |
| ⭐ **`statistik.arbeitssuchende.person360`** | ⚙️ **Flink** | **The result product** — one consolidated row per job seeker: counts, total benefits paid, last employer, `aktiver_fall` flag | 1 upserted row per seeker |

⭐ **This is the topic to check.** Everything else is raw input; `person360` is
the consolidated Arbeitssuchender 360 view the demo is about. All source events
share `arbeitssuchender_id`, which is what lets Flink correlate a person's
registration + qualifications + placements + applications + payments into that
single row.

### How `person360` is built (Flink)

Two Flink SQL statements own this product (running as `statistik-sa`,
self-service). The DDL creating the upsert table lives in
[`terraform/flink/01_create_person360.sql`](terraform/flink/01_create_person360.sql);
the continuous pipeline that fills it lives in
[`terraform/flink/02_insert_person360.sql`](terraform/flink/02_insert_person360.sql):

```sql
INSERT INTO `statistik.arbeitssuchende.person360`
SELECT
  r.arbeitssuchender_id,
  r.vorname, r.nachname, r.geburtsdatum, r.plz, r.ort, r.qualifikation,
  CAST(r.ausbildungsniveau AS STRING)              AS ausbildungsniveau,
  COALESCE(q.anzahl_qualifizierungen, 0)           AS anzahl_qualifizierungen,
  COALESCE(v.anzahl_vermittlungen, 0)              AS anzahl_vermittlungen,
  v.letzter_arbeitgeber,
  v.letztes_gehalt_brutto_monat,
  COALESCE(ae.anzahl_antraege, 0)                  AS anzahl_antraege,
  COALESCE(ab.anzahl_bewilligungen, 0)             AS anzahl_bewilligungen,
  COALESCE(z.gesamte_leistungen_euro, CAST(0.0 AS DOUBLE)) AS gesamte_leistungen_euro,
  COALESCE(ab.anzahl_bewilligungen, 0) > 0         AS aktiver_fall,
  TO_TIMESTAMP_LTZ(r.registriert_am_ts, 3)         AS erstregistrierung_ts,
  TO_TIMESTAMP_LTZ(GREATEST(r.registriert_am_ts,
    COALESCE(q.max_ts,0), COALESCE(v.max_ts,0), COALESCE(ae.max_ts,0),
    COALESCE(ab.max_ts,0), COALESCE(z.max_ts,0)), 3) AS letztes_update_ts
FROM `arbeitsvermittlung.arbeitssuchende.registriert` r
LEFT JOIN (SELECT arbeitssuchender_id, COUNT(*) AS anzahl_qualifizierungen,
             MAX(abgeschlossen_am_ts) AS max_ts
           FROM `arbeitsvermittlung.qualifizierungen.abgeschlossen`
           GROUP BY arbeitssuchender_id) q  ON r.arbeitssuchender_id = q.arbeitssuchender_id
LEFT JOIN (SELECT arbeitssuchender_id, COUNT(*) AS anzahl_vermittlungen,
             LAST_VALUE(arbeitgeber) AS letzter_arbeitgeber,
             LAST_VALUE(gehalt_brutto_monat) AS letztes_gehalt_brutto_monat,
             MAX(vermittelt_am_ts) AS max_ts
           FROM `arbeitsvermittlung.vermittlungen.erfolgt`
           GROUP BY arbeitssuchender_id) v  ON r.arbeitssuchender_id = v.arbeitssuchender_id
LEFT JOIN (SELECT arbeitssuchender_id, COUNT(*) AS anzahl_antraege,
             MAX(eingegangen_am_ts) AS max_ts
           FROM `leistungserbringung.antraege.eingegangen`
           GROUP BY arbeitssuchender_id) ae ON r.arbeitssuchender_id = ae.arbeitssuchender_id
LEFT JOIN (SELECT arbeitssuchender_id, COUNT(*) AS anzahl_bewilligungen,
             MAX(bewilligt_am_ts) AS max_ts
           FROM `leistungserbringung.antraege.bewilligt`
           WHERE status = 'BEWILLIGT'
           GROUP BY arbeitssuchender_id) ab ON r.arbeitssuchender_id = ab.arbeitssuchender_id
LEFT JOIN (SELECT arbeitssuchender_id, SUM(betrag_euro) AS gesamte_leistungen_euro,
             MAX(zahlung_am_ts) AS max_ts
           FROM `leistungserbringung.zahlungen.ausgefuehrt`
           GROUP BY arbeitssuchender_id) z  ON r.arbeitssuchender_id = z.arbeitssuchender_id;
```

Verify the result in the Console under
**Topics → `statistik.arbeitssuchende.person360`**, or query it directly in the
Flink SQL workspace:

```sql
SELECT * FROM `statistik.arbeitssuchende.person360` LIMIT 20;
```

---

## Repository layout

```
.
├── deploy.sh                 # deploy all infrastructure (terraform apply)
├── produce.sh                # publish sample data (batch count arg, or continuous)
├── destroy.sh                # tear everything down
├── terraform/
│   ├── main.tf               # domain + data-product model (drives everything)
│   ├── environment.tf        # environment + ADVANCED Stream Governance + SR
│   ├── cluster.tf            # Standard Kafka cluster + Flink compute pool
│   ├── service-accounts.tf   # one SA per domain + env-manager
│   ├── api-keys.tf           # Kafka / SR / Flink API keys
│   ├── rbac.tf               # least-privilege prefix-based role bindings
│   ├── topics.tf             # operational topics
│   ├── schemas.tf            # Avro value schemas
│   ├── flink-statements.tf   # CREATE TABLE + INSERT for person360
│   ├── governance-tags.tf    # tag definitions + bindings
│   ├── governance-business-metadata.tf  # DataProduct metadata + bindings
│   ├── outputs.tf
│   ├── schemas/avro/*.avsc   # Avro contracts
│   └── flink/*.sql           # Flink SQL for the analytical product
└── producers/
    ├── produce.py            # correlated BA sample-data generator
    ├── ba_data.py            # German synthetic data
    └── requirements.txt
```

---

## Prerequisites

- [Terraform](https://developer.hashicorp.com/terraform/downloads) >= 1.5
- Python 3.9+
- A **Confluent Cloud** account and a **Cloud (Resource Management) API key +
  secret** owned by an **OrganizationAdmin** (needed to create environments,
  clusters, service accounts and role bindings).
- Billing enabled — this provisions **billable** resources (Standard cluster,
  Flink compute pool, ADVANCED Stream Governance).

---

## Quick start

```bash
# 1. Provide credentials via a .env file (recommended)
cp .env.example .env
#    then edit .env and fill in CONFLUENT_CLOUD_API_KEY / CONFLUENT_CLOUD_API_SECRET
#    (deploy.sh and destroy.sh load .env automatically)
#    Alternatives: export the two env vars, or create terraform/terraform.tfvars.

# 2. Deploy all infrastructure (cluster, Flink pool + statements, RBAC, schemas,
#    tags, business metadata)
./deploy.sh

# 3. Produce sample data
./produce.sh 200      # exactly 200 job seekers, then stop
./produce.sh          # or: produce continuously until Ctrl-C

# 4. Explore in the Confluent Cloud Console:
#    Environment "ba-data-mesh" -> Data Portal, Stream Catalog, Flink, Topics

# 5. Tear it all down when finished
./destroy.sh
```

`deploy.sh` runs `terraform apply` and writes `producers/connection.json` from
the Terraform outputs. `produce.sh` refreshes that config, sets up a Python
virtualenv, and publishes correlated BA events into the source topics — Flink
then builds the `person360` product from them.

---

## What to look at in the Console

1. **Data Portal / Stream Catalog** — every topic shows its `DataProduct`
   business metadata (domain, owner, `owner_email`, SLA, classification,
   update frequency) and tags (`PII`, `GDPR`, `CoreDataProduct`, ...).
2. **Flink → Statements** — `ba-create-person360` (DDL) and
   `ba-insert-person360` (running pipeline).
3. **Topics → `statistik.arbeitssuchende.person360`** — the analytical product,
   one upserted row per job seeker with counts, total benefits paid and the
   `aktiver_fall` flag.
4. **Accounts & access** — four domain service accounts with prefix-scoped role
   bindings.

---

## Design & best-practice notes

- **Naming convention** `domain.entity.event` enables wildcard RBAC
  (`arbeitsvermittlung.*`) and prevents topic sprawl.
- **Least privilege**: each domain writes only its own prefix and reads only
  what it needs; Governance gets cross-domain read; Statistik owns `statistik.*`.
- **The analytical product is owned by its domain**: Flink (running as
  `statistik-sa`) creates and populates `person360`, so Statistik controls its
  own contract — true self-service.
- **Schema Registry** enforces Avro contracts; register with BACKWARD-friendly
  evolution. Schemas live as versioned `.avsc` files.
- **Secrets**: API-key secrets are Terraform outputs marked `sensitive` and are
  written only to the git-ignored `producers/connection.json`.
- **`prevent_destroy`** is intentionally `false` so `destroy.sh` works cleanly
  for a demo. For production, set it to `true` on the environment, cluster and
  schemas.
