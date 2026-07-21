#!/usr/bin/env python3
"""Produce correlated, realistic BA sample events into the source topics.

Each domain publishes with its OWN service-account credentials (Data Mesh
Principle 1), while a shared set of job-seeker IDs keeps the streams joinable
so the Flink person360 pipeline produces meaningful output.

Usage:
    python produce.py --count 50 --config connection.json
Connection config is produced by:
    terraform output -json producer_connection > producers/connection.json
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringSerializer,
)

import ba_data as ba

HERE = os.path.dirname(os.path.abspath(__file__))
SCHEMA_DIR = os.path.join(HERE, "..", "terraform", "schemas", "avro")

# topic -> (owning domain, avro schema file)
TOPIC_META = {
    "arbeitsvermittlung.arbeitssuchende.registriert": ("arbeitsvermittlung", "arbeitssuchende_registriert.avsc"),
    "arbeitsvermittlung.arbeitssuchende.aktualisiert": ("arbeitsvermittlung", "arbeitssuchende_aktualisiert.avsc"),
    "arbeitsvermittlung.qualifizierungen.abgeschlossen": ("arbeitsvermittlung", "qualifizierung_abgeschlossen.avsc"),
    "arbeitsvermittlung.vermittlungen.erfolgt": ("arbeitsvermittlung", "vermittlung_erfolgt.avsc"),
    "leistungserbringung.antraege.eingegangen": ("leistungserbringung", "antrag_eingegangen.avsc"),
    "leistungserbringung.antraege.bewilligt": ("leistungserbringung", "antrag_bewilligt.avsc"),
    "leistungserbringung.zahlungen.ausgefuehrt": ("leistungserbringung", "zahlung_ausgefuehrt.avsc"),
    "governance.datenqualitaet.befunde": ("governance", "datenqualitaet_befund.avsc"),
    "governance.pii.scans": ("governance", "pii_scan.avsc"),
}


def load_config(path: str) -> dict:
    with open(path) as f:
        data = json.load(f)
    # `terraform output -json <name>` wraps the value; `output -json` (all) nests it.
    if "value" in data and "domains" in data.get("value", {}):
        data = data["value"]
    elif "producer_connection" in data:
        data = data["producer_connection"]["value"]
    if "domains" not in data:
        sys.exit("connection config missing 'domains'; regenerate with terraform output -json producer_connection")
    return data


class Publisher:
    """Builds per-domain producers + per-topic Avro serializers and sends events."""

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.string_ser = StringSerializer("utf_8")
        self._producers: dict[str, Producer] = {}
        self._sr_clients: dict[str, SchemaRegistryClient] = {}
        self._serializers: dict[str, AvroSerializer] = {}
        self.sent = 0

    def _producer(self, domain: str) -> Producer:
        if domain not in self._producers:
            d = self.cfg["domains"][domain]
            self._producers[domain] = Producer({
                "bootstrap.servers": self.cfg["bootstrap_servers"],
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": d["kafka_key"],
                "sasl.password": d["kafka_secret"],
                "client.id": f"ba-producer-{domain}",
            })
        return self._producers[domain]

    def _sr_client(self, domain: str) -> SchemaRegistryClient:
        if domain not in self._sr_clients:
            d = self.cfg["domains"][domain]
            self._sr_clients[domain] = SchemaRegistryClient({
                "url": self.cfg["schema_registry_url"],
                "basic.auth.user.info": f"{d['sr_key']}:{d['sr_secret']}",
            })
        return self._sr_clients[domain]

    def _serializer(self, topic: str) -> AvroSerializer:
        if topic not in self._serializers:
            domain, schema_file = TOPIC_META[topic]
            with open(os.path.join(SCHEMA_DIR, schema_file)) as f:
                schema_str = f.read()
            self._serializers[topic] = AvroSerializer(
                self._sr_client(domain),
                schema_str,
                conf={"auto.register.schemas": False, "use.latest.version": True},
            )
        return self._serializers[topic]

    def send(self, topic: str, key: str, value: dict) -> None:
        domain, _ = TOPIC_META[topic]
        producer = self._producer(domain)
        ser = self._serializer(topic)
        producer.produce(
            topic=topic,
            key=self.string_ser(key, SerializationContext(topic, MessageField.KEY)),
            value=ser(value, SerializationContext(topic, MessageField.VALUE)),
        )
        self.sent += 1
        if self.sent % 200 == 0:
            producer.poll(0)

    def flush(self) -> None:
        for p in self._producers.values():
            p.flush(30)


def generate(pub: Publisher, count: int) -> None:
    seekers = [ba.make_job_seeker() for _ in range(count)]

    for js in seekers:
        asid = js["arbeitssuchender_id"]
        reg_ms = ba.days_ago_ms(js["registriert_vor_tagen"])

        # --- Arbeitsvermittlung: registration ---
        pub.send("arbeitsvermittlung.arbeitssuchende.registriert", asid, {
            "arbeitssuchender_id": asid,
            "vorname": js["vorname"],
            "nachname": js["nachname"],
            "geburtsdatum": js["geburtsdatum"],
            "geschlecht": js["geschlecht"],
            "plz": js["plz"],
            "ort": js["ort"],
            "staatsangehoerigkeit": js["staatsangehoerigkeit"],
            "qualifikation": js["qualifikation"],
            "ausbildungsniveau": js["ausbildungsniveau"],
            "arbeitsagentur_id": js["arbeitsagentur_id"],
            "registriert_am_ts": reg_ms,
        })

        # --- Arbeitsvermittlung: profile updates ---
        for _ in range(random.randint(0, 2)):
            pub.send("arbeitsvermittlung.arbeitssuchende.aktualisiert", asid, {
                "arbeitssuchender_id": asid,
                "feld": random.choice(["plz", "qualifikation", "ausbildungsniveau"]),
                "alter_wert": None,
                "neuer_wert": random.choice(ba.QUALIFIKATIONEN),
                "aktualisiert_am_ts": reg_ms + random.randint(1, 200) * 86400000,
            })

        # --- Arbeitsvermittlung: qualifications ---
        for _ in range(random.randint(0, 3)):
            name, typ, anbieter = random.choice(ba.MASSNAHMEN)
            pub.send("arbeitsvermittlung.qualifizierungen.abgeschlossen", asid, {
                "qualifizierung_id": ba.new_id("QUAL"),
                "arbeitssuchender_id": asid,
                "massnahme_name": name,
                "massnahme_typ": typ,
                "anbieter": anbieter,
                "zertifikat_erhalten": random.random() > 0.15,
                "abgeschlossen_am_ts": reg_ms + random.randint(10, 300) * 86400000,
            })

        # --- Arbeitsvermittlung: placements ---
        placed = random.random() < 0.45
        if placed:
            for _ in range(random.randint(1, 2)):
                arbeitgeber, branche = random.choice(ba.ARBEITGEBER)
                pub.send("arbeitsvermittlung.vermittlungen.erfolgt", asid, {
                    "vermittlung_id": ba.new_id("VERM"),
                    "arbeitssuchender_id": asid,
                    "arbeitgeber": arbeitgeber,
                    "branche": branche,
                    "stellenbezeichnung": random.choice(ba.STELLEN),
                    "beschaeftigungsart": random.choice(ba.BESCHAEFTIGUNGSART),
                    "gehalt_brutto_monat": round(random.uniform(1800, 5200), 2),
                    "vermittelt_am_ts": reg_ms + random.randint(30, 400) * 86400000,
                })

        # --- Leistungserbringung: benefit application -> approval -> payments ---
        if random.random() < 0.8:
            antrag_id = ba.new_id("ANTR")
            leistungsart = random.choice(ba.LEISTUNGSARTEN)
            beantragt = round(random.uniform(450, 1800), 2)
            eingang_ms = reg_ms + random.randint(1, 30) * 86400000
            pub.send("leistungserbringung.antraege.eingegangen", asid, {
                "antrag_id": antrag_id,
                "arbeitssuchender_id": asid,
                "leistungsart": leistungsart,
                "beantragter_betrag_euro": beantragt,
                "eingegangen_am_ts": eingang_ms,
            })

            status = random.choices(["BEWILLIGT", "TEILBEWILLIGT", "ABGELEHNT"], weights=[70, 15, 15])[0]
            bewilligt_ms = eingang_ms + random.randint(3, 21) * 86400000
            bewilligt_betrag = beantragt if status == "BEWILLIGT" else round(beantragt * 0.6, 2) if status == "TEILBEWILLIGT" else 0.0
            von_ms = bewilligt_ms
            bis_ms = bewilligt_ms + 365 * 86400000
            pub.send("leistungserbringung.antraege.bewilligt", asid, {
                "antrag_id": antrag_id,
                "arbeitssuchender_id": asid,
                "leistungsart": leistungsart,
                "bewilligter_betrag_euro": bewilligt_betrag,
                "bewilligung_von": _iso_date(von_ms),
                "bewilligung_bis": _iso_date(bis_ms),
                "status": status,
                "bewilligt_am_ts": bewilligt_ms,
            })

            if status != "ABGELEHNT":
                for m in range(random.randint(1, 6)):
                    pub.send("leistungserbringung.zahlungen.ausgefuehrt", asid, {
                        "zahlung_id": ba.new_id("ZAHL"),
                        "antrag_id": antrag_id,
                        "arbeitssuchender_id": asid,
                        "betrag_euro": bewilligt_betrag,
                        "leistungsart": leistungsart,
                        "zahlungsart": random.choice(["UEBERWEISUNG", "VERRECHNUNG"]),
                        "waehrung": "EUR",
                        "zahlung_am_ts": bewilligt_ms + m * 30 * 86400000,
                    })

    # --- Governance: cross-domain data quality + PII scan events ---
    for _ in range(max(3, count // 10)):
        topic = random.choice(list(TOPIC_META.keys())[:7])
        dom = TOPIC_META[topic][0]
        pub.send("governance.datenqualitaet.befunde", topic, {
            "befund_id": ba.new_id("DQ"),
            "domain": dom,
            "topic": topic,
            "regel": random.choice(ba.DQ_REGELN),
            "schweregrad": random.choices(["INFO", "WARNUNG", "KRITISCH"], weights=[60, 30, 10])[0],
            "beschreibung": "Automatisierte Datenqualitaetspruefung",
            "betroffene_datensaetze": random.randint(0, 25),
            "festgestellt_am_ts": ba.now_ms(),
        })

    for topic, (dom, _) in list(TOPIC_META.items())[:7]:
        pii_fields = ["vorname", "nachname", "geburtsdatum"] if "arbeitssuchende" in topic or "antraege" in topic or "zahlungen" in topic else []
        pub.send("governance.pii.scans", topic, {
            "scan_id": ba.new_id("SCAN"),
            "domain": dom,
            "topic": topic,
            "pii_felder": pii_fields,
            "anzahl_pii_felder": len(pii_fields),
            "status": "HANDLUNGSBEDARF" if pii_fields else "OK",
            "scan_abgeschlossen_am_ts": ba.now_ms(),
        })


def _iso_date(ms: int) -> str:
    import datetime
    return datetime.datetime.utcfromtimestamp(ms / 1000).strftime("%Y-%m-%d")


def main() -> None:
    ap = argparse.ArgumentParser(description="Produce BA sample events.")
    ap.add_argument("--count", type=int, default=50, help="Number of job seekers to generate (per batch in --continuous mode)")
    ap.add_argument("--config", default=os.path.join(HERE, "connection.json"), help="Path to connection.json")
    ap.add_argument("--seed", type=int, default=None, help="Optional random seed for reproducibility")
    ap.add_argument("--continuous", action="store_true", help="Keep producing batches until interrupted (Ctrl-C)")
    ap.add_argument("--interval", type=float, default=2.0, help="Seconds to wait between batches in --continuous mode")
    args = ap.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    cfg = load_config(args.config)
    pub = Publisher(cfg)

    if not args.continuous:
        print(f"Producing events for {args.count} job seekers ...")
        generate(pub, args.count)
        pub.flush()
        print(f"Done. {pub.sent} events produced across {len(TOPIC_META)} topics.")
        return

    import time
    print(f"Producing continuously in batches of {args.count} job seekers (Ctrl-C to stop) ...")
    batch = 0
    try:
        while True:
            batch += 1
            generate(pub, args.count)
            pub.flush()
            print(f"Batch {batch}: {pub.sent} events produced so far.")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pub.flush()
        print(f"\nStopped. {pub.sent} events produced across {len(TOPIC_META)} topics in {batch} batches.")


if __name__ == "__main__":
    main()
