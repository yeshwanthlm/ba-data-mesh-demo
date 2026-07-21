"""Realistic-ish synthetic data for the Bundesagentur fuer Arbeit demo.

All content is fictional. Names, cities and identifiers are randomly generated;
any resemblance to real persons is coincidental.
"""
from __future__ import annotations

import random
import time
import uuid

VORNAMEN = [
    "Lukas", "Leon", "Paul", "Jonas", "Elias", "Noah", "Ben", "Felix",
    "Marie", "Sophie", "Emma", "Hannah", "Mia", "Lena", "Laura", "Anna",
    "Mehmet", "Fatma", "Aylin", "Emir", "Ivan", "Olena", "Nguyen", "Amir",
]
NACHNAMEN = [
    "Müller", "Schmidt", "Schneider", "Fischer", "Weber", "Meyer", "Wagner",
    "Becker", "Schulz", "Hoffmann", "Yilmaz", "Kaya", "Nowak", "Petrov",
    "Rossi", "Kowalski", "Nguyen", "Haddad",
]
STAEDTE = [
    ("Nürnberg", "90402"), ("Berlin", "10115"), ("Hamburg", "20095"),
    ("München", "80331"), ("Köln", "50667"), ("Frankfurt am Main", "60311"),
    ("Leipzig", "04109"), ("Dresden", "01067"), ("Dortmund", "44135"),
    ("Essen", "45127"), ("Bremen", "28195"), ("Hannover", "30159"),
]
STAATSANGEHOERIGKEITEN = [
    "deutsch", "deutsch", "deutsch", "türkisch", "polnisch", "syrisch",
    "ukrainisch", "italienisch", "rumänisch", "vietnamesisch",
]
GESCHLECHT = ["W", "M", "M", "W", "D"]
AUSBILDUNGSNIVEAU = [
    "OHNE_ABSCHLUSS", "HAUPTSCHULE", "REALSCHULE", "ABITUR",
    "AUSBILDUNG", "BACHELOR", "MASTER", "PROMOTION",
]
QUALIFIKATIONEN = [
    "Kaufmann/-frau für Büromanagement", "Fachinformatiker/in", "Pflegefachkraft",
    "Elektroniker/in", "KfZ-Mechatroniker/in", "Einzelhandelskaufmann/-frau",
    "Koch/Köchin", "Logistiker/in", "Erzieher/in", "Bauingenieur/in",
]
AGENTUR_IDS = ["AA-901", "AA-110", "AA-200", "AA-800", "AA-500", "AA-620"]

MASSNAHMEN = [
    ("Umschulung IT-Systemkaufmann", "UMSCHULUNG", "TÜV Rheinland Akademie"),
    ("Weiterbildung Buchhaltung (SAP)", "WEITERBILDUNG", "IHK Bildungszentrum"),
    ("Integrationssprachkurs B2", "SPRACHKURS", "Volkshochschule"),
    ("Bewerbungscoaching", "BEWERBUNGSTRAINING", "bfz gGmbH"),
    ("Betriebspraktikum Logistik", "PRAKTIKUM", "DHL Group"),
]
ARBEITGEBER = [
    ("Siemens AG", "Industrie"), ("SAP SE", "IT"), ("DB Schenker", "Logistik"),
    ("Klinikum Nürnberg", "Gesundheit"), ("REWE Group", "Einzelhandel"),
    ("Bosch GmbH", "Industrie"), ("Allianz SE", "Versicherung"),
]
STELLEN = [
    "Sachbearbeiter/in", "Softwareentwickler/in", "Lagerlogistiker/in",
    "Pflegehelfer/in", "Verkäufer/in", "Servicetechniker/in", "Sachbearbeiter/in Buchhaltung",
]
BESCHAEFTIGUNGSART = ["VOLLZEIT", "VOLLZEIT", "TEILZEIT", "BEFRISTET", "MINIJOB"]
LEISTUNGSARTEN = ["ALG_I", "ALG_II", "BUERGERGELD", "KINDERGELD", "KINDERZUSCHLAG"]

DQ_REGELN = [
    "NOT_NULL(arbeitssuchender_id)", "FORMAT(plz, '^[0-9]{5}$')",
    "RANGE(betrag_euro, 0, 5000)", "REFERENTIAL(antrag_id -> antraege)",
]


def now_ms() -> int:
    return int(time.time() * 1000)


def days_ago_ms(days: int) -> int:
    return now_ms() - days * 24 * 60 * 60 * 1000


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def make_job_seeker() -> dict:
    """Create one job seeker's stable master data shared across all domains."""
    stadt, plz = random.choice(STAEDTE)
    return {
        "arbeitssuchender_id": new_id("AS"),
        "vorname": random.choice(VORNAMEN),
        "nachname": random.choice(NACHNAMEN),
        "geburtsdatum": f"{random.randint(1965, 2005)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}",
        "geschlecht": random.choice(GESCHLECHT),
        "plz": plz,
        "ort": stadt,
        "staatsangehoerigkeit": random.choice(STAATSANGEHOERIGKEITEN),
        "qualifikation": random.choice(QUALIFIKATIONEN),
        "ausbildungsniveau": random.choice(AUSBILDUNGSNIVEAU),
        "arbeitsagentur_id": random.choice(AGENTUR_IDS),
        "registriert_vor_tagen": random.randint(30, 900),
    }
