-- Continuously build the Arbeitssuchender 360 product by joining the
-- registration stream with per-person aggregates from all source domains.
-- Regular joins + upsert sink keep one current row per job seeker.
--
-- NOTE: the sink is an upsert changelog table (emits UB/UA/D), so every output
-- column must be DETERMINISTIC. We therefore derive letztes_update_ts from the
-- newest source event timestamp (GREATEST of all *_ts) instead of the
-- non-deterministic CURRENT_TIMESTAMP.
INSERT INTO `statistik.arbeitssuchende.person360`
SELECT
  r.arbeitssuchender_id,
  r.vorname,
  r.nachname,
  r.geburtsdatum,
  r.plz,
  r.ort,
  r.qualifikation,
  CAST(r.ausbildungsniveau AS STRING)                     AS ausbildungsniveau,
  COALESCE(q.anzahl_qualifizierungen, 0)                  AS anzahl_qualifizierungen,
  COALESCE(v.anzahl_vermittlungen, 0)                     AS anzahl_vermittlungen,
  v.letzter_arbeitgeber,
  v.letztes_gehalt_brutto_monat,
  COALESCE(ae.anzahl_antraege, 0)                         AS anzahl_antraege,
  COALESCE(ab.anzahl_bewilligungen, 0)                    AS anzahl_bewilligungen,
  COALESCE(z.gesamte_leistungen_euro, CAST(0.0 AS DOUBLE)) AS gesamte_leistungen_euro,
  COALESCE(ab.anzahl_bewilligungen, 0) > 0                AS aktiver_fall,
  TO_TIMESTAMP_LTZ(r.registriert_am_ts, 3)               AS erstregistrierung_ts,
  TO_TIMESTAMP_LTZ(
    GREATEST(
      r.registriert_am_ts,
      COALESCE(q.max_ts, 0),
      COALESCE(v.max_ts, 0),
      COALESCE(ae.max_ts, 0),
      COALESCE(ab.max_ts, 0),
      COALESCE(z.max_ts, 0)
    ), 3)                                                 AS letztes_update_ts
FROM `arbeitsvermittlung.arbeitssuchende.registriert` r
LEFT JOIN (
  SELECT
    arbeitssuchender_id,
    COUNT(*)                    AS anzahl_qualifizierungen,
    MAX(abgeschlossen_am_ts)    AS max_ts
  FROM `arbeitsvermittlung.qualifizierungen.abgeschlossen`
  GROUP BY arbeitssuchender_id
) q ON r.arbeitssuchender_id = q.arbeitssuchender_id
LEFT JOIN (
  SELECT
    arbeitssuchender_id,
    COUNT(*)                        AS anzahl_vermittlungen,
    LAST_VALUE(arbeitgeber)         AS letzter_arbeitgeber,
    LAST_VALUE(gehalt_brutto_monat) AS letztes_gehalt_brutto_monat,
    MAX(vermittelt_am_ts)           AS max_ts
  FROM `arbeitsvermittlung.vermittlungen.erfolgt`
  GROUP BY arbeitssuchender_id
) v ON r.arbeitssuchender_id = v.arbeitssuchender_id
LEFT JOIN (
  SELECT
    arbeitssuchender_id,
    COUNT(*)                 AS anzahl_antraege,
    MAX(eingegangen_am_ts)   AS max_ts
  FROM `leistungserbringung.antraege.eingegangen`
  GROUP BY arbeitssuchender_id
) ae ON r.arbeitssuchender_id = ae.arbeitssuchender_id
LEFT JOIN (
  SELECT
    arbeitssuchender_id,
    COUNT(*)               AS anzahl_bewilligungen,
    MAX(bewilligt_am_ts)   AS max_ts
  FROM `leistungserbringung.antraege.bewilligt`
  WHERE status = 'BEWILLIGT'
  GROUP BY arbeitssuchender_id
) ab ON r.arbeitssuchender_id = ab.arbeitssuchender_id
LEFT JOIN (
  SELECT
    arbeitssuchender_id,
    SUM(betrag_euro)     AS gesamte_leistungen_euro,
    MAX(zahlung_am_ts)   AS max_ts
  FROM `leistungserbringung.zahlungen.ausgefuehrt`
  GROUP BY arbeitssuchender_id
) z ON r.arbeitssuchender_id = z.arbeitssuchender_id;
