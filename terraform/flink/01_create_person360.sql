-- Analytical Data Product: Arbeitssuchender 360
-- Owned by the Statistik domain, created via Confluent Cloud Flink DDL.
-- PRIMARY KEY makes this an upsert (changelog) table keyed by arbeitssuchender_id.
CREATE TABLE `statistik.arbeitssuchende.person360` (
  arbeitssuchender_id          STRING,
  vorname                      STRING,
  nachname                     STRING,
  geburtsdatum                 STRING,
  plz                          STRING,
  ort                          STRING,
  qualifikation                STRING,
  ausbildungsniveau            STRING,
  anzahl_qualifizierungen      BIGINT,
  anzahl_vermittlungen         BIGINT,
  letzter_arbeitgeber          STRING,
  letztes_gehalt_brutto_monat  DOUBLE,
  anzahl_antraege              BIGINT,
  anzahl_bewilligungen         BIGINT,
  gesamte_leistungen_euro      DOUBLE,
  aktiver_fall                 BOOLEAN,
  erstregistrierung_ts         TIMESTAMP_LTZ(3),
  letztes_update_ts            TIMESTAMP_LTZ(3),
  PRIMARY KEY (arbeitssuchender_id) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'value.format' = 'avro-registry',
  'key.format' = 'avro-registry'
);
