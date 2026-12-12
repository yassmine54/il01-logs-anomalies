# Data Lake M2 : résultats du Segment 1

## Environnement
- Spark 3.5.3, Hadoop 3.3.4, Java 17, Hudi 1.0.2 (jar chargé, pas encore testé)
- MinIO : image miroir non officielle `dappros/minio:RELEASE.2025-09-07T16-13-09Z`
  (digest sha256:624bad2fe79a8613aa3c5c9b765ebcab365080b8445cf1b05c357cc7753725f0).
  Les images officielles ne sont plus publiées sur Docker Hub ni Quay.io.
  Le build depuis les sources n'a pas abouti (réseau instable).
- Bucket : `lake`, chemins de test sous `s3a://lake/dev/`

## Tests réalisés
1. `docker compose logs minio-init` : `lake bucket ready`
2. `scripts/smoke_spark.py` : écriture et relecture Parquet dans `s3a://lake/dev/smoke/parquet`
3. `lake/check_bronze_parquet.py` : fixture `bronze.jsonl` (schéma BRONZE_DDL) vers
   `s3a://lake/dev/m2/bronze`, puis relecture et comparaison.

## Résultats (exécution réelle)
- fixture = 10, parquet = 10, manquantes = 0, en trop = 0
- offsets dupliqués = 0, types identiques = True
- Après `docker compose restart minio` (volume conservé) : mêmes résultats

## Commandes
docker compose exec -T spark-bronze bash /workspace/scripts/spark_submit.sh /workspace/lake/check_bronze_parquet.py
docker compose exec -T spark-bronze bash /workspace/scripts/spark_submit.sh /workspace/lake/check_bronze_parquet.py --verify-only

## Limites connues
- Image MinIO tierce, à remplacer si l'équipe construit l'image depuis les sources.
- Le compoPS C:\Users\DXB\Desktop\il01-logs-anomalies> docker compose exec -T spark-bronze bash -c "$sub /workspace/lake/check_bronze_stream.py s3a://lake/dev/m2/bronze_stream 13" 2>&1 | Select-String $flt

M2| lignes=14 attendu=13 fixture_manquantes=0
M2| offsets_dupliques=0 invalide_conserve=1 e002_doublon=2
M2| colonnes=[('raw_json', 'string'), ('topic', 'string'), ('partition', 
'int'), ('offset', 'bigint'), ('kafka_ts', 'timestamp')]
M2| RESULTAT: ECHEC


PS C:\Users\DXB\Desktop\il01-logs-anomalies> docker compose exec -T spark-bronze bash -c "$sub /workspace/lake/check_bronze_stream.py s3a://lake/dev/m2/bronze_stream 14" 2>&1 | Select-String "M2\||event_id"

M2| lignes=14 attendu=14 fixture_manquantes=0
M2| offsets_dupliques=0 invalide_conserve=1 e002_doublon=2
M2| colonnes=[('raw_json', 'string'), ('topic', 'string'), ('partition', 
'int'), ('offset', 'bigint'), ('kafka_ts', 'timestamp')]
|{"event_id":"e002","raw_line":"2026-12-10T10:00:15Z ...|        0|     0|
|{"event_id":"e006","raw_line":"2026-12-10T10:01:15Z ...|        0|     1|
|{"event_id":"e007","raw_line":"2026-12-10T10:01:22Z ...|        0|     2|
|{"event_id":"e002","raw_line":"2026-12-10T10:00:15Z ...|        0|     3|
|    {"event_id":"bad001","raw_line":"invalid log line"}|        0|     4|
|{"event_id":"e009","raw_line":"2026-12-10T10:02:05Z ...|        0|     5|
|{"event_id":"e010","raw_line":"2026-12-10T10:02:30Z ...|        0|     6|
|{"event_id":"e003","raw_line":"2026-12-10T10:00:20Z ...|        1|     0|
|{"event_id":"e004","raw_line":"2026-12-10T10:00:30Z ...|        1|     1|
|{"event_id":"e005","raw_line":"2026-12-10T10:01:04Z ...|        1|     2|
|{"event_id":"e001","raw_line":"2026-12-10T10:00:01Z ...|        2|     0|
|{"event_id":"e008","raw_line":"2026-12-10T10:01:50Z ...|        2|     1|
|{"event_id":"e011","raw_line":"2026-12-10T10:03:00Z ...|        2|     2|
|{"event_id":"e012","raw_line":"2026-12-10T10:03:30Z ...|        2|     3|
M2| RESULTAT: OK


PS C:\Users\DXB\Desktop\il01-logs-anomalies> docker compose exec -T spark-bronze bash -c "$sub /workspace/spark/bronze_stream.py --out s3a://lake/dev/m2/bronze_stream --checkpoint /state/checkpoints/dev_m2_bronze --once" 2>&1 | Select-String "M2\| numInputRows"

M2| numInputRows = 0


PS C:\Users\DXB\Desktop\il01-logs-anomalies> rtement du commit S3A (écritures concurrentes, rename) n'est pas évalué ici.
- Capture de la console MinIO : à ajouter.
## Segment 3 : Hudi Silver et Gold
Code : `lake/hudi_io.py`, test : `lake/test_hudi.py` (écrit sous `s3a://lake/dev/m2/hudi_<date>`).
- Silver `logs_parsed` : MERGE_ON_READ, clé event_id, precombine ingest_ms, partition event_date
- Gold `errors_minute` : COPY_ON_WRITE, clé window_id, precombine updated_at_ms, partition event_date
Résultats réels : Silver 8 lignes (4 erreurs), Gold 5 lignes (4 erreurs au total), counts stables après
chaque upsert, 4 deltacommits et fichiers log MoR, lecture incrémentale limitée aux lignes modifiées.
Config observée (hoodie.properties) : record.merge.mode=EVENT_TIME_ORDERING.
Observation : rejouer une version à precombine inférieur ne remplace pas la version récente.
Limites : S3A (commit non atomique), écritures concurrentes non testées.
