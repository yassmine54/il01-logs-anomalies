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
- Le comportement du commit S3A (écritures concurrentes, rename) n'est pas évalué ici.
- Capture de la console MinIO : à ajouter.