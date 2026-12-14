# IL-01 | Analyse des logs applicatifs et détection d'anomalies
Fondation de développement, pas une solution terminée. Voir les neuf PDF. Docker Compose unique. En mode initial, producer et spark-bronze attendent; les seuls DAG et données de dashboard fournis sont des mocks. Ne pas soumettre comme projet fini.

## Démarrage (Docker Desktop Linux containers, Compose v2)
Copier `.env.example` vers `.env` (PowerShell: `Copy-Item .env.example .env` ; Bash: `cp .env.example .env`). Modifier les mots de passe locaux en valeurs alphanumériques (URL SQLAlchemy et interpolation Compose); ne jamais committer `.env`. Linux containers, 12 Go de RAM Docker conseillés, 20 Go disque; premier build/téléchargement nécessite Internet. Depuis la racine:

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs kafka-init minio-init airflow
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic logs
docker compose exec producer python /workspace/scripts/send_fixture.py
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic logs --from-beginning --max-messages 10
docker compose exec spark-bronze bash /workspace/scripts/spark_submit.sh /workspace/scripts/smoke_spark.py
docker compose exec airflow python /workspace/scripts/load_mock_gold.py
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags trigger il01_mock_daily
```

MinIO console http://localhost:9001 (credentials .env); Kafka host localhost:9092, containers kafka:29092; Airflow http://localhost:8080 (admin password from `docker compose logs airflow` or `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`); Grafana http://localhost:3000 (admin / password .env). Internal postgres:5432, not exposed. MinIO API localhost:9000 / minio:9000. Compose default private network. All host ports loopback only. No production security or HA.

## Independent work
M1 `ingestion/`; M2 `lake/`, `spark/bronze_stream.py`; M3 `spark/analytics.py`, `spark/train.py`, `spark/score.py`; M4 `dags/`, `spark/publish.py`, `spark/report.py`, `grafana/`. Shared contract `shared/contract.py`, JSON Schema and fixtures. Work in `feat/m1-ingestion`, `feat/m2-lake`, `feat/m3-spark`, `feat/m4-orchestration`; PR review for shared files. No student writes another's module without agreement. Each uses own Git account. `python -m unittest discover -s tests` verifies fixture arithmetic only. Mocks never use live paths: Spark dev experiments under `s3a://lake/dev/m2` or `dev/m3`, mock dashboard table separate. No deletion of live volumes or checkpoints during normal tests.

## Integration
1. Kafka + Bronze; 10 replay records from fresh offsets. 2. Silver 8 valid unique, Gold 5 groups, 4 errors; one invalid and one duplicate. 3. Score with trained baseline; holdout two injected incident windows, measure precision/recall, don't invent outcomes. 4. publish snapshot transaction, Grafana live and daily DAG. 5. Replace mock DAG with two real DAGs (`il01_analytics`, `il01_daily`); enable `RUN_PIPELINE=1` only after code exists. Both DAGs use default pool with one slot (check `airflow pools list`, set one if needed); no concurrent Hudi writer, compaction or purge. `docker compose up -d --build` then starts producer and Bronze continuously. Analytics bounded Structured Streaming every 2 min; one active run; reports/compaction/purge daily. Startup can be slow; do not claim hard realtime. Mock DAG manual only, delete it before demo.

## Maintenance
No `docker compose down -v` unless team explicitly agrees to destroy all data; `docker compose down` preserves named volumes. For tests use separate dev paths. Purge = Hudi cleaner obsolete file versions (retain 48h), not deleting raw logs; confirm with professor if event retention is expected. All synthetic logs, no personal data. See global PDF for official requirements and acceptance tests.

## Validation scope
Fixture tests, JSON/YAML parsing and Python syntax can be checked without Docker. Image builds, startup, Maven resolution, Hudi/MoR/S3A interactions, Airflow DAGs and Grafana not runtime-tested in generation environment. Check versions from `scripts/smoke_spark.py`; Hadoop must be 3.3.4. Validate all services on team machine before distribution of a final release.

## Final deployment

### Prerequisites

- Docker and Docker Compose
- Git
- Recommended development resources:
  4 CPU cores and 16 GB RAM

### Start the platform

Copy `.env.example` to `.env` and configure
development passwords before the first deployment.

Ensure RUN_PIPELINE=1, then execute:

    docker compose up -d --build

Verify the services:

    docker compose ps -a

### Application interfaces

| Service | Address |
|---|---|
| Airflow | http://localhost:8080 |
| Grafana | http://localhost:3000 |
| MinIO | http://localhost:9001 |
| Kafka | localhost:9092 |

When using GitHub Codespaces, access the web interfaces
through private forwarded ports.

### Airflow administration

Retrieve the initial administrator password privately:

    docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt

The platform contains two production pipeline DAGs:

- il01_analytics: every five minutes
- il01_daily: daily incident reporting, compaction and cleaning

Check their execution:

    docker compose exec airflow airflow dags list-runs -d il01_analytics
    docker compose exec airflow airflow dags list-runs -d il01_daily

### Simulate an incident

    docker compose exec producer python ingestion/producer.py --mode spike --duration 90 --seed 2026

The KMeans model scores completed minute windows.
After analytics and publication, detected anomalies
are displayed in Grafana and can trigger an alert.

### Stop the platform safely

    docker compose stop

Do not delete persistent volumes unless a complete
data reset is explicitly intended.

### Known limitations

- Single-node educational architecture.
- Aggregations are recomputed from Silver within
  Structured Streaming microbatch processing.
- No native stateful window aggregation with watermarks.
- Grafana may require a wider time range in Codespaces.
- MinIO uses an unofficial mirrored container image.
- A clean-volume deployment remains to be validated.
- Hudi cleaning removes obsolete file versions rather
  than deleting historical application log records.

