"""Interfaces Hudi du lac (M2).

M3 appelle write_silver(df) / write_gold(df) depuis le DAG analytics, rien d'autre.
Sans argument `path`, elles écrivent sur les chemins LIVE du contrat.
Pour tout test : passer path="s3a://lake/dev/m2/..." (jamais le live).
"""
from pyspark.sql import DataFrame, SparkSession
from shared.contract import SILVER, GOLD

SILVER_NAME = "logs_parsed"
GOLD_NAME = "errors_minute"
PARTITION_FIELD = "event_date"

HUDI_SPARK_CONF = {
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.kryo.registrator": "org.apache.spark.HoodieSparkKryoRegistrar",
    "spark.sql.extensions": "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.shuffle.partitions": "4",
}


def get_spark(app_name: str = "m2-hudi") -> SparkSession:
    b = SparkSession.builder.appName(app_name)
    for k, v in HUDI_SPARK_CONF.items():
        b = b.config(k, v)
    return b.getOrCreate()


def upsert(df: DataFrame, path: str, name: str, key: str, precombine: str,
           table_type: str, partition: str = PARTITION_FIELD) -> None:
    """Upsert Hudi. Mode append uniquement : jamais d'overwrite."""
    if table_type not in ("MERGE_ON_READ", "COPY_ON_WRITE"):
        raise ValueError(f"table_type invalide: {table_type}")
    missing = {key, precombine, partition} - set(df.columns)
    if missing:
        raise ValueError(f"colonnes manquantes dans le DataFrame: {sorted(missing)}")
    opts = {
        "hoodie.table.name": name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.partitionpath.field": partition,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.clean.automatic": "false",      # le cleaner est lancé par maintenance.py
        "hoodie.compact.inline": "false",       # idem pour la compaction
        "hoodie.datasource.hive_sync.enable": "false",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
    }
    df.write.format("hudi").options(**opts).mode("append").save(path)


def write_silver(df: DataFrame, path: str = SILVER) -> None:
    upsert(df, path, SILVER_NAME, "event_id", "ingest_ms", "MERGE_ON_READ")


def write_gold(df: DataFrame, path: str = GOLD) -> None:
    upsert(df, path, GOLD_NAME, "window_id", "updated_at_ms", "COPY_ON_WRITE")


def read_silver(spark: SparkSession, path: str = SILVER) -> DataFrame:
    return (spark.read.format("hudi")
            .option("hoodie.datasource.query.type", "snapshot").load(path))


def read_gold(spark: SparkSession, path: str = GOLD) -> DataFrame:
    return (spark.read.format("hudi")
            .option("hoodie.datasource.query.type", "snapshot").load(path))


def read_incremental(spark: SparkSession, path: str, begin_instant: str) -> DataFrame:
    """Enregistrements modifiés par les commits POSTÉRIEURS à begin_instant."""
    return (spark.read.format("hudi")
            .option("hoodie.datasource.query.type", "incremental")
            .option("hoodie.datasource.read.begin.instanttime", begin_instant)
            .load(path))


def list_files(spark: SparkSession, path: str) -> list:
    """Liste récursive des fichiers sous `path` (utile pour prouver timeline et deltas)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    out = []
    while it.hasNext():
        out.append(it.next().getPath().toString())
    return out