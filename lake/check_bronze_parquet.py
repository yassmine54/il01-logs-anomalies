import sys
from pyspark.sql import SparkSession
from shared.contract import BRONZE_DDL

SRC = "file:///workspace/fixtures/bronze.jsonl"
DEST = "s3a://lake/dev/m2/bronze"   # chemin DEV, jamais le chemin live

spark = (SparkSession.builder.appName("m2-bronze-check")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
verify_only = "--verify-only" in sys.argv

src = spark.read.schema(BRONZE_DDL).json(SRC)
n_src = src.count()
if not verify_only:
    src.write.mode("overwrite").parquet(DEST)   # overwrite OK ici : dossier de test
back = spark.read.parquet(DEST)

n_back = back.count()
missing = src.exceptAll(back).count()
extra = back.exceptAll(src).count()
dups = back.groupBy("partition", "offset").count().filter("count > 1").count()
types_ok = src.dtypes == back.dtypes

print(f"M2| fixture={n_src} parquet={n_back} manquantes={missing} en_trop={extra}")
print(f"M2| offsets_dupliques={dups} types_identiques={types_ok}")
print(f"M2| dtypes={back.dtypes}")
back.select("raw_json", "partition", "offset").orderBy("partition", "offset").show(3, truncate=60)

ok = n_src == n_back and missing == 0 and extra == 0 and dups == 0 and types_ok
print("M2| RESULTAT:", "OK" if ok else "ECHEC")
spark.stop()
sys.exit(0 if ok else 1)