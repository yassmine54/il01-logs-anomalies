import sys
from pyspark.sql import SparkSession

path, expected = sys.argv[1], int(sys.argv[2])
spark = (SparkSession.builder.appName("m2-check-bronze-stream")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

b = spark.read.parquet(path)
fx = (spark.read.text("file:///workspace/fixtures/kafka_messages.jsonl")
      .withColumnRenamed("value", "raw_json"))

n = b.count()
missing = fx.exceptAll(b.select("raw_json")).count()   # message Kafka absent ou modifié
dups = b.groupBy("partition", "offset").count().filter("count > 1").count()
invalid = b.filter(b.raw_json.contains("bad001")).count()
e002 = b.filter(b.raw_json.contains('"event_id":"e002"')).count()

print(f"M2| lignes={n} attendu={expected} fixture_manquantes={missing}")
print(f"M2| offsets_dupliques={dups} invalide_conserve={invalid} e002_doublon={e002}")
print(f"M2| colonnes={b.dtypes}")
b.groupBy("partition").count().orderBy("partition").show()
b.select("raw_json", "partition", "offset").orderBy("partition", "offset").show(20, truncate=55)

ok = n == expected and missing == 0 and dups == 0 and invalid >= 1 and e002 >= 2
print("M2| RESULTAT:", "OK" if ok else "ECHEC")
spark.stop()
sys.exit(0 if ok else 1)