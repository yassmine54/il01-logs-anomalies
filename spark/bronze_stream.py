import argparse
import os
from pyspark.sql import SparkSession
from shared.contract import TOPIC, BRONZE, BRONZE_CHECKPOINT

ap = argparse.ArgumentParser()
ap.add_argument("--out", default=BRONZE)                  # défaut = chemin LIVE du contrat
ap.add_argument("--checkpoint", default=BRONZE_CHECKPOINT)
ap.add_argument("--once", action="store_true")            # traite tout le disponible puis s'arrête
ap.add_argument("--run-seconds", type=int, default=0)     # démo : tourne N secondes puis arrêt propre
ap.add_argument("--starting-offsets", default="earliest")   # "latest" pour les tests d'integration
args = ap.parse_args()

spark = (SparkSession.builder.appName("bronze")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
       .option("subscribe", TOPIC)
       .option("startingOffsets", args.starting_offsets)
       .option("failOnDataLoss", "true")
       .load())

# Aucun parsing : valeur Kafka intacte + métadonnées du contrat
df = raw.selectExpr("CAST(value AS STRING) AS raw_json", "topic",
                    "partition", "offset", "timestamp AS kafka_ts")

w = (df.writeStream.format("parquet").outputMode("append")
     .option("checkpointLocation", args.checkpoint))
w = w.trigger(availableNow=True) if args.once else w.trigger(processingTime="10 seconds")

q = w.start(args.out)
print(f"M2| bronze out={args.out} checkpoint={args.checkpoint} once={args.once}")

if args.once:
    q.awaitTermination()
elif args.run_seconds:
    q.awaitTermination(args.run_seconds)
    q.stop()
else:
    q.awaitTermination()

print("M2| numInputRows =", sum(p["numInputRows"] for p in q.recentProgress))
print("M2| lastProgress =", q.lastProgress)