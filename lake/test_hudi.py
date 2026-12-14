import argparse
import re
import sys
import time
from collections import Counter

from pyspark.sql import functions as F

from lake.hudi_io import (get_spark, write_silver, write_gold, read_silver, read_gold,
                          read_incremental, list_files)
from shared.contract import SILVER_DDL, GOLD_DDL

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="s3a://lake/dev/m2/hudi_" + time.strftime("%Y%m%d%H%M%S"))
ap.add_argument("--skip-old-replay", action="store_true",
                help="ne pas rejouer une version a precombine inferieur (test de compaction)")
args = ap.parse_args()
S_PATH = args.base + "/logs_parsed"
G_PATH = args.base + "/errors_minute"

spark = get_spark("m2-test-hudi")
spark.sparkContext.setLogLevel("WARN")
fails = []


def check(label, cond, detail=""):
    print(f"M2| {'OK  ' if cond else 'FAIL'} {label} {detail}")
    if not cond:
        fails.append(label)


def same(expected, actual):
    a = actual.select(*expected.columns)
    return expected.exceptAll(a).count() == 0 and a.exceptAll(expected).count() == 0


def props(path):
    rows = [r.value for r in spark.read.text(path + "/.hoodie/hoodie.properties").collect()]
    pat = r"type|precombine|ordering|merge|payload|recordkey|partition"
    return [l for l in rows if not l.startswith("#") and re.search(pat, l)]


def timeline_and_logs(path):
    files = list_files(spark, path)
    meta = [f for f in files if "/.hoodie/" in f and "/.hoodie/metadata/" not in f]
    ext = Counter(f.rsplit(".", 1)[-1] for f in meta)
    logs = [f for f in files if "/.hoodie/" not in f and ".log." in f.rsplit("/", 1)[-1]]
    return ext, len(logs)


print("M2| base =", args.base)
silver = spark.read.schema(SILVER_DDL).json("file:///workspace/fixtures/silver_expected.jsonl")
gold = spark.read.schema(GOLD_DDL).json("file:///workspace/fixtures/gold_expected.jsonl")
check("fixture silver = 8 lignes", silver.count() == 8, f"({silver.count()})")
check("fixture gold = 5 lignes", gold.count() == 5, f"({gold.count()})")

# ---------- SILVER (MERGE_ON_READ) ----------
write_silver(silver, S_PATH)
snap = read_silver(spark, S_PATH)
check("silver count = 8", snap.count() == 8, f"({snap.count()})")
check("silver identique a la fixture (hors _hoodie)", same(silver, snap))
check("silver erreurs = 4", snap.filter("level = 'ERROR'").count() == 4)
sp = props(S_PATH)
for l in sp:
    print("M2| silver prop |", l)
check("silver est MERGE_ON_READ", any("MERGE_ON_READ" in l for l in sp))

begin = time.strftime("%Y%m%d%H%M%S") + "000"   # horloge du conteneur, en UTC
print("M2| instant de depart incremental =", begin)
time.sleep(3)                                      # le commit suivant se termine apres begin

# upsert d'une meme cle avec precombine superieur
upd = (silver.filter("event_id = 'e003'")
       .withColumn("message", F.lit("Slow response (updated)"))
       .withColumn("ingest_ms", F.col("ingest_ms") + 1000))
write_silver(upd, S_PATH)
snap = read_silver(spark, S_PATH)
check("silver count stable apres upsert = 8", snap.count() == 8, f"({snap.count()})")
row = snap.filter("event_id = 'e003'").first()
check("e003 mis a jour", row["message"] == "Slow response (updated)", f"({row['message']})")

# lecture incrementale
inc = read_incremental(spark, S_PATH, begin)
print("M2| commits vus par l'incremental =",
      sorted(r[0] for r in inc.select("_hoodie_commit_time").distinct().collect()))
ids = [r["event_id"] for r in inc.select("event_id").collect()]
check("incremental = seulement e003", ids == ["e003"], f"({ids})")

# plusieurs deltas MoR
for eid, plus in (("e004", 2000), ("e005", 3000), ("e006", 4000)):
    d = (silver.filter(F.col("event_id") == eid)
         .withColumn("message", F.concat(F.col("message"), F.lit(" v2")))
         .withColumn("ingest_ms", F.col("ingest_ms") + plus))
    write_silver(d, S_PATH)
snap = read_silver(spark, S_PATH)
check("silver count stable apres 3 upserts = 8", snap.count() == 8, f"({snap.count()})")
ext, nlogs = timeline_and_logs(S_PATH)
print("M2| timeline silver (extensions) =", dict(ext))
print("M2| fichiers log delta MoR =", nlogs)
names = sorted(f.rsplit("/", 1)[-1] for f in list_files(spark, S_PATH) if f.endswith(".deltacommit"))
print("M2| deltacommits =", names)
check("deltacommits >= 4", ext.get("deltacommit", 0) >= 4)
check("fichiers log (deltas) presents", nlogs >= 1)

# observation : que devient une ecriture avec precombine INFERIEUR ? (non assert)
# observation : que devient une ecriture avec precombine INFERIEUR ? (non assert)
if not args.skip_old_replay:
    write_silver(silver.filter("event_id = 'e003'"), S_PATH)
    snap = read_silver(spark, S_PATH)
    check("silver count stable apres replay ancien = 8", snap.count() == 8)
    print("M2| OBS replay precombine inferieur -> e003.message =",
          snap.filter("event_id = 'e003'").first()["message"])
else:
    print("M2| OBS replay ancien saute (--skip-old-replay)")

# ---------- GOLD (COPY_ON_WRITE) ----------
write_gold(gold, G_PATH)
gsnap = read_gold(spark, G_PATH)
check("gold count = 5", gsnap.count() == 5, f"({gsnap.count()})")
check("gold identique a la fixture (hors _hoodie)", same(gold, gsnap))
check("gold total erreurs = 4", gsnap.agg(F.sum("error_count")).first()[0] == 4)
gp = props(G_PATH)
for l in gp:
    print("M2| gold prop |", l)
check("gold est COPY_ON_WRITE", any("COPY_ON_WRITE" in l for l in gp))

g1 = (gold.filter("window_id = 'auth|2026-12-10T10:00:00Z'")
      .withColumn("anomaly_score", F.lit(0.9)).withColumn("is_anomaly", F.lit(True))
      .withColumn("model_version", F.lit("test-v1"))
      .withColumn("updated_at_ms", F.col("updated_at_ms") + 1000))
write_gold(g1, G_PATH)
gsnap = read_gold(spark, G_PATH)
check("gold count stable apres upsert = 5", gsnap.count() == 5, f"({gsnap.count()})")
check("gold total erreurs toujours = 4", gsnap.agg(F.sum("error_count")).first()[0] == 4)
grow = gsnap.filter("window_id = 'auth|2026-12-10T10:00:00Z'").first()
check("gold anomalie ecrite", grow["anomaly_score"] == 0.9 and grow["is_anomaly"] is True)

print("M2| base utilisee (a garder pour le segment 4) =", args.base)
print("M2| RESULTAT:", "OK" if not fails else "ECHEC " + str(fails))
spark.stop()
sys.exit(0 if not fails else 1)