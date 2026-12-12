import sys
from lake.hudi_io import get_spark, list_files

path = sys.argv[1]
spark = get_spark("m2-inspect")
spark.sparkContext.setLogLevel("ERROR")
files = list_files(spark, path)
meta = sorted(f.rsplit("/", 1)[-1] for f in files
              if "/.hoodie/" in f and "/.hoodie/metadata/" not in f)
data = sorted(f.split(path, 1)[-1] for f in files if "/.hoodie/" not in f)
print("M2| timeline =", meta)
print("M2| fichiers_donnees =", len(data))
for d in data:
    print("M2|  ", d)
spark.stop()