
import os
import shutil

from pyspark.sql import SparkSession, functions as F
import spark.score as score

spark = SparkSession.builder.appName("M3-Test-Corrupt-Model").getOrCreate()

original_model_dir = score.MODEL_DIR
test_model_dir = "/state/model-corrupt-test"

try:
    # Créer un faux modèle avec des métadonnées JSON invalides
    os.makedirs(os.path.join(test_model_dir, "pipeline"), exist_ok=True)

    metadata_path = os.path.join(test_model_dir, "metadata.json")
    with open(metadata_path, "w", encoding="utf-8") as file:
        file.write("{ fichier json invalide ")

    score.MODEL_DIR = test_model_dir

    df = spark.range(1).select(
        (F.current_timestamp() - F.expr("INTERVAL 1 MINUTE")).alias("minute_start"),
        F.lit("payment").alias("service"),
        F.lit(2).cast("double").alias("error_count"),
        F.lit(0.5).cast("double").alias("error_rate"),
        F.lit(None).cast("double").alias("anomaly_score"),
        F.lit(None).cast("boolean").alias("is_anomaly"),
        F.lit(None).cast("string").alias("model_version")
    )

    try:
        score.score_windows(df)
        print("ERREUR : le modèle corrompu n'a pas été détecté.")

    except Exception as error:
        print("SUCCES : le modèle corrompu a été détecté.")
        print("Type d'erreur :", type(error).__name__)

finally:
    score.MODEL_DIR = original_model_dir
    shutil.rmtree(test_model_dir, ignore_errors=True)
    spark.stop()
