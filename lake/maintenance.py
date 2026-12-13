"""CLI de maintenance Hudi (M2) : compact (Silver MoR) et purge (cleaner).

Appele par M4 sans option en live :  bash scripts/spark_submit.sh lake/maintenance.py compact
Options --silver-path / --gold-path / --retain-commits / --keep-versions : TESTS DEV uniquement.
Sortie non nulle en cas d'erreur.
"""
import argparse
import sys
from collections import Counter

from pyspark.sql import functions as F

from lake.hudi_io import get_spark, read_silver, read_gold, list_files
from shared.contract import SILVER, GOLD, SILVER_DDL

BUSINESS_COLS = [c.split()[0] for c in SILVER_DDL.split(",")]


def log(*a):
    print("M2|", *a, flush=True)


def rows(df):
    return [r.asDict() for r in df.collect()]


def business_cols(df):
    return [c for c in df.columns if not c.startswith("_hoodie")]


def fingerprint(df, cols):
    """(count, checksum) sur les champs metier uniquement (hors colonnes _hoodie)."""
    r = df.agg(F.count("*").alias("n"),
               F.sum(F.xxhash64(*cols).cast("decimal(38,0)")).alias("h")).first()
    return r["n"], str(r["h"])


def timeline(spark, path):
    return [f.rsplit("/", 1)[-1] for f in list_files(spark, path)
            if "/.hoodie/" in f and "/.hoodie/metadata/" not in f]


def ext_count(names):
    return dict(Counter(n.split(".", 1)[-1] if "." in n else n for n in names))


def pending_plans(spark, path):
    out = rows(spark.sql(f"CALL show_compaction(path => '{path}')"))
    return [r for r in out if str(r.get("state", "")).upper() in ("REQUESTED", "INFLIGHT")]


def compact(spark, silver_path):
    snap = read_silver(spark, silver_path)
    before = fingerprint(snap, BUSINESS_COLS)
    rows_before = {r["event_id"]: r for r in rows(snap.select(*BUSINESS_COLS))}
    log("compact avant : count, checksum =", before)
    t0 = timeline(spark, silver_path)
    log("timeline avant =", ext_count(t0))

    pend = pending_plans(spark, silver_path)
    if pend:
        log("plan de compaction deja en attente (retry) :", pend)
    else:
        res = rows(spark.sql(f"CALL run_compaction(op => 'schedule', path => '{silver_path}')"))
        log("schedule ->", res)
        pend = pending_plans(spark, silver_path)

    if not pend:
        log("NO-OP : aucun delta eligible a compacter")
    else:
        res = rows(spark.sql(f"CALL run_compaction(op => 'run', path => '{silver_path}')"))
        log("run ->", res)

    log("show_compaction ->", rows(spark.sql(f"CALL show_compaction(path => '{silver_path}')")))
    t1 = timeline(spark, silver_path)
    log("timeline apres =", ext_count(t1))
    log("nouveaux instants =", sorted(set(t1) - set(t0)))

    snap2 = read_silver(spark, silver_path)
    after = fingerprint(snap2, BUSINESS_COLS)
    log("compact apres : count, checksum =", after)
    if after != before:
        rows_after = {r["event_id"]: r for r in rows(snap2.select(*BUSINESS_COLS))}
        for k in sorted(set(rows_before) | set(rows_after)):
            if rows_before.get(k) != rows_after.get(k):
                log("DIFF", k, "| avant =", rows_before.get(k), "| apres =", rows_after.get(k))
        raise RuntimeError(f"la compaction a modifie les donnees logiques : {before} -> {after}")
    log("compact OK : meme count et meme checksum")


def purge(spark, silver_path, gold_path, hours, retain_commits=None, keep_versions=None):
    # Le cleaner ne touche que ces deux tables Hudi : jamais Bronze ni les checkpoints.
    targets = [("logs_parsed", silver_path, read_silver), ("errors_minute", gold_path, read_gold)]
    for name, path, reader in targets:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING HUDI LOCATION '{path}'")
        loc = [r for r in rows(spark.sql(f"DESCRIBE TABLE EXTENDED {name}"))
               if r.get("col_name") == "Location"]
        log(f"table {name} : location catalogue =", loc[0]["data_type"] if loc else "?",
            "| chemin demande =", path)

        df0 = reader(spark, path)
        cols = business_cols(df0)
        n0, h0 = fingerprint(df0, cols)
        files0 = [f for f in list_files(spark, path) if "/.hoodie/" not in f]
        log(f"purge {name} avant : count={n0} checksum={h0} fichiers_donnees={len(files0)}")
        log(f"timeline {name} avant =", ext_count(timeline(spark, path)))

        if keep_versions is not None:
            sql = (f"CALL run_clean(table => '{name}', clean_policy => 'KEEP_LATEST_FILE_VERSIONS', "
                   f"file_versions_retained => {keep_versions})")
        elif retain_commits is not None:
            sql = (f"CALL run_clean(table => '{name}', clean_policy => 'KEEP_LATEST_COMMITS', "
                   f"retain_commits => {retain_commits})")
        else:
            sql = (f"CALL run_clean(table => '{name}', clean_policy => 'KEEP_LATEST_BY_HOURS', "
                   f"hours_retained => {hours})")
        log("sql =", sql)
        res = rows(spark.sql(sql))
        log(f"run_clean {name} ->", res)

        files1 = [f for f in list_files(spark, path) if "/.hoodie/" not in f]
        n1, h1 = fingerprint(reader(spark, path), cols)
        log(f"timeline {name} apres =", ext_count(timeline(spark, path)))
        log(f"purge {name} apres : count={n1} checksum={h1} fichiers_donnees={len(files1)}"
            f" (supprimes={len(files0) - len(files1)})")
        if (n0, h0) != (n1, h1):
            raise RuntimeError(f"{name}: le cleaner a modifie la version courante")
        if len(files0) == len(files1):
            log(f"{name}: 0 fichier supprime (aucune ancienne version eligible)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["compact", "purge"])
    ap.add_argument("--silver-path", default=SILVER)
    ap.add_argument("--gold-path", default=GOLD)
    ap.add_argument("--hours", type=int, default=48, help="retention du cleaner (48 par defaut)")
    ap.add_argument("--retain-commits", type=int, default=None,
                    help="TEST DEV uniquement : politique KEEP_LATEST_COMMITS")
    ap.add_argument("--keep-versions", type=int, default=None,
                    help="TEST DEV uniquement : politique KEEP_LATEST_FILE_VERSIONS")
    a = ap.parse_args()

    spark = get_spark("m2-maintenance")
    spark.sparkContext.setLogLevel("WARN")
    log("action =", a.action, "silver =", a.silver_path, "gold =", a.gold_path)
    try:
        if a.action == "compact":
            compact(spark, a.silver_path)
        else:
            purge(spark, a.silver_path, a.gold_path, a.hours, a.retain_commits, a.keep_versions)
    except Exception as e:
        log("ERREUR :", type(e).__name__, str(e)[:1500])
        spark.stop()
        sys.exit(1)
    spark.stop()
    log("TERMINE sans erreur")


if __name__ == "__main__":
    main()