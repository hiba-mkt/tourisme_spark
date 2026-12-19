"""Étape 3 – Ingestion avec Spark Structured Streaming.

Chaque fichier CSV qui arrive dans data/stream_in est un micro-lot :
  1. il est ajouté à la zone bronze (Parquet) avec son numéro de lot et l'heure d'ingestion ;
  2. les KPI par année sont recalculés avec Spark SQL et exposés dans gold/stream_kpi.

Usage :
    python -m src.s3_streaming --once            # traite les fichiers présents puis s'arrête
    python -m src.s3_streaming --timeout 60      # écoute 60 s (lancer le simulateur à côté)
"""
import argparse
import json
import os

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

import config
from src.common import ensure_dirs, get_spark

SCHEMA = StructType([
    StructField("nationalite", StringType()),
    StructField("annee", IntegerType()),
    StructField("arrivees", DoubleType()),
])


def _batch_handler(spark):
    def handle(batch_df, batch_id):
        if batch_df.limit(1).count() == 0:
            return
        (batch_df.withColumn("batch_id", F.lit(int(batch_id)))
         .withColumn("ingested_at", F.current_timestamp())
         .write.mode("append").parquet(str(config.BRONZE)))
        spark.read.parquet(str(config.BRONZE)).createOrReplaceTempView("v_bronze_stream")
        kpi = spark.sql(f"""
            SELECT annee,
                   COALESCE(etrangers, somme_marches) + COALESCE(mre, 0) AS total_arrivees,
                   COALESCE(etrangers, somme_marches) AS etrangers,
                   COALESCE(mre, 0)                   AS mre,
                   marches, dernier_lot
            FROM (
                SELECT annee,
                       SUM(CASE WHEN LOWER(TRIM(nationalite)) RLIKE '{config.RE_ETRANGERS}'
                                THEN arrivees END) AS etrangers,
                       SUM(CASE WHEN LOWER(TRIM(nationalite)) RLIKE '{config.RE_MRE}'
                                THEN arrivees END) AS mre,
                       SUM(CASE WHEN NOT (LOWER(TRIM(nationalite)) RLIKE '{config.RE_NON_MARCHE}')
                                THEN arrivees END) AS somme_marches,
                       COUNT(DISTINCT CASE WHEN NOT (LOWER(TRIM(nationalite)) RLIKE '{config.RE_NON_MARCHE}')
                                           THEN nationalite END) AS marches,
                       MAX(batch_id) AS dernier_lot
                FROM v_bronze_stream
                GROUP BY annee
            ) t
            ORDER BY annee
        """)
        data = [json.loads(r) for r in kpi.toJSON().collect()]
        config.TMP.mkdir(parents=True, exist_ok=True)
        tmp = config.TMP / "stream_kpi.json"
        tmp.write_text(json.dumps(data), encoding="utf-8")
        os.replace(tmp, config.STREAM_KPI_JSON)          # écriture atomique : lecture sans conflit
        print(f"[stream] lot {batch_id} ingéré : {batch_df.count()} lignes")
    return handle


def start_stream(spark, once: bool = False, trigger_seconds: int = 2):
    """Démarre la requête de streaming et la renvoie (StreamingQuery)."""
    ensure_dirs()
    reader = (spark.readStream.schema(SCHEMA)
              .option("header", "true")
              .option("maxFilesPerTrigger", 1)          # un fichier = un micro-lot
              .csv(str(config.STREAM_IN)))
    writer = (reader.writeStream.foreachBatch(_batch_handler(spark))
              .option("checkpointLocation", str(config.CHECKPOINT)))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(
        processingTime=f"{trigger_seconds} seconds")
    return writer.start()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--timeout", type=float, default=0, help="durée d'écoute en secondes (0 = infini)")
    a = ap.parse_args()
    spark = get_spark("tourisme-streaming")
    q = start_stream(spark, once=a.once)
    try:
        if a.once:
            q.awaitTermination()
        else:
            q.awaitTermination(a.timeout) if a.timeout else q.awaitTermination()
    except KeyboardInterrupt:
        pass
    finally:
        if q.isActive:
            q.stop()
