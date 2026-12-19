"""Utilitaires communs : session Spark, chemins Gold, remise à zéro du flux."""
import os
import sys
import shutil

import config

IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(app_name: str = "tourisme-spark"):
    """Crée (ou récupère) la SparkSession. Sur Databricks, la session existante est réutilisée."""
    from pyspark.sql import SparkSession

    if not IS_DATABRICKS:   # Spark doit utiliser le même Python que le programme
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        bindir = os.path.dirname(sys.executable)      # comme « source activate » : python3 = celui de l'environnement
        if not os.environ.get("PATH", "").startswith(bindir):
            os.environ["PATH"] = bindir + os.pathsep + os.environ.get("PATH", "")
    builder = SparkSession.builder.appName(app_name)
    if not IS_DATABRICKS:
        builder = (builder.master("local[*]")
                   .config("spark.pyspark.python", sys.executable)
                   .config("spark.pyspark.driver.python", sys.executable)
                   .config("spark.ui.showConsoleProgress", "false")
                   .config("spark.sql.session.timeZone", "UTC"))
    spark = builder.getOrCreate()
    for action in (lambda: spark.conf.set("spark.sql.shuffle.partitions", "8"),
                   lambda: spark.sparkContext.setLogLevel("WARN")):
        try:
            action()
        except Exception:  # certaines configurations (cluster partagé) l'interdisent
            pass
    return spark


def gold(name: str) -> str:
    return str(config.GOLD / name)


def ensure_dirs() -> None:
    for p in (config.RAW, config.LONG_CSV.parent, config.STREAM_IN, config.TMP,
              config.CHECKPOINT, config.BRONZE.parent, config.GOLD):
        p.mkdir(parents=True, exist_ok=True)


def reset_streaming_state() -> None:
    """Supprime le flux simulé, le checkpoint et la zone bronze pour relancer proprement."""
    for p in (config.STREAM_IN, config.TMP, config.CHECKPOINT, config.BRONZE, config.STREAM_KPI):
        shutil.rmtree(p, ignore_errors=True)
    config.STREAM_KPI_JSON.unlink(missing_ok=True)
    ensure_dirs()
