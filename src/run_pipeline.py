"""Exécute toute la chaîne : collecte -> flux simulé + Structured Streaming -> Spark SQL -> MLlib.

Usage : python -m src.run_pipeline --delay 2      (delay = secondes entre deux lots du flux)
"""
import argparse

from src import s1_collect, s2_simulate_stream, s3_streaming, s4_preprocess, s5_ml
from src.common import get_spark, reset_streaming_state

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--delay", type=float, default=2.0)
    ap.add_argument("--skip-collect", action="store_true")
    a = ap.parse_args()

    if not a.skip_collect:
        s1_collect.run()
    spark = get_spark("tourisme-pipeline")
    reset_streaming_state()
    query = s3_streaming.start_stream(spark, once=False, trigger_seconds=1)
    s2_simulate_stream.simulate(delay=a.delay, reset=False)
    query.processAllAvailable()
    query.stop()
    s4_preprocess.run(spark)
    s5_ml.run(spark)
    print("Pipeline terminé. Lancez l'API : uvicorn api.main:app --port 8000")
