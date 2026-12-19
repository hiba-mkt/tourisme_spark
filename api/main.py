"""Backend de l'application : API FastAPI dont tous les traitements reposent sur Apache Spark.

Lancement : uvicorn api.main:app --port 8000
(Démo locale uniquement : l'endpoint /sql n'est pas prévu pour être exposé sur Internet.)
"""
import json
import re
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi import Body, FastAPI, HTTPException, Query  # noqa: E402
from fastapi.middleware.cors import CORSMiddleware  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from src import s1_collect, s2_simulate_stream, s3_streaming, s4_preprocess, s5_ml  # noqa: E402
from src.common import get_spark, gold, reset_streaming_state  # noqa: E402

app = FastAPI(title="Tourisme Maroc – API Spark", version="1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

TABLES = ["serie_marches", "profils", "kpi_annee", "top_marches", "concentration", "qualite",
          "ml_clusters", "ml_cluster_summary", "ml_cluster_search", "ml_predictions",
          "ml_regression_metrics", "ml_forecast", "ml_importance", "ml_summary"]

_lock = threading.Lock()
_spark = None
_available: set = set()
_jobs: dict = {}
_stream = {"query": None, "thread": None, "stop": None, "started": None}


# ----------------------------------------------------------------------------- Spark
def _register(sp):
    """(Re)déclare les tables gold comme vues SQL de la session."""
    _available.clear()
    for name in TABLES:
        path = Path(gold(name))
        if path.exists():
            sp.catalog.refreshByPath(str(path))
            sp.read.parquet(str(path)).createOrReplaceTempView(name)
            _available.add(name)


def spark():
    global _spark
    with _lock:
        if _spark is None:
            _spark = get_spark("tourisme-api")
            _register(_spark)
    return _spark


def rows(df, limit: Optional[int] = None):
    if limit:
        df = df.limit(limit)
    return [json.loads(r) for r in df.toJSON().collect()]


def table(name):
    sp = spark()
    if name not in _available:
        raise HTTPException(404, f"Table '{name}' absente : exécutez d'abord l'étape correspondante.")
    return sp.table(name)


# ----------------------------------------------------------------------------- général
@app.get("/health")
def health():
    sp = spark()
    return {"statut": "ok", "spark": sp.version, "tables": sorted(_available)}


@app.get("/dataset")
def dataset():
    return {"titre": config.DATASET_TITRE, "producteur": config.DATASET_PRODUCTEUR,
            "fiche": config.DATASET_FICHE_URL, "licence": config.DATASET_LICENCE,
            "unite": config.UNITE, "annee_test": config.TEST_YEAR, "annee_choc": config.SHOCK_YEAR}


# ----------------------------------------------------------------------------- tâches Spark
@app.get("/jobs")
def jobs():
    return _jobs


@app.post("/jobs/{step}")
def launch(step: str):
    if step not in ("collect", "preprocess", "ml", "all"):
        raise HTTPException(404, "Étape inconnue : collect | preprocess | ml | all")
    if any(j.get("etat") == "en cours" for j in _jobs.values()):
        raise HTTPException(409, "Une tâche est déjà en cours.")
    job = {"etat": "en cours", "debut": datetime.now().isoformat(timespec="seconds"),
           "fin": None, "message": ""}
    _jobs[step] = job

    def work():
        try:
            if step == "collect":
                job["message"] = f"{len(s1_collect.run())} lignes converties"
            else:
                sp = spark()
                if step in ("preprocess", "all"):
                    s4_preprocess.run(sp)
                if step in ("ml", "all"):
                    s5_ml.run(sp)
                _register(sp)
                job["message"] = "tables gold à jour"
            job["etat"] = "terminé"
        except Exception as e:  # noqa: BLE001
            job["etat"] = "erreur"
            job["message"] = f"{type(e).__name__}: {e}"
        job["fin"] = datetime.now().isoformat(timespec="seconds")

    threading.Thread(target=work, daemon=True).start()
    return job


# ----------------------------------------------------------------------------- flux temps réel
def _stop_stream():
    if _stream["stop"] is not None:
        _stream["stop"].set()
    q = _stream["query"]
    if q is not None and q.isActive:
        q.stop()
    _stream.update(query=None, thread=None, stop=None)


@app.post("/stream/start")
def stream_start(delay: float = Query(3.0, ge=0, le=30)):
    sp = spark()
    if not config.LONG_CSV.exists():
        raise HTTPException(400, "Collecte manquante : lancez l'étape 'collect'.")
    _stop_stream()
    reset_streaming_state()
    stop = threading.Event()
    _stream["query"] = s3_streaming.start_stream(sp, once=False, trigger_seconds=1)
    t = threading.Thread(target=s2_simulate_stream.simulate,
                         kwargs=dict(delay=delay, reset=False, stop_event=stop), daemon=True)
    t.start()
    _stream.update(thread=t, stop=stop, started=datetime.now().isoformat(timespec="seconds"))
    return {"statut": "démarré", "delai_entre_lots": delay}


@app.post("/stream/stop")
def stream_stop():
    _stop_stream()
    return {"statut": "arrêté"}


@app.get("/stream/status")
def stream_status():
    q, t = _stream["query"], _stream["thread"]
    files = len(list(config.STREAM_IN.glob("*.csv"))) if config.STREAM_IN.exists() else 0
    kpi = []
    try:
        kpi = json.loads(config.STREAM_KPI_JSON.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001  (fichier absent avant le premier lot)
        pass
    return {"actif": bool(q and q.isActive), "simulateur_actif": bool(t and t.is_alive()),
            "fichiers_deposes": files, "annees_traitees": len(kpi), "kpi": kpi,
            "demarre": _stream["started"]}


# ----------------------------------------------------------------------------- résultats
@app.get("/kpi")
def kpi():
    return rows(table("kpi_annee").orderBy("annee"))


@app.get("/concentration")
def concentration():
    return rows(table("concentration").orderBy("annee"))


@app.get("/qualite")
def qualite():
    return rows(table("qualite"))


@app.get("/markets")
def markets():
    return [r["nationalite"] for r in rows(table("profils").select("nationalite").orderBy("nationalite"))]


@app.get("/markets/top")
def markets_top(annee: Optional[int] = None, n: int = Query(10, ge=1, le=50)):
    t = table("serie_marches")
    if annee is None:
        annee = t.agg(F.max("annee")).first()[0]
    return rows(t.filter(F.col("annee") == annee).orderBy(F.desc("arrivees")).limit(n))


@app.get("/series/{nom}")
def series(nom: str):
    table("serie_marches")
    df = spark().sql("SELECT nationalite, annee, arrivees, croissance, part_marche FROM serie_marches "
                     "WHERE nationalite = :nom ORDER BY annee", args={"nom": nom})
    return rows(df)


@app.get("/clusters")
def clusters():
    return rows(table("ml_clusters"))


@app.get("/clusters/summary")
def clusters_summary():
    return rows(table("ml_cluster_summary"))


@app.get("/clusters/search")
def clusters_search():
    return rows(table("ml_cluster_search").orderBy("k"))


@app.get("/ml/summary")
def ml_summary():
    return {r["cle"]: r["valeur"] for r in rows(table("ml_summary"))}


@app.get("/ml/metrics")
def ml_metrics():
    return rows(table("ml_regression_metrics"))


@app.get("/ml/predictions")
def ml_predictions(jeu: str = "test"):
    return rows(table("ml_predictions").filter(F.col("jeu") == jeu))


@app.get("/ml/forecast")
def ml_forecast():
    return rows(table("ml_forecast").orderBy(F.desc("prevision")))


@app.get("/ml/importance")
def ml_importance():
    return rows(table("ml_importance").orderBy(F.desc("importance")))


# ----------------------------------------------------------------------------- console SQL
_FORBIDDEN = re.compile(r"\b(insert|update|delete|drop|create|alter|truncate|merge|grant|revoke|set|use|"
                        r"call|copy|load|export|refresh|cache|uncache|add|remove|vacuum|optimize)\b", re.I)
_FILE_READ = re.compile(r"\b(parquet|csv|json|text|orc|delta|binaryfile)\s*\.\s*`", re.I)


@app.post("/sql")
def sql(payload: dict = Body(...)):
    q = (payload.get("query") or "").strip().rstrip(";")
    if (not re.match(r"^(select|with)\b", q, re.I) or ";" in q
            or _FORBIDDEN.search(q) or _FILE_READ.search(q)):
        raise HTTPException(400, "Seules les requêtes SELECT sur les tables du projet sont autorisées.")
    spark()
    try:
        df = spark().sql(q)
        return {"colonnes": df.columns, "lignes": rows(df, limit=500)}
    except Exception as e:  # noqa: BLE001
        raise HTTPException(400, str(e).splitlines()[0])
