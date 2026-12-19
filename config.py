"""Configuration centrale du projet (chemins, métadonnées du jeu de données, paramètres)."""
import os
from pathlib import Path

# Sur Databricks, définir PROJECT_DIR vers un Volume, ex. /Volumes/main/default/tourisme
PROJECT_DIR = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent))

DATA = PROJECT_DIR / "data"
RAW = DATA / "raw"                       # fichier téléchargé depuis data.gov.ma
LONG_CSV = DATA / "processed" / "arrivees_long.csv"
STREAM_IN = DATA / "stream_in"           # dossier surveillé par Structured Streaming
TMP = DATA / "_tmp"
CHECKPOINT = DATA / "checkpoint"
BRONZE = DATA / "bronze" / "arrivees"    # données brutes ingérées (Parquet)
GOLD = DATA / "gold"                     # tables prêtes pour le ML et l'application
STREAM_KPI = GOLD / "stream_kpi"         # (ancien format Parquet, plus utilisé)
STREAM_KPI_JSON = DATA / "stream_kpi.json"   # KPI recalculés à chaque micro-lot

# ---- Métadonnées à reporter dans le rapport -------------------------------
DATASET_TITRE = "Evolution par nationalité des arrivées des touristes aux postes frontières 2012-2020"
DATASET_PRODUCTEUR = "Ministère du Tourisme, de l'Artisanat et de l'Economie Sociale et Solidaire"
DATASET_FICHE_URL = "https://data.gov.ma/data/dataset/evolution-par-nationalite-des-arrivees-des-touristes-aux-postes-frontieres-2012-2020"
DATASET_LICENCE = "ODbL (Open Data Commons Open Database License)"
UNITE = "personnes (arrivées aux postes frontières)"

# ---- Paramètres d'analyse ---------------------------------------------------
SHOCK_YEAR = 2020      # année du choc (Covid-19) : exclue du profil « normal » des marchés
TEST_YEAR = 2019       # dernière année « normale » : jeu de test de la régression
RANDOM_SEED = 42

# Lignes agrégées du fichier source (comparaison en minuscules)
RE_ETRANGERS = r"^(total|ensemble|touristes? [eé]trangers?)"
RE_MRE = r"^(mre|marocains? r[eé]sidant)"
RE_NON_MARCHE = r"^(total|ensemble|autres?|reste|divers|touristes? [eé]trangers?|mre|marocains? r[eé]sidant)"
