# Marchés émetteurs du tourisme marocain : pipeline Apache Spark

Mini-projet « Processus décisionnel Big Data » (5e année IA et Data, EMSI).

**Jeu de données** : *Evolution par nationalité des arrivées des touristes aux postes frontières 2012-2020*,
data.gov.ma, Ministère du Tourisme, licence ODbL. **Lien de la fiche : à compléter dans `config.py` et le rapport.**

**Problématique** : regrouper les marchés émetteurs selon leur dynamique, prévoir leurs arrivées et mesurer
la dépendance envers quelques marchés, pour orienter la promotion touristique.

## Architecture

```
data.gov.ma (XLSX) -> s1_collect -> CSV long
                                      |
                  s2_simulate_stream (1 fichier/année dans data/stream_in)
                                      |
        s3_streaming (Structured Streaming, foreachBatch) -> bronze (Parquet) + stream_kpi
                                      |
                    s4_preprocess (Spark SQL) -> gold (serie_marches, profils, kpi_annee, ...)
                                      |
                  s5_ml (MLlib : K-Means, Ridge / RandomForest / GBT) -> ml_* (Parquet)
                                      |
                  api/main.py (FastAPI + SparkSession) -> app/streamlit_app.py
```

## Installation

Python 3.10+ et Java 17 (ou 11). Sous Windows, préférez WSL2 ou le `Dockerfile` fourni.

```bash
pip install -r requirements.txt
```

## Utilisation

1. **Données** : téléchargez le fichier XLSX depuis la fiche data.gov.ma, placez-le dans `data/raw/`
   (ou `python -m src.s1_collect --url <lien de téléchargement>`).
   Pour tester sans le vrai fichier : `python scripts/make_sample_xlsx.py` crée un fichier **factice**
   (ses chiffres ne doivent jamais figurer dans le rapport). Supprimez-le ensuite de `data/raw/`.
2. **Pipeline complet** : `python -m src.run_pipeline --delay 2`
3. **Backend** : `uvicorn api.main:app --port 8000`
4. **Interface** : `streamlit run app/streamlit_app.py`, puis ouvrez http://localhost:8501
   - onglet *Pipeline et flux* : « Démarrer le flux » rejoue l'arrivée des données année par année en direct ;
   - les autres onglets consultent les résultats calculés par Spark.
5. **Tests du lecteur de fichier** : `python -m pytest tests`

Étapes isolées : `python -m src.s1_collect`, `python -m src.s2_simulate_stream --delay 3`,
`python -m src.s3_streaming --once`, `python -m src.s4_preprocess`, `python -m src.s5_ml`.

## Paramètres (`config.py`)

`SHOCK_YEAR` (2020) : année du choc exclue du profil normal des marchés. `TEST_YEAR` (2019) : année de test de
la régression. `UNITE` : à vérifier dans le fichier source (personnes ou milliers).

## Bonus Databricks

1. Importez le dossier dans un Repo Databricks (ou téléversez les fichiers).
2. Créez un Volume et déposez le fichier XLSX dans `<volume>/data/raw/`.
3. Dans le notebook, fixez `PROJECT_DIR` sur le chemin du Volume (`/Volumes/<catalogue>/<schéma>/<volume>`).
4. Exécutez `notebooks/projet_tourisme_spark.ipynb` : `get_spark()` réutilise la session Databricks.
5. Le streaming par fichiers fonctionne sur un cluster classique ; en mode serverless, utilisez `once=True`.
L'API et Streamlit tournent en local ; pour la démonstration Databricks, montrez le notebook.

## Correspondance avec l'énoncé

| Exigence | Où |
|---|---|
| Dataset et problématique | README, `config.py`, `docs/RAPPORT.md` |
| Collecte et lien de la fiche | `src/s1_collect.py`, `config.py` |
| Traitement en temps réel | `src/s2_simulate_stream.py`, `src/s3_streaming.py` |
| Prétraitement Spark SQL | `src/s4_preprocess.py` |
| ML Spark MLlib | `src/s5_ml.py` |
| Application avec backend Spark | `api/main.py`, `app/streamlit_app.py` |
| Restitution | `docs/RAPPORT.md`, `docs/SOUTENANCE.md` |
| Notebook commenté et exécutable | `notebooks/projet_tourisme_spark.ipynb` |

## Limites connues

L'endpoint `/sql` est prévu pour une démo locale, ne l'exposez pas sur Internet. Relancer le flux
repart de zéro (`reset_streaming_state`). Les orthographes de nationalités qui diffèrent d'une année à
l'autre (accents, tirets) ne sont unifiées qu'à la casse et aux espaces près : vérifiez la liste des marchés.
