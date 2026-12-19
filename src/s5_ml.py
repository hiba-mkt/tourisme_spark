"""Étape 5 – Machine learning avec Spark MLlib.

A. Segmentation des marchés émetteurs : K-Means (k choisi par le coefficient de silhouette).
B. Prévision des arrivées par marché : régression (Ridge, Random Forest, GBT) comparée à une
   référence naïve (« même valeur que l'an dernier »), avec séparation temporelle :
   apprentissage < TEST_YEAR, test = TEST_YEAR, « test de résistance » = années suivantes (choc).
"""
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, RegressionEvaluator
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

import config
from src.common import gold

CLUSTER_FEATURES = ["log_moyenne", "cagr_pre", "volatilite", "tendance_rel", "choc"]
REG_FEATURES = ["log_lag1", "log_lag2", "croissance_lag1", "part_lag1"]


def _clip(col, lo, hi):
    return F.least(F.greatest(F.col(col), F.lit(float(lo))), F.lit(float(hi)))


def _save(df, name):
    df.write.mode("overwrite").parquet(gold(name))


# --------------------------------------------------------------------------- A. Clustering
def _name_clusters(s):
    names, rest = {}, [int(c) for c in s["cluster"]]
    for col, asc, name in [("moyenne_pre", False, "Marchés majeurs"),
                           ("cagr_pre", False, "Marchés en forte croissance"),
                           ("volatilite", False, "Marchés intermédiaires volatils")]:
        if not rest:
            break
        sub = s[s["cluster"].isin(rest)].sort_values(col, ascending=asc)
        c = int(sub.iloc[0]["cluster"])
        names[c] = name
        rest.remove(c)
    for c in rest:
        names[c] = "Marchés établis à croissance régulière" + (f" {c}" if len(rest) > 1 else "")
    return names


def run_clustering(spark):
    df = (spark.read.parquet(gold("profils"))
          .withColumn("log_moyenne", F.log1p("moyenne_pre"))
          .withColumn("cagr_pre", _clip("cagr_pre", -1, 3))
          .withColumn("volatilite", _clip("volatilite", 0, 3))
          .withColumn("tendance_rel", _clip("tendance_rel", -1, 1))
          .na.fill(0.0, CLUSTER_FEATURES))
    n = df.count()
    kmax = min(4, n - 1)          # peu de marchés : on limite k
    if kmax < 2:
        raise ValueError("Pas assez de marchés pour un clustering.")

    prep = Pipeline(stages=[
        VectorAssembler(inputCols=CLUSTER_FEATURES, outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
    ]).fit(df)
    X = prep.transform(df).cache()

    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="prediction",
                                    metricName="silhouette", distanceMeasure="squaredEuclidean")
    search = []
    for k in range(2, kmax + 1):
        m = KMeans(k=k, seed=config.RANDOM_SEED, featuresCol="features", maxIter=50).fit(X)
        search.append((k, float(evaluator.evaluate(m.transform(X))), float(m.summary.trainingCost)))
    candidates = [r for r in search if r[0] >= 3] or search     # k>=3 : segmentation lisible
    best_k, best_sil, _ = max(candidates, key=lambda r: r[1])
    _save(spark.createDataFrame(search, ["k", "silhouette", "inertie"]), "ml_cluster_search")

    model = KMeans(k=best_k, seed=config.RANDOM_SEED, featuresCol="features", maxIter=50).fit(X)
    out = model.transform(X).withColumnRenamed("prediction", "cluster")
    pca = PCA(k=2, inputCol="features", outputCol="pca").fit(out)
    out = (pca.transform(out).withColumn("arr", vector_to_array("pca"))
           .withColumn("pc1", F.col("arr")[0]).withColumn("pc2", F.col("arr")[1]))

    summary = out.groupBy("cluster").agg(
        F.count("*").alias("n_marches"),
        F.avg("moyenne_pre").alias("moyenne_pre"), F.avg("cagr_pre").alias("cagr_pre"),
        F.avg("volatilite").alias("volatilite"), F.avg("tendance_rel").alias("tendance_rel"),
        F.avg("choc").alias("choc"), F.avg("part_moyenne").alias("part_moyenne"))
    names = _name_clusters(summary.toPandas())
    mapping = spark.createDataFrame(list(names.items()), ["cluster", "segment"])

    clusters = (out.join(mapping, "cluster")
                .select("nationalite", "cluster", "segment", "moyenne_pre", "part_moyenne",
                        "cagr_pre", "volatilite", "tendance_rel", "choc", "pc1", "pc2"))
    _save(clusters, "ml_clusters")
    _save(summary.join(mapping, "cluster").orderBy("cluster"), "ml_cluster_summary")
    print(f"[ml] K-Means : k={best_k}, silhouette={best_sil:.3f}")
    return best_k, best_sil


# --------------------------------------------------------------------------- B. Régression
def _features(df):
    return (df.withColumn("log_lag1", F.log1p("lag1"))
            .withColumn("log_lag2", F.log1p(F.coalesce("lag2", "lag1")))
            .withColumn("croissance_lag1", _clip_expr(F.coalesce("croissance_lag1", F.lit(0.0))))
            .withColumn("part_lag1", F.coalesce("part_lag1", F.lit(0.0))))


def _clip_expr(c):
    return F.least(F.greatest(c, F.lit(-1.0)), F.lit(3.0))


def _metrics(pred_df, pcol="pred"):
    def ev(metric):
        return float(RegressionEvaluator(labelCol="arrivees", predictionCol=pcol,
                                         metricName=metric).evaluate(pred_df))
    wape = pred_df.agg(F.sum(F.abs(F.col(pcol) - F.col("arrivees"))) / F.sum("arrivees")).first()[0]
    return {"rmse": ev("rmse"), "mae": ev("mae"), "r2": ev("r2"),
            "wape": float(wape), "n": int(pred_df.count())}


def run_regression(spark):
    feat = spark.read.parquet(gold("serie_marches"))
    y_max = feat.agg(F.max("annee")).first()[0]
    data = (_features(feat.filter(F.col("lag1").isNotNull()))
            .withColumn("label", F.log1p("arrivees")).cache())
    train = data.filter(F.col("annee") < config.TEST_YEAR)
    test = data.filter(F.col("annee") == config.TEST_YEAR)
    stress = data.filter(F.col("annee") > config.TEST_YEAR)
    if test.limit(1).count() == 0 or train.limit(1).count() == 0:
        raise ValueError(f"Séparation impossible : vérifier TEST_YEAR={config.TEST_YEAR} dans config.py")

    assembler = VectorAssembler(inputCols=REG_FEATURES, outputCol="vec")
    scaler = StandardScaler(inputCol="vec", outputCol="scaled", withMean=True, withStd=True)
    seed = config.RANDOM_SEED
    learners = {
        "Régression linéaire (Ridge)": LinearRegression(featuresCol="scaled", labelCol="label",
                                                        regParam=0.1, elasticNetParam=0.0),
        "Random Forest": RandomForestRegressor(featuresCol="scaled", labelCol="label",
                                               numTrees=100, maxDepth=5, seed=seed),
        "Gradient Boosted Trees": GBTRegressor(featuresCol="scaled", labelCol="label",
                                               maxIter=60, maxDepth=4, seed=seed),
    }
    sets = [("test", test)] + ([("stress", stress)] if stress.limit(1).count() else [])

    rows, fitted = [], {}
    for jeu, d in sets:                                   # référence naïve : valeur de l'an dernier
        rows.append(("Référence naïve (valeur N-1)", jeu,
                     *_metrics(d.withColumn("pred", F.col("lag1"))).values()))
    for name, learner in learners.items():
        model = Pipeline(stages=[assembler, scaler, learner]).fit(train)
        fitted[name] = model
        for jeu, d in sets:
            p = model.transform(d).withColumn("pred", F.greatest(F.expm1("prediction"), F.lit(0.0)))
            rows.append((name, jeu, *_metrics(p).values()))
    cols = ["modele", "jeu", "rmse", "mae", "r2", "wape", "n"]
    _save(spark.createDataFrame(rows, cols), "ml_regression_metrics")

    test_rows = [r for r in rows if r[1] == "test" and r[0] in learners]
    best = min(test_rows, key=lambda r: r[2])[0]          # plus petit RMSE sur le jeu de test
    best_model = fitted[best]

    # prédictions (train = apprentissage, test, stress) du meilleur modèle
    pred = (best_model.transform(data)
            .withColumn("prevision", F.greatest(F.expm1("prediction"), F.lit(0.0)))
            .withColumn("jeu", F.when(F.col("annee") < config.TEST_YEAR, "train")
                        .when(F.col("annee") == config.TEST_YEAR, "test").otherwise("stress"))
            .select("nationalite", "annee", "jeu", "arrivees", "prevision",
                    F.col("lag1").alias("reference_naive")))
    _save(pred, "ml_predictions")

    last = best_model.stages[-1]                          # importance des variables
    vals = (last.featureImportances.toArray() if hasattr(last, "featureImportances")
            else abs(last.coefficients.toArray()))
    _save(spark.createDataFrame([(f, float(v)) for f, v in zip(REG_FEATURES, vals)],
                                ["variable", "importance"]), "ml_importance")

    # Projection : scénarios de reprise explicites. Un modèle appris sans choc ne peut pas en prévoir
    # la sortie ; chaque marché regagne une part de l'écart entre son niveau de l'année du choc
    # et celui de l'année précédente (hypothèses de travail, pas une prévision statistique).
    dernier = feat.filter(F.col("annee") == y_max).select("nationalite", F.col("arrivees").alias("derniere_valeur"))
    ref = feat.filter(F.col("annee") == config.SHOCK_YEAR - 1).select(
        "nationalite", F.col("arrivees").alias("niveau_reference"))
    scen = spark.createDataFrame([("prudent", 0.25), ("central", 0.50), ("optimiste", 0.75)],
                                 ["scenario", "taux_reprise"])
    forecast = (dernier.join(ref, "nationalite").crossJoin(scen)
                .withColumn("annee", F.lit(int(y_max) + 1))
                .withColumn("prevision", F.col("derniere_valeur")
                            + F.col("taux_reprise") * (F.col("niveau_reference") - F.col("derniere_valeur"))))
    _save(forecast, "ml_forecast")
    print(f"[ml] Régression : meilleur modèle = {best}")
    return best


def run(spark):
    k, sil = run_clustering(spark)
    best = run_regression(spark)
    _save(spark.createDataFrame([("k_retenu", str(k)), ("silhouette", f"{sil:.4f}"),
                                 ("meilleur_modele", best), ("annee_test", str(config.TEST_YEAR)),
                                 ("annee_choc", str(config.SHOCK_YEAR))], ["cle", "valeur"]),
          "ml_summary")


if __name__ == "__main__":
    from src.common import get_spark
    run(get_spark("tourisme-ml"))
