"""Étape 4 – Prétraitement avec Spark SQL.

bronze (Parquet)  ->  nettoyage  ->  tables « gold » :
  serie_marches  : une ligne par (marché, année) avec retards, croissance et parts de marché
  profils        : une ligne par marché (variables du clustering)
  kpi_annee      : total des arrivées, nombre de marchés, croissance annuelle
  top_marches    : les 10 premiers marchés de chaque année
  concentration  : part du top 5 et indice de Herfindahl-Hirschman (HHI) par année
  qualite        : compteurs de qualité des données (pour le rapport)
"""
from pathlib import Path

import config
from src.common import gold


def _save(df, name):
    df.write.mode("overwrite").parquet(gold(name))


def run(spark):
    if not Path(config.BRONZE).exists():
        raise FileNotFoundError("Zone bronze absente : lancez d'abord le streaming (s3) "
                                "ou python -m src.run_pipeline.")
    bronze = spark.read.parquet(str(config.BRONZE))
    bronze.createOrReplaceTempView("v_bronze")
    n_bronze = bronze.count()

    # 1. Nettoyage : espaces, valeurs manquantes/négatives, doublons (on garde le plus récent),
    #    nom de marché unifié (orthographe de l'année la plus récente).
    spark.sql(f"""
        SELECT FIRST_VALUE(nom) OVER (PARTITION BY cle ORDER BY annee DESC) AS nationalite,
               annee, arrivees
        FROM (
            SELECT TRIM(REGEXP_REPLACE(nationalite, '[ ]+', ' ')) AS nom,
                   LOWER(TRIM(REGEXP_REPLACE(nationalite, '[ ]+', ' '))) AS cle,
                   annee, arrivees,
                   ROW_NUMBER() OVER (PARTITION BY LOWER(TRIM(nationalite)), annee
                                      ORDER BY ingested_at DESC) AS rn
            FROM v_bronze
            WHERE nationalite IS NOT NULL AND TRIM(nationalite) <> ''
              AND annee IS NOT NULL AND arrivees IS NOT NULL AND arrivees >= 0
        ) t
        WHERE rn = 1
    """).createOrReplaceTempView("v_clean")

    # 2. Séparation marchés / lignes agrégées (Total, Autres...)
    spark.sql(f"""
        SELECT * FROM v_clean WHERE NOT (LOWER(nationalite) RLIKE '{config.RE_NON_MARCHE}')
    """).createOrReplaceTempView("v_marches")
    spark.sql(f"""
        SELECT s.annee, s.somme, s.n_marches,
               COALESCE(e.etrangers, s.somme) AS total,
               COALESCE(r.mre, 0)             AS mre
        FROM (SELECT annee, SUM(arrivees) AS somme, COUNT(*) AS n_marches
              FROM v_marches GROUP BY annee) s
        LEFT JOIN (SELECT annee, SUM(arrivees) AS etrangers FROM v_clean
                   WHERE LOWER(nationalite) RLIKE '{config.RE_ETRANGERS}' GROUP BY annee) e
               ON e.annee = s.annee
        LEFT JOIN (SELECT annee, SUM(arrivees) AS mre FROM v_clean
                   WHERE LOWER(nationalite) RLIKE '{config.RE_MRE}' GROUP BY annee) r
               ON r.annee = s.annee
    """).createOrReplaceTempView("v_tot")

    # 3. Série par marché : retards (jointures sur année-1 / année-2 pour gérer les trous),
    #    croissance annuelle, parts de marché.
    feat = spark.sql("""
        SELECT c.nationalite, c.annee, c.arrivees,
               p1.arrivees AS lag1, p2.arrivees AS lag2,
               CASE WHEN p1.arrivees > 0 THEN c.arrivees / p1.arrivees - 1 END AS croissance,
               CASE WHEN p2.arrivees > 0 THEN p1.arrivees / p2.arrivees - 1 END AS croissance_lag1,
               c.arrivees / t0.total AS part_marche,
               p1.arrivees / t1.total AS part_lag1
        FROM v_marches c
        LEFT JOIN v_marches p1 ON p1.nationalite = c.nationalite AND p1.annee = c.annee - 1
        LEFT JOIN v_marches p2 ON p2.nationalite = c.nationalite AND p2.annee = c.annee - 2
        LEFT JOIN v_tot t0 ON t0.annee = c.annee
        LEFT JOIN v_tot t1 ON t1.annee = c.annee - 1
    """)
    feat.createOrReplaceTempView("v_feat")
    _save(feat, "serie_marches")

    y_min, y_max = spark.sql("SELECT MIN(annee), MAX(annee) FROM v_marches").first()
    y_shock = config.SHOCK_YEAR
    y_pre = y_shock - 1 if y_shock <= y_max else y_max
    if y_pre <= y_min:
        raise ValueError("Période trop courte pour construire les profils.")

    # 4. Profils des marchés avant le choc (entrée du clustering)
    profils = spark.sql(f"""
        SELECT nationalite, n_annees, moyenne_pre, part_moyenne,
               COALESCE(volatilite, 0) AS volatilite,
               COALESCE(pente / NULLIF(moyenne_pre, 0), 0) AS tendance_rel,
               CASE WHEN v_debut > 0 AND v_pre > 0
                    THEN POW(v_pre / v_debut, 1.0 / ({y_pre} - {y_min})) - 1 ELSE 0 END AS cagr_pre,
               CASE WHEN v_pre > 0 AND v_choc IS NOT NULL
                    THEN v_choc / v_pre - 1 ELSE 0 END AS choc
        FROM (
            SELECT nationalite,
                   COUNT(CASE WHEN annee <= {y_pre} THEN 1 END)           AS n_annees,
                   AVG(CASE WHEN annee <= {y_pre} THEN arrivees END)      AS moyenne_pre,
                   AVG(CASE WHEN annee <= {y_pre} THEN part_marche END)   AS part_moyenne,
                   STDDEV_POP(CASE WHEN annee <= {y_pre} THEN croissance END) AS volatilite,
                   COVAR_POP(CAST(annee AS DOUBLE),
                             CASE WHEN annee <= {y_pre} THEN arrivees END)
                     / NULLIF(VAR_POP(CASE WHEN annee <= {y_pre}
                                           THEN CAST(annee AS DOUBLE) END), 0) AS pente,
                   MAX(CASE WHEN annee = {y_min}   THEN arrivees END) AS v_debut,
                   MAX(CASE WHEN annee = {y_pre}   THEN arrivees END) AS v_pre,
                   MAX(CASE WHEN annee = {y_shock} THEN arrivees END) AS v_choc
            FROM v_feat
            GROUP BY nationalite
        ) p
        WHERE n_annees >= 4 AND moyenne_pre > 0
    """)
    _save(profils, "profils")

    # 5. Agrégations pour le tableau de bord
    _save(spark.sql("""
        SELECT annee, total + mre AS total_arrivees, total AS etrangers, mre,
               mre / (total + mre) AS part_mre,
               (total - somme) / total AS part_non_ventilee,
               n_marches,
               (total + mre) / LAG(total + mre) OVER (ORDER BY annee) - 1 AS croissance,
               total / LAG(total) OVER (ORDER BY annee) - 1 AS croissance_etrangers,
               CASE WHEN mre > 0 THEN mre / LAG(mre) OVER (ORDER BY annee) - 1 END AS croissance_mre
        FROM v_tot ORDER BY annee
    """), "kpi_annee")
    _save(spark.sql("""
        SELECT * FROM (
            SELECT nationalite, annee, arrivees, part_marche,
                   RANK() OVER (PARTITION BY annee ORDER BY arrivees DESC) AS rang
            FROM v_feat) r
        WHERE rang <= 10 ORDER BY annee, rang
    """), "top_marches")
    _save(spark.sql("""
        SELECT annee,
               SUM(CASE WHEN rang <= 5 THEN part_marche ELSE 0 END) AS part_top5,
               SUM(part_marche * part_marche) AS hhi
        FROM (SELECT annee, part_marche,
                     RANK() OVER (PARTITION BY annee ORDER BY arrivees DESC) AS rang
              FROM v_feat) r
        GROUP BY annee ORDER BY annee
    """), "concentration")

    # 6. Qualité des données
    n_clean = spark.table("v_clean").count()
    n_marches = spark.table("v_marches").count()
    rows = [("lignes_ingerees", float(n_bronze)),
            ("lignes_apres_nettoyage", float(n_clean)),
            ("lignes_rejetees_ou_doublons", float(n_bronze - n_clean)),
            ("lignes_agregats_exclues", float(n_clean - n_marches)),
            ("nombre_marches", float(spark.sql("SELECT COUNT(DISTINCT nationalite) FROM v_marches").first()[0])),
            ("annee_min", float(y_min)), ("annee_max", float(y_max)),
            ("marches_profiles", float(profils.count()))]
    _save(spark.createDataFrame(rows, ["indicateur", "valeur"]), "qualite")
    print(f"[sql] gold écrit : {n_marches} lignes marché-année, années {y_min}-{y_max}")


if __name__ == "__main__":
    from src.common import get_spark
    run(get_spark("tourisme-preprocess"))
