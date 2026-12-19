# Rapport : marchés émetteurs du tourisme marocain

*Groupe : [noms] · Encadrants : Pr. Boubker Sbihi et Pr. Ghizlane Bouahouat · Date : [décembre 2026]*

> Les passages entre crochets sont à compléter avec **vos résultats réels** après exécution sur le vrai fichier.

## 1. Contexte et problématique
Le tourisme est une source majeure de devises pour le Maroc. Dépendre de quelques marchés émetteurs expose le secteur
aux chocs (crise sanitaire, conjoncture). **Problématique** : comment regrouper les marchés selon leur dynamique,
prévoir leurs arrivées et mesurer la dépendance, afin d'orienter la promotion touristique ?
**Utilité décisionnelle** : prioriser les marchés à développer, protéger les marchés fragiles, diversifier.

## 2. Données
- Jeu : *Evolution par nationalité des arrivées des touristes aux postes frontières 2012-2020*.
- Source : data.gov.ma, Ministère du Tourisme. Licence ODbL. Lien de la fiche : **[à compléter]**.
- Structure : tableau large (une ligne par nationalité, une colonne par année). [Nombre de nationalités, unité, lignes Total/Autres.]
- Particularité : l'année 2020 correspond au choc de la crise sanitaire.

## 3. Architecture
Schéma du README : collecte → flux simulé → Structured Streaming (bronze) → Spark SQL (gold) → MLlib → API FastAPI → interface Streamlit.
Choix techniques : Parquet pour les zones bronze/gold ; `foreachBatch` pour écrire le lot et recalculer les KPI ;
SparkSession unique dans l'API pour que tous les calculs affichés viennent de Spark.

## 4. Collecte
Conversion du fichier large en format long (nationalité, année, arrivées) : détection automatique de l'en-tête et de la colonne de libellés, nettoyage des nombres (espaces, virgules), suppression des notes de bas de tableau.

## 5. Traitement en temps réel
Flux simulé : un fichier par année, déposé à intervalle régulier. Structured Streaming (`readStream`, `maxFilesPerTrigger=1`) : un fichier = un micro-lot ; ajout à bronze avec numéro de lot et horodatage ; recalcul des KPI. Capture d'écran de l'onglet « Pipeline et flux » : **[à insérer]**.

## 6. Prétraitement Spark SQL
Nettoyage : espaces, valeurs manquantes ou négatives, doublons (on garde le plus récent), nom de marché unifié, exclusion des lignes Total/Autres.
Requêtes et agrégations : retards N-1/N-2 par jointure, croissance annuelle, part de marché, profils par marché (moyenne, volatilité, pente, TCAM, réaction au choc), KPI annuels, top 10 par année, part du top 5 et indice HHI.
Qualité des données (table `qualite`) : **[chiffres]**.

## 7. Machine learning (Spark MLlib)
**Segmentation (K-Means).** Variables : log de la taille moyenne, croissance annuelle moyenne avant le choc, volatilité, tendance relative, variation lors du choc ; standardisation ; k choisi par silhouette (k ≥ 3). Résultat : k = **[k]**, silhouette = **[valeur]**.
**Prévision (régression).** Cible : log des arrivées de l'année N. Variables : arrivées N-1 et N-2, croissance N-1, part de marché N-1. Séparation temporelle : apprentissage avant 2019, test en 2019, test de résistance en 2020. Modèles : Ridge, Random Forest, GBT ; référence naïve (valeur N-1). Critères : RMSE, MAE, R², WAPE.
| Modèle | Jeu | RMSE | MAE | R² | WAPE |
|---|---|---|---|---|---|
| [à remplir depuis `ml_regression_metrics`] | | | | | |

## 8. Application
API FastAPI (endpoints `/kpi`, `/markets/top`, `/clusters`, `/ml/metrics`, `/ml/forecast`, `/sql`, `/stream/*`) ; interface Streamlit à six onglets. Captures : **[à insérer]**.

## 9. Résultats et interprétation
- **Évolution globale** : [croissance 2012-2019, année record, recul en 2020].
- **Concentration** : [part du top 5 et HHI, tendance].
- **Segments** : [pour chaque segment : marchés, profil, recommandation d'action].
- **Prévision** : [le meilleur modèle bat-il la référence naïve ? WAPE ? que montre le test de résistance ?].
- **Recommandations** : [3 actions concrètes liées aux résultats].

## 10. Limites et perspectives
Peu de points par série (données annuelles) ; choc 2020 non prévisible ; données agrégées sans variables explicatives (prix, capacité aérienne, événements) ; orthographes de nationalités à harmoniser. Perspectives : données mensuelles, variables externes, modèles de séries temporelles, déploiement sur Databricks.

## 11. Databricks (bonus)
[Décrire l'exécution du notebook sur Databricks et joindre des captures.]

## 12. Conclusion
[3 à 4 phrases.]
