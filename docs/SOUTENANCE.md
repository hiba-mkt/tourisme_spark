# Plan de soutenance (≈ 12 minutes + questions)

## Diapositives
1. Titre, équipe, problématique en une phrase.
2. Contexte et intérêt décisionnel.
3. Données : fiche data.gov.ma, structure, particularités (choc 2020).
4. Architecture du pipeline (schéma).
5. Streaming : flux simulé, micro-lots, bronze.
6. Spark SQL : nettoyage, requêtes clés, qualité des données.
7. Segmentation K-Means : choix de k, segments.
8. Prévision : protocole temporel, comparaison à la référence naïve, test de résistance.
9. Application : architecture API + interface.
10. Démonstration en direct.
11. Résultats et recommandations.
12. Limites, perspectives, Databricks (bonus).

## Script de démonstration (≈ 4 min)
1. Montrer le fichier brut dans `data/raw/`.
2. Lancer l'API puis l'interface ; vérifier « Spark actif » dans la barre latérale.
3. Onglet *Pipeline et flux* : régler 2 s, « Démarrer le flux » ; commenter l'arrivée des années.
4. Lancer « Prétraiter + entraîner ».
5. Onglets *Vue d'ensemble*, *Marchés*, *Segmentation*, *Prévision* : une conclusion par onglet.
6. Onglet *Requêtes SQL* : exécuter une requête sur `serie_marches`.
7. Plan B si la démo échoue : captures d'écran et notebook déjà exécuté.

## Questions probables
- **Pourquoi Structured Streaming si les données sont annuelles ?** Flux simulé accepté par l'énoncé ; le même code traite un vrai flux sans modification.
- **Pourquoi une séparation temporelle ?** Un découpage aléatoire ferait fuiter le futur dans l'apprentissage.
- **Pourquoi comparer à la référence naïve ?** Sur des séries annuelles, répéter N-1 est dur à battre : c'est le critère d'utilité du modèle.
- **Pourquoi exclure 2020 des profils ?** Le choc masquerait la dynamique normale ; il est mesuré à part (variable « choc »).
- **Pourquoi la silhouette et k ≥ 3 ?** Critère objectif de séparation ; k = 2 sépare souvent seulement les gros marchés des petits.
- **Limites du modèle ?** Peu de données, choc imprévisible, pas de variables externes.
- **Que ferait-on avec plus de données ?** Données mensuelles, séries temporelles saisonnières, variables explicatives.
