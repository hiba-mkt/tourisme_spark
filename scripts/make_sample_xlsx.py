"""Génère un fichier Excel FACTICE imitant la structure du jeu de données (tableau « large »).

UNIQUEMENT pour tester le pipeline avant d'avoir téléchargé le vrai fichier.
Ne jamais utiliser ces chiffres dans le rapport ou la soutenance.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402

rng = np.random.default_rng(42)
years = list(range(2012, 2021))
markets = ["France", "Espagne", "Royaume-Uni", "Allemagne", "Pays-Bas", "Italie", "Belgique",
           "Etats-Unis", "Algérie", "Suède", "Portugal", "Canada", "Suisse", "Chine", "Pologne",
           "Brésil", "Arabie Saoudite", "Israël", "Japon", "Irlande", "Danemark", "Russie",
           "Tunisie", "Mauritanie", "Turquie", "Corée du Sud"]

rows = []
for m in markets:
    base = float(rng.lognormal(mean=11, sigma=1.1))
    growth = float(rng.normal(0.04, 0.08))
    vals = []
    for y in years:
        v = base * (1 + growth) ** (y - 2012) * float(rng.normal(1, 0.05))
        if y == 2020:
            v *= float(rng.uniform(0.15, 0.35))
        vals.append(int(v))
    rows.append([m] + vals)

totals = [int(sum(r[1 + i] for r in rows)) for i in range(len(years))]
table = [["Evolution par nationalité des arrivées des touristes (FACTICE)"] + [None] * len(years),
         [None] * (len(years) + 1),
         ["Nationalité"] + years,
         *rows,
         ["Autres pays"] + [int(t * 0.05) for t in totals],
         ["Total"] + totals,
         [None] * (len(years) + 1),
         ["Source : données factices de test"] + [None] * len(years)]

config.RAW.mkdir(parents=True, exist_ok=True)
out = config.RAW / "FACTICE_arrivees_nationalite.xlsx"
pd.DataFrame(table).to_excel(out, header=False, index=False)
print("Fichier factice créé :", out)
