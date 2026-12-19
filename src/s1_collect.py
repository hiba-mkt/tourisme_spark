"""Étape 1 – Collecte.

Lit le fichier Excel de data.gov.ma (format « large » : une colonne par année) et le convertit
en CSV « long » : nationalite, annee, arrivees. Le lecteur détecte lui-même la ligne d'en-tête
(la première ligne contenant au moins 3 années) et la colonne des libellés, ce qui le rend
robuste aux titres, cellules fusionnées et notes de bas de tableau.

Usage :
    python -m src.s1_collect --file data/raw/mon_fichier.xlsx
    python -m src.s1_collect --url  https://data.gov.ma/.../fichier.xlsx
    python -m src.s1_collect            # prend le premier fichier de data/raw
"""
import argparse
import re
import urllib.request
from pathlib import Path

import pandas as pd

import config
from src.common import ensure_dirs

_YEAR = re.compile(r"^((?:19|20)\d{2})\D*$")


def _as_year(v):
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    m = _YEAR.match(str(v).strip())
    return int(m.group(1)) if m else None


def _raw_frames(path):
    p = Path(path)
    if p.suffix.lower() in (".csv", ".txt"):
        return [pd.read_csv(p, header=None, dtype=object, sep=None, engine="python",
                            encoding="utf-8-sig")]
    xls = pd.ExcelFile(p)
    return [xls.parse(s, header=None, dtype=object) for s in xls.sheet_names]


def _find_header(raw):
    for i in range(min(len(raw), 40)):
        years = {}
        for j, v in enumerate(raw.iloc[i]):
            y = _as_year(v)
            if y is not None:
                years[j] = y
        if len(years) >= 3:
            return i, years
    return None, None


def _label_col(raw, hdr, years):
    body = raw.iloc[hdr + 1:]
    best, best_score = None, -1
    for j in range(raw.shape[1]):
        if j in years:
            continue
        s = body[j].dropna().astype(str).str.strip()
        score = int((~s.str.match(r"^[\d\s.,\-+%]*$")).sum())
        if score > best_score:
            best, best_score = j, score
    return best


def _to_num(s):
    s = (s.astype(str).str.replace("\u00a0", "", regex=False)
         .str.replace(" ", "", regex=False).str.replace(",", ".", regex=False))
    return pd.to_numeric(s, errors="coerce")


def parse_wide(path) -> pd.DataFrame:
    """Convertit le fichier large en DataFrame long (nationalite, annee, arrivees)."""
    parts = []
    for raw in _raw_frames(path):
        hdr, years = _find_header(raw)
        if hdr is None:
            continue
        lab = _label_col(raw, hdr, years)
        if lab is None:
            continue
        cols, seen = [], set()
        for j, y in years.items():          # une seule colonne par année (la première)
            if y not in seen:
                seen.add(y)
                cols.append((j, y))
        body = raw.iloc[hdr + 1:, [lab] + [j for j, _ in cols]].copy()
        body.columns = ["nationalite"] + [y for _, y in cols]

        kept, started = [], False           # on s'arrête au premier trou après les données
        for _, row in body.iterrows():
            empty = row.isna().all()
            if empty and started:
                break
            if not empty:
                started = True
                kept.append(row)
        if not kept:
            continue
        body = pd.DataFrame(kept).reset_index(drop=True)
        body = body[body["nationalite"].notna()]
        label = (body["nationalite"].astype(str).str.replace("\u00a0", " ", regex=False)
                 .str.replace(r"\s+", " ", regex=True).str.strip())
        body = body.assign(nationalite=label)
        body = body[(body["nationalite"] != "")
                    & ~body["nationalite"].str.lower().str.match(r"^(source|note|\(|\*)")]
        long = body.melt(id_vars="nationalite", var_name="annee", value_name="arrivees")
        long["arrivees"] = _to_num(long["arrivees"])
        long = long.dropna(subset=["arrivees"])
        long["annee"] = long["annee"].astype(int)
        parts.append(long)

    if not parts:
        raise ValueError("Aucun tableau reconnu : vérifier que le fichier contient une ligne "
                         "d'en-tête avec des années (ex. 2012, 2013, ...) et une colonne de libellés.")
    out = (pd.concat(parts)
           .drop_duplicates(["nationalite", "annee"], keep="first")
           .sort_values(["annee", "nationalite"]).reset_index(drop=True))
    return out[["nationalite", "annee", "arrivees"]]


def run(file=None, url=None) -> pd.DataFrame:
    ensure_dirs()
    if url:
        dest = config.RAW / "arrivees_nationalite.xlsx"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=60) as r, open(dest, "wb") as f:
            f.write(r.read())
        src = dest
    elif file:
        src = Path(file)
    else:
        cands = sorted(p for p in config.RAW.glob("*")
                       if p.suffix.lower() in (".xlsx", ".xls", ".csv"))
        if not cands:
            raise FileNotFoundError(f"Aucun fichier dans {config.RAW}. Téléchargez le jeu de données "
                                    "depuis data.gov.ma ou utilisez --url / --file.")
        src = cands[0]
    if "FACTICE" in src.name.upper():
        print("ATTENTION : fichier factice de test, ne pas l'utiliser pour le rapport.")
    df = parse_wide(src)
    config.LONG_CSV.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(config.LONG_CSV, index=False, encoding="utf-8")
    print(f"Source : {src.name}")
    print(f"{len(df)} lignes | {df['nationalite'].nunique()} libellés | "
          f"années {df['annee'].min()}-{df['annee'].max()} -> {config.LONG_CSV}")
    return df


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file")
    ap.add_argument("--url")
    a = ap.parse_args()
    run(file=a.file, url=a.url)
