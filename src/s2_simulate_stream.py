"""Étape 2 – Simulation du flux.

Dépose dans data/stream_in un fichier CSV par année (un « micro-lot »), à intervalle régulier.
Les fichiers sont écrits ailleurs puis déplacés (os.replace) : Spark ne voit ainsi jamais de
fichier à moitié écrit.

Usage : python -m src.s2_simulate_stream --delay 3
"""
import argparse
import os
import time

import pandas as pd

import config
from src.common import ensure_dirs, reset_streaming_state


def simulate(delay: float = 3.0, reset: bool = True, stop_event=None) -> int:
    if not config.LONG_CSV.exists():
        raise FileNotFoundError("Lancez d'abord la collecte : python -m src.s1_collect")
    df = pd.read_csv(config.LONG_CSV)
    if reset:
        reset_streaming_state()
    ensure_dirs()
    n = 0
    for annee, g in df.groupby("annee"):
        if stop_event is not None and stop_event.is_set():
            break
        tmp = config.TMP / f"arrivees_{annee}.csv"
        g.to_csv(tmp, index=False, encoding="utf-8")
        os.replace(tmp, config.STREAM_IN / f"arrivees_{annee}.csv")
        n += 1
        print(f"[flux] lot {annee} déposé ({len(g)} lignes)")
        if stop_event is not None:
            stop_event.wait(delay)
        else:
            time.sleep(delay)
    return n


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--delay", type=float, default=3.0, help="secondes entre deux lots")
    ap.add_argument("--no-reset", action="store_true")
    a = ap.parse_args()
    simulate(delay=a.delay, reset=not a.no_reset)
