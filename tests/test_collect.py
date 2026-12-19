"""Test du lecteur Excel : titre + en-tête décalé + ligne Total + note de bas de tableau."""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import config  # noqa: E402
from src.s1_collect import parse_wide  # noqa: E402


def test_parse_wide_sample():
    subprocess.run([sys.executable, str(ROOT / "scripts" / "make_sample_xlsx.py")], check=True, cwd=ROOT)
    df = parse_wide(config.RAW / "FACTICE_arrivees_nationalite.xlsx")
    assert list(df.columns) == ["nationalite", "annee", "arrivees"]
    assert df["annee"].min() == 2012 and df["annee"].max() == 2020
    assert df["nationalite"].nunique() == 28          # 26 marchés + « Autres pays » + « Total »
    assert not df["nationalite"].str.lower().str.startswith("source").any()
    assert df.groupby("nationalite")["annee"].count().eq(9).all()
