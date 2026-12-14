"""Türkiye karşılaştırmasındaki istatistik yardımcıları."""

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

KOK = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("tr", KOK / "scripts" / "08c_turkiye_karsilastirma.py")
tr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tr)


def test_wilson_bilinen_deger():
    # 50/100 için Wilson %95 aralığı yaklaşık [%40,4; %59,6]
    g = tr.wilson_ga(50, 100)
    assert g["oran"] == 50.0 and abs(g["ga_alt"] - 40.38) < 0.05 and abs(g["ga_ust"] - 59.62) < 0.05


def test_ayni_bilesimde_oe_bire_esittir():
    rng = np.random.default_rng(0)
    dunya = pd.DataFrame({"tabaka": rng.choice(["a", "b"], 5000), "kayboldu": rng.integers(0, 2, 5000)})
    oe = tr.dolayli_standardizasyon(dunya, dunya, ["tabaka"], n_boot=200)
    assert abs(oe["oe"] - 1.0) < 1e-9 and oe["oe_ga_alt"] <= 1.0 <= oe["oe_ga_ust"]


def test_bilesim_farki_ham_farki_aciklar():
    # Tabaka içi oranlar aynı, yalnız bileşim farklı: ham oran farklı ama O/E = 1 olmalı
    dunya = pd.DataFrame({"tabaka": ["a"] * 800 + ["b"] * 200, "kayboldu": [1] * 720 + [0] * 80 + [1] * 40 + [0] * 160})
    turkiye = pd.DataFrame({"tabaka": ["a"] * 100 + ["b"] * 900, "kayboldu": [1] * 90 + [0] * 10 + [1] * 180 + [0] * 720})
    oe = tr.dolayli_standardizasyon(turkiye, dunya, ["tabaka"], n_boot=200)
    assert abs(oe["oe"] - 1.0) < 1e-9 and oe["gozlenen_oran_pct"] != 76.0
