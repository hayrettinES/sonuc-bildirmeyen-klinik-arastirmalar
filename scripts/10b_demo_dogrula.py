"""
ADIM 10b — Streamlit Demosu Doğrulama Betiği.

Zorunlu kontroller (sırayla, aynı anda iki Spark oturumu açmadan):
  1. 1.000 rastgele test satırında (seed=42) app/tahmin_motoru.py içindeki
     `olasilik_hesapla()` fonksiyonu ile Adım 6 kayıtlı `p_mllib_s2` olasılıklarının
     birebir karşılaştırması: max |fark| < 1e-6 olmalı.
  2. `streamlit.testing.v1.AppTest` ile 6 sayfanın tamamının istisnasız açılması;
     Risk Tahmini sayfasında bir NCT seçilip `Hesapla` düğmesinin çalıştırılması
     ve ilk Hesapla süresinin ölçülmesi.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from app.tahmin_motoru import (
    DEMO_VERI,
    olasilik_hesapla,
    spark_ve_model_yukle,
    varsayilanlari_oku,
)

SONUC_JSON = PROJE_KOKU / "data" / "delta" / "_adim10_dogrulama.json"


def kontrol_1_bin_satir() -> dict:
    print("=== 1. 1.000 Rastgele Test Satırı Olasılık Doğrulaması ===", flush=True)
    varsayilanlar = varsayilanlari_oku()
    test_df = pd.read_parquet(DEMO_VERI / "test_ozellik.parquet")
    ornek = test_df.sample(n=1000, random_state=42).reset_index(drop=True)

    t0 = time.monotonic()
    spark, model = spark_ve_model_yukle()
    try:
        kayitlar = ornek.to_dict(orient="records")
        p_demo = np.array(olasilik_hesapla(spark, model, kayitlar, varsayilanlar), dtype=np.float64)
        p_adim6 = ornek["p_mllib_s2"].to_numpy(dtype=np.float64)
    finally:
        spark.stop()

    farklar = np.abs(p_demo - p_adim6)
    max_fark = float(farklar.max())
    ort_fark = float(farklar.mean())
    uyumlu = int((farklar < 1e-6).sum())
    sure = round(time.monotonic() - t0, 2)

    print(
        f"  N=1.000 | max |fark| = {max_fark:.3e} | ort |fark| = {ort_fark:.3e} | "
        f"< 1e-6: {uyumlu}/1000 | süre={sure}s",
        flush=True,
    )
    assert max_fark < 1e-6, f"Olasılık uyuşmazlığı! max_fark={max_fark}"
    return {
        "n": 1000,
        "max_fark": max_fark,
        "ort_fark": ort_fark,
        "uyumlu_sayisi": uyumlu,
        "gecti": bool(max_fark < 1e-6),
        "sure_sn": sure,
    }


def kontrol_2_apptest() -> dict:
    print("\n=== 2. Streamlit AppTest (6 Sayfa + Risk Tahmini Hesapla) ===", flush=True)
    from streamlit.testing.v1 import AppTest

    sayfalar = [
        "Genel Bakış",
        "Risk Tahmini",
        "Endüstri İddiası",
        "Türkiye",
        "Model ve Metin",
        "Etik ve Sınırlılıklar",
    ]

    t_ac0 = time.monotonic()
    at = AppTest.from_file(str(PROJE_KOKU / "app" / "app.py"), default_timeout=180)
    at.run(timeout=180)
    ilk_acilis_sn = round(time.monotonic() - t_ac0, 2)
    assert not at.exception, f"İlk açılışta istisna: {at.exception}"

    sayfa_sonuclari = {}
    for s_ad in sayfalar:
        t_s = time.monotonic()
        at.sidebar.radio(key="sayfa_secimi").set_value(s_ad).run(timeout=180)
        assert not at.exception, f"{s_ad} sayfasında istisna: {at.exception}"
        sayfa_sonuclari[s_ad] = {"istisna": False, "sure_sn": round(time.monotonic() - t_s, 2)}
        print(f"  [OK] {s_ad:<22} ({sayfa_sonuclari[s_ad]['sure_sn']}s)", flush=True)

    # Risk Tahmini sayfasına dön -> NCT seçili -> Hesapla düğmesine bas
    at.sidebar.radio(key="sayfa_secimi").set_value("Risk Tahmini").run(timeout=180)
    assert not at.exception, f"Risk Tahmini dönüş istisnası: {at.exception}"

    secilen_nct = at.selectbox(key="secilen_nct").value
    t_h0 = time.monotonic()
    at.button(key="hesapla_btn").click().run(timeout=180)
    ilk_hesapla_sn = round(time.monotonic() - t_h0, 2)
    assert not at.exception, f"Hesapla tıklamasında istisna: {at.exception}"

    metrikler = [(m.label, m.value) for m in at.metric]
    print(f"  [OK] Risk Tahmini Hesapla (NCT={secilen_nct}) -> süre={ilk_hesapla_sn}s | metrikler={metrikler[-3:]}", flush=True)

    # Açılan Spark oturumunu temiz kapat
    from pyspark.sql import SparkSession
    aktif = SparkSession.getActiveSession()
    if aktif is not None:
        aktif.stop()

    return {
        "ilk_acilis_sn": ilk_acilis_sn,
        "sayfalar": sayfa_sonuclari,
        "risk_nct": secilen_nct,
        "ilk_hesapla_sn": ilk_hesapla_sn,
        "metrikler_son3": metrikler[-3:],
        "gecti": True,
    }


def main() -> int:
    k1 = kontrol_1_bin_satir()
    k2 = kontrol_2_apptest()
    cikti = {"bin_satir_dogrulama": k1, "apptest": k2}
    with SONUC_JSON.open("w", encoding="utf-8") as f:
        json.dump(cikti, f, ensure_ascii=False, indent=2)
    print(f"\nTüm Adım 10b doğrulamaları BAŞARILI -> {SONUC_JSON}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
