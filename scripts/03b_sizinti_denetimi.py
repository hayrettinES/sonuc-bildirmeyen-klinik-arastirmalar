"""
ADIM 3b — Tek değişkenli sızıntı denetimi (ROC-AUC) ve merkez (n_locations) sızıntı testi.
Eğitim bölümünde (bolum == 'egitim') hedef ortalaması kodlamasını hesaplar,
test bölümünde (bolum == 'test') tek değişkenli max(AUC, 1-AUC) değerlerini ölçer.
0,75'i geçen güvenli özellikleri 'ŞÜPHELİ' olarak işaretler.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from sklearn.metrics import roc_auc_score

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
SIZINTI_JSON = DELTA_KOK / "_adim03_sizinti.json"
SURE_JSON = DELTA_KOK / "_adim03_sureler.json"

HARIC_SUTUNLAR = {
    "nctId",
    "overallStatus",
    "etiket_uclu",
    "etiket",
    "etiket_unknown_dahil",
    "bolum",
    "briefTitle",
    "brief_summary",
    "eligibility_criteria",
}

SAYISAL_OZELLIKLER = {
    "n_collaborators",
    "n_arm_groups",
    "n_interventions",
    "n_primary_outcomes",
    "n_secondary_outcomes",
    "n_conditions",
    "n_keywords",
    "kayit_yili",
    "ozet_uzunlugu",
    "uygunluk_uzunlugu",
    "min_age_yil",
    "max_age_yil",
    "sponsor_onceki_calisma",
    "sponsor_onceki_bildirme_orani",
    "sz_enrollment_count",
    "sz_n_locations",
    "sz_n_countries",
    "sz_planlanan_sure_ay",
    "sz_last_update_yil",
}


def sure_kaydet(anahtar: str, sure_sn: float) -> None:
    """Adım 3 betik çalışma sürelerini kaydeder."""
    veri = {}
    if SURE_JSON.exists():
        with SURE_JSON.open("r", encoding="utf-8") as f:
            veri = json.load(f)
    veri[anahtar] = round(sure_sn, 2)
    with SURE_JSON.open("w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=2)


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim03b_SizintiDenetimi",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gold = spark.read.format("delta").load(delta_yolu("gold_features"))

        # ------------------------------------------------------------------
        # 1. Merkez sızıntısı testi: overallStatus bazında n_locations == 0 oranı ve medyan
        # ------------------------------------------------------------------
        print("1/2 Merkez sızıntısı testi (overallStatus x sz_n_locations) hesaplanıyor...")
        merkez_rows = (
            gold.groupBy("overallStatus")
            .agg(
                F.count("*").alias("toplam"),
                F.sum(F.when(F.col("sz_n_locations") == 0, 1).otherwise(0)).alias("sifir_merkez"),
                F.expr("percentile_approx(sz_n_locations, 0.5)").alias("medyan_merkez"),
                F.round(F.avg("sz_n_locations"), 2).alias("ortalama_merkez"),
                F.expr("percentile_approx(sz_n_locations, 0.9)").alias("p90_merkez"),
            )
            .orderBy(F.desc("toplam"))
            .collect()
        )

        merkez_sonuc = []
        for r in merkez_rows:
            toplam = int(r["toplam"])
            sifir = int(r["sifir_merkez"])
            merkez_sonuc.append(
                {
                    "overallStatus": r["overallStatus"],
                    "toplam": toplam,
                    "sifir_merkez": sifir,
                    "sifir_orani_yuzde": round(100.0 * sifir / toplam, 2),
                    "medyan_merkez": int(r["medyan_merkez"]) if r["medyan_merkez"] is not None else None,
                    "ortalama_merkez": float(r["ortalama_merkez"]) if r["ortalama_merkez"] is not None else None,
                    "p90_merkez": int(r["p90_merkez"]) if r["p90_merkez"] is not None else None,
                }
            )
            print(
                f"    {r['overallStatus']:<14}: N={toplam:>7,}, "
                f"n_locations==0: {sifir:>6,} ({100.0 * sifir / toplam:5.2f}%), "
                f"medyan={r['medyan_merkez']}, ort={r['ortalama_merkez']}"
            )

        # ------------------------------------------------------------------
        # 2. Tek değişkenli ROC-AUC (etiket NULL olmayan satırlar; eğitim -> test)
        # ------------------------------------------------------------------
        print("2/2 Tek değişkenli ROC-AUC değerleri hesaplanıyor (egitim -> test)...")
        ozellik_sutunlari = [c for c in gold.columns if c not in HARIC_SUTUNLAR]
        secili = ["bolum", "etiket"] + ozellik_sutunlari

        pdf = (
            gold.filter(F.col("etiket").isNotNull())
            .select(*secili)
            .toPandas()
        )

        egitim = pdf[pdf["bolum"] == "egitim"]
        test = pdf[pdf["bolum"] == "test"]
        y_egitim = egitim["etiket"].astype(int).to_numpy()
        y_test = test["etiket"].astype(int).to_numpy()
        genel_ort = float(y_egitim.mean())

        auc_listesi: list[dict[str, Any]] = []
        for sutun in ozellik_sutunlari:
            grup = "sizintili" if sutun.startswith("sz_") else "guvenli"
            if sutun in SAYISAL_OZELLIKLER:
                tur = "sayisal"
                degerler = pd.to_numeric(test[sutun], errors="coerce").to_numpy()
                gecerli = ~np.isnan(degerler)
                n_eval = int(gecerli.sum())
                if n_eval > 10 and len(np.unique(y_test[gecerli])) == 2 and len(np.unique(degerler[gecerli])) > 1:
                    ham_auc = float(roc_auc_score(y_test[gecerli], degerler[gecerli]))
                    etkin_auc = max(ham_auc, 1.0 - ham_auc)
                else:
                    ham_auc = 0.5
                    etkin_auc = 0.5
            else:
                tur = "kategorik_bayrak"
                # Eğitim bölümünde kategori -> hedef ortalaması eşlemesi
                eg_ser = egitim[sutun].astype(str)
                ts_ser = test[sutun].astype(str)
                kat_ort = (
                    pd.DataFrame({"k": eg_ser, "y": y_egitim})
                    .groupby("k")["y"]
                    .mean()
                    .to_dict()
                )
                skor = ts_ser.map(kat_ort).fillna(genel_ort).to_numpy(dtype=float)
                n_eval = len(skor)
                if len(np.unique(y_test)) == 2 and len(np.unique(skor)) > 1:
                    ham_auc = float(roc_auc_score(y_test, skor))
                    etkin_auc = max(ham_auc, 1.0 - ham_auc)
                else:
                    ham_auc = 0.5
                    etkin_auc = 0.5

            supheli = (grup == "guvenli") and (etkin_auc > 0.75)
            auc_listesi.append(
                {
                    "ozellik": sutun,
                    "grup": grup,
                    "tur": tur,
                    "auc": round(etkin_auc, 4),
                    "ham_auc": round(ham_auc, 4),
                    "n_test_eval": n_eval,
                    "supheli": supheli,
                }
            )

        auc_listesi.sort(key=lambda x: x["auc"], reverse=True)

        print("\nEn yüksek 25 tek değişkenli ROC-AUC:")
        for i, item in enumerate(auc_listesi[:25], 1):
            bayrak = " [ŞÜPHELİ!]" if item["supheli"] else ""
            print(
                f"  {i:>2}. {item['ozellik']:<34} | {item['grup']:<9} | "
                f"AUC={item['auc']:.4f} (ham={item['ham_auc']:.4f}){bayrak}"
            )

        supheliler = [x for x in auc_listesi if x["supheli"]]
        print(f"\n0,75 eşiğini geçen güvenli özellik sayısı: {len(supheliler)}")

        gecen_sn = round(time.monotonic() - baslangic, 2)
        sure_kaydet("03b_sizinti_denetimi", gecen_sn)

        cikti = {
            "egitim_satir": int(len(egitim)),
            "test_satir": int(len(test)),
            "egitim_kayboldu_orani": round(genel_ort, 4),
            "test_kayboldu_orani": round(float(y_test.mean()), 4),
            "merkez_sizinti_testi": merkez_sonuc,
            "tek_degiskenli_auc": auc_listesi,
            "supheli_guvenli_ozellikler": supheliler,
            "sure_sn": gecen_sn,
        }
        with SIZINTI_JSON.open("w", encoding="utf-8") as f:
            json.dump(cikti, f, ensure_ascii=False, indent=2)

        print(f"\nSızıntı denetimi tamamlandı ({gecen_sn:.2f} sn) -> {SIZINTI_JSON}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
