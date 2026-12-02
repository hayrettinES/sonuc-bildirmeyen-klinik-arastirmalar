"""
ADIM 10a — Streamlit Demosu İçin Veri ve Özet Tablo Hazırlığı (Spark, tek sefer çalışır).

Çıktılar (app/veri/ — .gitignore içinde):
  - test_ozellik.parquet: test bölümü (N=56.306), nctId, briefTitle, etiket, etiket_uclu,
    has_tr_site, S2 modelinin TÜM girdi sütunları (S1_KAT + S1_SAYISAL + SPONSOR_GECMIS),
    Adım 6 S2 GBT olasılığı (p_mllib_s2) ve Adım 9 füzyon olasılıkları.
    Etik kuralı: kurum/sponsor adı veya araştırmacı adı ALINMAZ.
  - varsayilanlar.json: eğitim bölümünden her sayısal sütunun medyanı, her kategorik
    sütunun modu ve izinli değer listesi.
  - yil_trendi.csv, etiket_dagilimi.csv, gbt_onem_ilk20.csv (one-hot kırılımları ana
    sütunda toplanmış ilk 20), ozet_veriler.json (önceki adımların JSON/Delta çıktılarından).
"""

from __future__ import annotations

import importlib.util
import json
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, kisa_yol, spark_oturumu_olustur

_spec = importlib.util.spec_from_file_location("m06", PROJE_KOKU / "scripts" / "06a_mllib_model.py")
assert _spec is not None and _spec.loader is not None
m06 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m06)

DELTA_KOK = PROJE_KOKU / "data" / "delta"
DEMO_VERI = PROJE_KOKU / "app" / "veri"
MODEL_YOLU = PROJE_KOKU / "models" / "s2_gbt_pipeline"


def json_oku(yol: Path) -> Any:
    with yol.open("r", encoding="utf-8") as f:
        return json.load(f)


def main() -> int:
    baslangic = time.monotonic()
    DEMO_VERI.mkdir(parents=True, exist_ok=True)

    s2_kat: list[str] = list(m06.S1_KAT)
    s2_say: list[str] = list(m06.S1_SAYISAL) + list(m06.SPONSOR_GECMIS)

    spark = spark_oturumu_olustur(
        uygulama_adi="Adim10a_DemoVeri",
        driver_memory="6g",
        shuffle_partitions=32,
    )
    try:
        gold_ham = spark.read.format("delta").load(delta_yolu("gold_features"))
        gold_tum = m06.hazirla_df(gold_ham).filter(F.col("etiket").isNotNull())

        # 1. Test seti özellikleri + Adım 6 & Adım 9 tahminleri
        test_df = (
            gold_tum.filter(F.col("bolum") == "test")
            .select(
                ["nctId", "briefTitle", "etiket", "etiket_uclu", "has_tr_site"]
                + s2_kat
                + s2_say
            )
        )

        mllib_s2 = (
            spark.read.format("delta")
            .load(delta_yolu("tahmin_test_mllib"))
            .filter(F.col("ozellik_seti") == "S2")
            .select("nctId", F.col("olasilik").alias("p_mllib_s2"))
        )
        test_df = test_df.join(mllib_s2, on="nctId", how="left")

        bert_yol = DELTA_KOK / "tahmin_test_bert"
        if bert_yol.exists():
            bert_df = (
                spark.read.format("delta")
                .load(delta_yolu("tahmin_test_bert"))
                .select("nctId", "p_gbt_eg", "p_tfidf", "p_metin", "p_fuzyon")
            )
            test_df = test_df.join(bert_df, on="nctId", how="left")

        test_pdf = test_df.toPandas().sort_values("nctId").reset_index(drop=True)
        test_pdf["briefTitle"] = test_pdf["briefTitle"].fillna("").astype(str)
        test_pdf.to_parquet(DEMO_VERI / "test_ozellik.parquet", index=False)
        print(f"test_ozellik.parquet yazıldı: {len(test_pdf):,} satır × {len(test_pdf.columns)} sütun", flush=True)

        # 2. varsayilanlar.json (eğitim bölümünden medyan, mod, izinli değerler)
        eg_pdf = (
            gold_tum.filter(F.col("bolum") == "egitim")
            .select(s2_kat + s2_say)
            .toPandas()
        )
        sayisal_vars: dict[str, dict[str, float]] = {}
        for c in s2_say:
            seri = pd.to_numeric(eg_pdf[c], errors="coerce").dropna()
            med = float(seri.median()) if len(seri) else 0.0
            sayisal_vars[c] = {
                "medyan": round(med, 4),
                "min": round(float(seri.min()), 4) if len(seri) else 0.0,
                "max": round(float(seri.max()), 4) if len(seri) else 0.0,
            }

        kat_vars: dict[str, dict[str, Any]] = {}
        for c in s2_kat:
            seri = eg_pdf[c].fillna("BILINMIYOR").astype(str)
            sayim = seri.value_counts()
            mod_val = str(sayim.index[0]) if len(sayim) else "BILINMIYOR"
            izinli = sorted(seri.unique().tolist())
            kat_vars[c] = {"mod": mod_val, "izinli_degerler": izinli}

        varsayilanlar = {
            "s2_kat": s2_kat,
            "s2_say": s2_say,
            "sayisal": sayisal_vars,
            "kategorik": kat_vars,
        }
        with (DEMO_VERI / "varsayilanlar.json").open("w", encoding="utf-8") as f:
            json.dump(varsayilanlar, f, ensure_ascii=False, indent=2)
        print(f"varsayilanlar.json yazıldı: {len(s2_kat)} kat + {len(s2_say)} sayısal", flush=True)

        # 3. S2 GBT featureImportances -> ana sütun bazında toplama (ilk 20)
        pipe = PipelineModel.load(kisa_yol(MODEL_YOLU))
        ornek_5 = gold_tum.filter(F.col("bolum") == "test").limit(5)
        ornek_tr = pipe.transform(ornek_5)
        ham_adlar = m06.ozellik_adlarini_coz(ornek_tr, "ham_ozellikler")
        onemler = pipe.stages[-1].featureImportances.toArray()

        ana_toplam: dict[str, float] = defaultdict(float)
        for ad, w in zip(ham_adlar, onemler):
            ana_sutun = ad.split("=", 1)[0]
            if ana_sutun.endswith("_d") and ana_sutun[:-2] in {"has_tr_site", "has_us_site", "tr_tek_ulke"}:
                ana_sutun = ana_sutun[:-2]
            ana_toplam[ana_sutun] += float(w)

        onem_df = (
            pd.DataFrame(
                [{"ozellik": k, "toplam_onem": round(v, 5)} for k, v in ana_toplam.items()]
            )
            .sort_values("toplam_onem", ascending=False)
            .head(20)
            .reset_index(drop=True)
        )
        onem_df.to_csv(DEMO_VERI / "gbt_onem_ilk20.csv", index=False)
        print("gbt_onem_ilk20.csv yazıldı (ana sütunda toplanmış ilk 20).", flush=True)

        # 4. Mevcut Delta özet tabloları (yeniden hesaplama yok)
        yil_pdf = spark.read.format("delta").load(delta_yolu("ozet_kayit_yili")).toPandas()
        yil_pdf.to_csv(DEMO_VERI / "yil_trendi.csv", index=False)

        etiket_pdf = spark.read.format("delta").load(delta_yolu("ozet_bolge_etiket_uclu")).toPandas()
        etiket_pdf.to_csv(DEMO_VERI / "etiket_dagilimi.csv", index=False)
        print("yil_trendi.csv ve etiket_dagilimi.csv yazıldı.", flush=True)
    finally:
        spark.stop()

    # 5. Önceki adımların JSON + TİTCK CSV çıktılarından tek ozet_veriler.json derle
    huni = json_oku(DELTA_KOK / "_adim03_huni.json")
    a06 = json_oku(DELTA_KOK / "_adim06_mllib.json")
    a07 = json_oku(DELTA_KOK / "_adim07_curutme.json")
    a08c = json_oku(DELTA_KOK / "_adim08c_turkiye.json")
    a08b = json_oku(DELTA_KOK / "_adim08b_europepmc.json")
    a08_ctgov = json_oku(DELTA_KOK / "_adim08_titck_ctgov.json")
    a09a = json_oku(DELTA_KOK / "_adim09a_metin.json")
    a09d = json_oku(DELTA_KOK / "_adim09d_birlesim.json")

    titck_df = pd.read_csv(PROJE_KOKU / "data" / "titck" / "titck_yillik_basvurular.csv")
    titck_satirlar = []
    for _, r in titck_df.iterrows():
        y = str(int(r["yil"]))
        cg = a08_ctgov.get(y, {})
        titck_satirlar.append(
            {
                "yil": int(r["yil"]),
                "titck_toplam_basvuru": int(r["toplam_ilk_basvuru"]),
                "titck_girisimsel": int(r["girisimsel_tahmini"]),
                "titck_faz3": int(r["faz3"]) if pd.notna(r["faz3"]) else None,
                "ctgov_toplam": int(cg.get("toplam", 0)),
                "ctgov_yalniz_tr": int(cg.get("yalniz_tr", 0)),
                "ctgov_cok_uluslu": int(cg.get("cok_uluslu", 0)),
            }
        )

    ozet = {
        "ana_sayilar": {
            "toplam_ham_calisma": 613_799,
            "olgun_evren": 259_009,
            "etiketli_calisma": 213_739,
            "unknown_calisma": 45_270,
            "egitim_n": a06["bolum_boyutlari"]["egitim"],
            "dogrulama_n": a06["bolum_boyutlari"]["dogrulama"],
            "test_n": a06["bolum_boyutlari"]["test"],
            "s2_gbt_esik": a06["set_en_iyileri"]["S2"]["esik"],
            "s2_gbt_test_roc": a06["set_en_iyileri"]["S2"]["roc_auc"],
            "s2_gbt_test_pr_bild": a06["set_en_iyileri"]["S2"]["pr_auc_bildirildi"],
        },
        "huni": huni,
        "adim06": {
            "cogunluk_tabani": a06["cogunluk_tabani"],
            "tum_modeller": a06["tum_modeller"],
            "set_en_iyileri": a06["set_en_iyileri"],
            "alt_grup_performans": a06["alt_grup_performans"],
        },
        "adim07": {
            "evren": a07["evren"],
            "ham_oranlar": a07["ham_oranlar"],
            "tabakali_analiz": {
                k: v for k, v in a07["tabakali_analiz"].items() if k != "endustri_daha_kotu_tabakalar"
            },
            "modeller": a07["modeller"],
            "m5_etkilesim": a07["m5_etkilesim"],
            "sonuc_tanimi_duyarlilik": a07["sonuc_tanimi_duyarlilik"],
            "turkiye_alt_kumesi": a07["turkiye_alt_kumesi"],
        },
        "adim08": {
            "ham_karsilastirma": a08c["ham_karsilastirma"],
            "dolayli_standardizasyon": a08c["dolayli_standardizasyon"],
            "logit_kayboldu": a08c["logit_kayboldu"],
            "logit_tam_kayip_completed": a08c["logit_tam_kayip_completed"],
            "erken_sonlanma_gizleme": a08c["erken_sonlanma_gizleme"],
            "europepmc_duzeltme": a08c.get("europepmc_duzeltme"),
            "europepmc_pilot": a08b["pilot_derived_20"],
            "titck_karsilastirma": titck_satirlar,
        },
        "adim09": {
            "ablasyon_tablosu": a09d["ablasyon_tablosu"],
            "bootstrap_farklar": a09d["bootstrap_farklar"],
            "turkiye_alt_grubu": a09d["turkiye_alt_grubu"],
            "maskeleme_ozet": a09a["maskeleme_ozet"],
            "sizinti_kaliplari": a09a["sizinti_kaliplari"],
        },
    }
    with (DEMO_VERI / "ozet_veriler.json").open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    gecen = round(time.monotonic() - baslangic, 2)
    print(f"Adım 10a demo veri hazırlığı tamamlandı ({gecen:.2f} sn) -> {DEMO_VERI}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
