"""
ADIM 9d — Geç Füzyon (Late Fusion), Ablasyon Tablosu ve Eşleştirilmiş Bootstrap.

Çalışma sırası:
  1. Spark oturumu: S2 GBT (maxIter=100, maxDepth=5) YALNIZ egitim bölümünde (125.026)
     yeniden eğitilir -> dogrulama (32.407) ve test (56.306) olasılıkları üretilir.
     Aynı oturumda Adım 6 S2 GBT (eg+dog) test olasılıkları ve test has_tr_site bayrağı okunur.
  2. Pandas/sklearn (Spark kapatıldıktan sonra):
     - Doğrulama setinde logit(p_gbt) + logit(p_metin) üzerinde geç füzyon lojistik regresyonu
       (hem TF-IDF hem PubMedBERT için).
     - Tüm 56.306 test çalışması üzerinde tam ablasyon tablosu.
     - 1.000 tekrarlı eşleştirilmiş bootstrap (füzyon − GBT(yalnız eğitim) ROC-AUC ve PR-AUC(bildirildi) %95 GA).
     - Türkiye alt grubu (has_tr_site == True) GBT vs Füzyon karşılaştırması.
     - 20_metin_ablasyonu.png grafiği ve data/delta/_adim09d_birlesim.json.
  3. Spark oturumu (kısa yazım): data/delta/tahmin_test_bert (nctId, p_gbt_eg, p_tfidf, p_metin, p_fuzyon).
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.sql import DataFrame, functions as F
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    balanced_accuracy_score,
    brier_score_loss,
    f1_score,
    roc_auc_score,
)

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, kisa_yol, spark_oturumu_olustur
from scripts import spark_oturum  # noqa: F401

# 06a_mllib_model içindeki S2 özellik listesi ve ön işleme aşamalarıyla birebir aynı tanım
import importlib.util

_spec = importlib.util.spec_from_file_location("m06", PROJE_KOKU / "scripts" / "06a_mllib_model.py")
assert _spec is not None and _spec.loader is not None
m06 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m06)

DELTA_KOK = PROJE_KOKU / "data" / "delta"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
OZET_JSON = DELTA_KOK / "_adim09d_birlesim.json"

plt.rcParams.update(
    {
        "figure.dpi": 150,
        "savefig.dpi": 150,
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "axes.spines.top": False,
        "axes.spines.right": False,
    }
)


def logit_donusum(p: np.ndarray) -> np.ndarray:
    pc = np.clip(p.astype(np.float64), 1e-5, 1.0 - 1e-5)
    return np.log(pc / (1.0 - pc))


def en_iyi_esik(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    en_t, en_ba = 0.5, -1.0
    for t in np.linspace(0.05, 0.95, 91):
        ba = balanced_accuracy_score(y_true, (y_prob >= t).astype(int))
        if ba > en_ba:
            en_ba = ba
            en_t = float(t)
    return round(en_t, 4)


def metrik_hesapla(y_true: np.ndarray, y_prob: np.ndarray, esik: float) -> dict[str, Any]:
    y_pred = (y_prob >= esik).astype(int)
    return {
        "roc_auc": round(float(roc_auc_score(y_true, y_prob)), 4),
        "pr_auc_kayboldu": round(float(average_precision_score(y_true, y_prob)), 4),
        "pr_auc_bildirildi": round(float(average_precision_score(1 - y_true, 1.0 - y_prob)), 4),
        "dengeli_dogruluk": round(float(balanced_accuracy_score(y_true, y_pred)), 4),
        "f1_kayboldu": round(float(f1_score(y_true, y_pred, pos_label=1, zero_division=0)), 4),
        "f1_bildirildi": round(float(f1_score(y_true, y_pred, pos_label=0, zero_division=0)), 4),
        "brier": round(float(brier_score_loss(y_true, y_prob)), 4),
        "esik": round(esik, 4),
    }


def olasilik_cek_sirali(pred_df: DataFrame) -> tuple[list[str], np.ndarray, np.ndarray]:
    sat = pred_df.select("nctId", "etiket", "probability").collect()
    sat.sort(key=lambda r: r[0])
    return (
        [str(r[0]) for r in sat],
        np.array([int(r[1]) for r in sat], dtype=np.int32),
        np.array([float(r[2][1]) for r in sat], dtype=np.float64),
    )


def eslestirilmis_bootstrap(
    y: np.ndarray,
    p_modeller: dict[str, np.ndarray],
    kiyaslar: list[tuple[str, str]],
    n_boot: int = 1000,
    seed: int = 42,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Tüm modeller için 1.000 tekrarlı eşleştirilmiş bootstrap GA ve fark testleri."""
    rng = np.random.default_rng(seed)
    n = len(y)
    y_bild = 1 - y
    roc_ornek: dict[str, list[float]] = {k: [] for k in p_modeller}
    prb_ornek: dict[str, list[float]] = {k: [] for k in p_modeller}

    for _ in range(n_boot):
        idx = rng.integers(0, n, size=n)
        yb = y[idx]
        ybb = y_bild[idx]
        if yb.min() == yb.max():
            continue
        for k, p in p_modeller.items():
            pb = p[idx]
            roc_ornek[k].append(float(roc_auc_score(yb, pb)))
            prb_ornek[k].append(float(average_precision_score(ybb, 1.0 - pb)))

    model_ga: dict[str, Any] = {}
    for k in p_modeller:
        ra = np.array(roc_ornek[k])
        pa = np.array(prb_ornek[k])
        model_ga[k] = {
            "roc_ga_alt": round(float(np.percentile(ra, 2.5)), 4),
            "roc_ga_ust": round(float(np.percentile(ra, 97.5)), 4),
            "prb_ga_alt": round(float(np.percentile(pa, 2.5)), 4),
            "prb_ga_ust": round(float(np.percentile(pa, 97.5)), 4),
        }

    fark_sonuclari: dict[str, Any] = {}
    for ust_m, taban_m in kiyaslar:
        d_roc = np.array(roc_ornek[ust_m]) - np.array(roc_ornek[taban_m])
        d_prb = np.array(prb_ornek[ust_m]) - np.array(prb_ornek[taban_m])
        p_roc = float(2.0 * min((d_roc <= 0).mean(), (d_roc >= 0).mean()))
        p_prb = float(2.0 * min((d_prb <= 0).mean(), (d_prb >= 0).mean()))
        fark_sonuclari[f"{ust_m} - {taban_m}"] = {
            "delta_roc_ort": round(float(d_roc.mean()), 4),
            "delta_roc_ga_alt": round(float(np.percentile(d_roc, 2.5)), 4),
            "delta_roc_ga_ust": round(float(np.percentile(d_roc, 97.5)), 4),
            "delta_roc_p": round(p_roc, 4),
            "delta_prb_ort": round(float(d_prb.mean()), 4),
            "delta_prb_ga_alt": round(float(np.percentile(d_prb, 2.5)), 4),
            "delta_prb_ga_ust": round(float(np.percentile(d_prb, 97.5)), 4),
            "delta_prb_p": round(p_prb, 4),
        }
    return model_ga, fark_sonuclari


def main() -> int:
    baslangic = time.monotonic()
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # 1. Spark: S2 GBT (yalnız eğitim) + Adım 6 S2 GBT (eg+dog) + TF-IDF test
    # ------------------------------------------------------------------
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim09d_Birlesim",
        driver_memory="8g",
        shuffle_partitions=64,
    )
    try:
        ckpt_dir = PROJE_KOKU / "data" / "_spark_tmp" / "mllib_ckpt_09d"
        ckpt_dir.mkdir(parents=True, exist_ok=True)
        spark.sparkContext.setCheckpointDir(kisa_yol(ckpt_dir))

        gold_ham = spark.read.format("delta").load(delta_yolu("gold_features"))
        gold_tum = m06.hazirla_df(gold_ham).filter(F.col("etiket").isNotNull())

        eg_df = gold_tum.filter(F.col("bolum") == "egitim").repartition(20).cache()
        dog_df = gold_tum.filter(F.col("bolum") == "dogrulama").repartition(20).cache()
        test_df = gold_tum.filter(F.col("bolum") == "test").repartition(20).cache()

        print(f"S2 GBT (yalnız eğitim) eğitiliyor: egitim={eg_df.count():,}", flush=True)
        s2_kat, s2_say = m06.OZELLIK_SETLERI["S2"]
        asamalar, vec_col = m06.on_isleme_asamalari(s2_kat, s2_say, olcekle=False)
        gbt_eg = GBTClassifier(
            featuresCol=vec_col,
            labelCol="etiket",
            maxIter=100,
            maxDepth=5,
            stepSize=0.1,
            subsamplingRate=0.8,
            cacheNodeIds=True,
            maxMemoryInMB=512,
            checkpointInterval=25,
            seed=42,
        )
        pipe_eg = Pipeline(stages=asamalar + [gbt_eg]).fit(eg_df)
        val_nct_gbt, val_y_gbt, val_p_gbt = olasilik_cek_sirali(pipe_eg.transform(dog_df))
        test_nct_gbt, test_y_gbt, test_p_gbt_eg = olasilik_cek_sirali(pipe_eg.transform(test_df))

        # Test alt grup meta (has_tr_site)
        test_tr_sat = test_df.select("nctId", "has_tr_site").collect()
        test_tr_sat.sort(key=lambda r: r[0])
        test_has_tr = np.array([bool(r[1]) for r in test_tr_sat], dtype=bool)

        # Adım 6 S2 GBT (eg+dog) test olasılıkları
        adim6_sat = (
            spark.read.format("delta")
            .load(delta_yolu("tahmin_test_mllib"))
            .filter(F.col("ozellik_seti") == "S2")
            .select("nctId", "olasilik")
            .collect()
        )
        adim6_sat.sort(key=lambda r: r[0])
        test_p_gbt_tam = np.array([float(r[1]) for r in adim6_sat], dtype=np.float64)

        # Adım 9b TF-IDF test olasılıkları
        tfidf_test_pdf = (
            spark.read.format("delta")
            .load(delta_yolu("tahmin_test_tfidf"))
            .toPandas()
            .sort_values("nctId")
            .reset_index(drop=True)
        )

        eg_df.unpersist()
        dog_df.unpersist()
        test_df.unpersist()
    finally:
        spark.stop()

    # ------------------------------------------------------------------
    # 2. Tüm doğrulama & test tahminlerini hizala
    # ------------------------------------------------------------------
    val_gbt_df = pd.DataFrame({"nctId": val_nct_gbt, "etiket": val_y_gbt, "p_gbt_eg": val_p_gbt})
    val_tfidf_df = pd.read_parquet(DELTA_KOK / "_adim09b_val_tfidf.parquet").sort_values("nctId").reset_index(drop=True)
    val_bert_df = pd.read_parquet(DELTA_KOK / "_adim09c_val_bert.parquet").sort_values("nctId").reset_index(drop=True)
    test_bert_df = pd.read_parquet(DELTA_KOK / "_adim09c_test_bert.parquet").sort_values("nctId").reset_index(drop=True)

    assert test_nct_gbt == tfidf_test_pdf["nctId"].tolist() == test_bert_df["nctId"].tolist()
    y_test = test_y_gbt

    # Eşikler (her model için YALNIZ doğrulama setinde seçilir)
    tau_gbt_eg = en_iyi_esik(val_y_gbt, val_p_gbt)
    tau_tfidf_m = en_iyi_esik(val_tfidf_df["etiket"].to_numpy(), val_tfidf_df["p_tfidf_maskeli_eg"].to_numpy())
    tau_tfidf_h = en_iyi_esik(val_tfidf_df["etiket"].to_numpy(), val_tfidf_df["p_tfidf_ham_eg"].to_numpy())
    tau_bert_m = en_iyi_esik(val_bert_df["etiket"].to_numpy(), val_bert_df["p_bert_maskeli"].to_numpy())
    has_bert_ham = "p_bert_ham" in test_bert_df.columns
    tau_bert_h = en_iyi_esik(val_bert_df["etiket"].to_numpy(), val_bert_df["p_bert_ham"].to_numpy()) if has_bert_ham else 0.5

    # Adım 6 S2 GBT (eg+dog) eşiği
    with (DELTA_KOK / "_adim06_mllib.json").open("r", encoding="utf-8") as f:
        adim6_json = json.load(f)
    tau_gbt_tam = float(adim6_json["set_en_iyileri"]["S2"]["esik"])

    # ------------------------------------------------------------------
    # 3. Geç Füzyon (doğrulama setinde LR: logit(p_gbt_eg) + logit(p_metin))
    # ------------------------------------------------------------------
    # (a) GBT + TF-IDF (maskeli) — tüm 32.407 doğrulama satırında
    val_gt = val_gbt_df.merge(val_tfidf_df[["nctId", "p_tfidf_maskeli_eg"]], on="nctId", how="inner")
    X_val_gt = np.column_stack([logit_donusum(val_gt["p_gbt_eg"].to_numpy()), logit_donusum(val_gt["p_tfidf_maskeli_eg"].to_numpy())])
    y_val_gt = val_gt["etiket"].to_numpy()
    lr_gt = LogisticRegression(C=1.0, max_iter=500).fit(X_val_gt, y_val_gt)
    p_val_gt = lr_gt.predict_proba(X_val_gt)[:, 1]
    tau_gt = en_iyi_esik(y_val_gt, p_val_gt)

    X_test_gt = np.column_stack([logit_donusum(test_p_gbt_eg), logit_donusum(tfidf_test_pdf["p_tfidf_maskeli_eg"].to_numpy())])
    p_test_fuz_tfidf = lr_gt.predict_proba(X_test_gt)[:, 1]

    # (b) GBT + PubMedBERT (maskeli) — 6.000 doğrulama örneklemi üzerinde
    val_gb = val_bert_df.merge(val_gbt_df[["nctId", "p_gbt_eg"]], on="nctId", how="inner")
    X_val_gb = np.column_stack([logit_donusum(val_gb["p_gbt_eg"].to_numpy()), logit_donusum(val_gb["p_bert_maskeli"].to_numpy())])
    y_val_gb = val_gb["etiket"].to_numpy()
    lr_gb = LogisticRegression(C=1.0, max_iter=500).fit(X_val_gb, y_val_gb)
    p_val_gb = lr_gb.predict_proba(X_val_gb)[:, 1]
    tau_gb = en_iyi_esik(y_val_gb, p_val_gb)

    X_test_gb = np.column_stack([logit_donusum(test_p_gbt_eg), logit_donusum(test_bert_df["p_bert_maskeli"].to_numpy())])
    p_test_fuz_bert = lr_gb.predict_proba(X_test_gb)[:, 1]

    fuzyon_katsayilar = {
        "gbt_tfidf": {
            "dogrulama_n": int(len(val_gt)),
            "w_gbt": round(float(lr_gt.coef_[0][0]), 4),
            "w_tfidf": round(float(lr_gt.coef_[0][1]), 4),
            "sabit": round(float(lr_gt.intercept_[0]), 4),
            "val_roc_auc": round(float(roc_auc_score(y_val_gt, p_val_gt)), 4),
        },
        "gbt_bert": {
            "dogrulama_n": int(len(val_gb)),
            "w_gbt": round(float(lr_gb.coef_[0][0]), 4),
            "w_bert": round(float(lr_gb.coef_[0][1]), 4),
            "sabit": round(float(lr_gb.intercept_[0]), 4),
            "val_roc_auc": round(float(roc_auc_score(y_val_gb, p_val_gb)), 4),
        },
    }
    print("Füzyon katsayıları:", json.dumps(fuzyon_katsayilar, ensure_ascii=False), flush=True)

    # ------------------------------------------------------------------
    # 4. Tam Ablasyon Tablosu (Test Seti, N = 56.306)
    # ------------------------------------------------------------------
    modeller_test: dict[str, tuple[np.ndarray, float]] = {
        "S2 GBT (eg+dog, Adım 6)": (test_p_gbt_tam, tau_gbt_tam),
        "S2 GBT (yalnız eğitim)": (test_p_gbt_eg, tau_gbt_eg),
        "TF-IDF (maskeli, eg+dog)": (tfidf_test_pdf["p_tfidf_maskeli"].to_numpy(), tau_tfidf_m),
        "TF-IDF (maskesiz, eg+dog)": (tfidf_test_pdf["p_tfidf_ham"].to_numpy(), tau_tfidf_h),
        "PubMedBERT (maskeli)": (test_bert_df["p_bert_maskeli"].to_numpy(), tau_bert_m),
    }
    if has_bert_ham:
        modeller_test["PubMedBERT (maskesiz)"] = (test_bert_df["p_bert_ham"].to_numpy(), tau_bert_h)
    modeller_test["GBT + TF-IDF Füzyon"] = (p_test_fuz_tfidf, tau_gt)
    modeller_test["GBT + PubMedBERT Füzyon"] = (p_test_fuz_bert, tau_gb)

    ablasyon_tablosu: list[dict[str, Any]] = []
    print("\n=== Ablasyon Tablosu (Test Seti, N=56.306) ===", flush=True)
    for m_ad, (p_arr, tau) in modeller_test.items():
        met = metrik_hesapla(y_test, p_arr, esik=tau)
        ablasyon_tablosu.append({"model": m_ad, **met})
        print(
            f"  {m_ad:<28} | ROC={met['roc_auc']:.4f} | PR(bild)={met['pr_auc_bildirildi']:.4f} | "
            f"BalAcc={met['dengeli_dogruluk']:.4f} | Brier={met['brier']:.4f}",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 5. Eşleştirilmiş Bootstrap (1.000 tekrar, seed=42)
    # ------------------------------------------------------------------
    print("\n=== Eşleştirilmiş Bootstrap (1.000 tekrar) ===", flush=True)
    p_boot_dict = {k: v[0] for k, v in modeller_test.items()}
    kiyas_list = [
        ("GBT + PubMedBERT Füzyon", "S2 GBT (yalnız eğitim)"),
        ("GBT + TF-IDF Füzyon", "S2 GBT (yalnız eğitim)"),
        ("GBT + PubMedBERT Füzyon", "GBT + TF-IDF Füzyon"),
    ]
    model_ga, fark_boot = eslestirilmis_bootstrap(y_test, p_boot_dict, kiyas_list, n_boot=1000, seed=42)
    for k, v in fark_boot.items():
        print(
            f"  {k}: ΔROC={v['delta_roc_ort']:+.4f} [{v['delta_roc_ga_alt']:+.4f}, {v['delta_roc_ga_ust']:+.4f}] (p={v['delta_roc_p']}) | "
            f"ΔPR(bild)={v['delta_prb_ort']:+.4f} [{v['delta_prb_ga_alt']:+.4f}, {v['delta_prb_ga_ust']:+.4f}] (p={v['delta_prb_p']})",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 6. Türkiye Alt Grubu (has_tr_site == True, test seti)
    # ------------------------------------------------------------------
    y_tr = y_test[test_has_tr]
    turkiye_alt = {}
    for m_ad in ["S2 GBT (eg+dog, Adım 6)", "S2 GBT (yalnız eğitim)", "PubMedBERT (maskeli)", "GBT + TF-IDF Füzyon", "GBT + PubMedBERT Füzyon"]:
        p_arr, tau = modeller_test[m_ad]
        turkiye_alt[m_ad] = metrik_hesapla(y_tr, p_arr[test_has_tr], esik=tau)
    print(f"\n=== Türkiye Alt Grubu (N={int(test_has_tr.sum()):,}) ===", flush=True)
    for m_ad, met in turkiye_alt.items():
        print(f"  {m_ad:<28} | ROC={met['roc_auc']:.4f} | PR(bild)={met['pr_auc_bildirildi']:.4f}", flush=True)

    # ------------------------------------------------------------------
    # 7. Grafik 20: Metin Ablasyonu (20_metin_ablasyonu.png, bootstrap GA'lı)
    # ------------------------------------------------------------------
    grafik_modeller = [
        "TF-IDF (maskeli, eg+dog)",
        "PubMedBERT (maskeli)",
        "S2 GBT (yalnız eğitim)",
        "GBT + TF-IDF Füzyon",
        "GBT + PubMedBERT Füzyon",
        "S2 GBT (eg+dog, Adım 6)",
    ]
    kisa_adlar = [
        "TF-IDF\n(maskeli)",
        "PubMedBERT\n(maskeli)",
        "S2 GBT\n(yalnız eğ.)",
        "GBT +\nTF-IDF",
        "GBT +\nPubMedBERT",
        "S2 GBT\n(eğ.+doğ.)",
    ]
    abl_map = {r["model"]: r for r in ablasyon_tablosu}

    roc_v = [abl_map[m]["roc_auc"] for m in grafik_modeller]
    roc_err = [
        [abl_map[m]["roc_auc"] - model_ga[m]["roc_ga_alt"] for m in grafik_modeller],
        [model_ga[m]["roc_ga_ust"] - abl_map[m]["roc_auc"] for m in grafik_modeller],
    ]
    prb_v = [abl_map[m]["pr_auc_bildirildi"] for m in grafik_modeller]
    prb_err = [
        [abl_map[m]["pr_auc_bildirildi"] - model_ga[m]["prb_ga_alt"] for m in grafik_modeller],
        [model_ga[m]["prb_ga_ust"] - abl_map[m]["pr_auc_bildirildi"] for m in grafik_modeller],
    ]

    fig, ax = plt.subplots(figsize=(11.2, 5.6))
    x = np.arange(len(grafik_modeller))
    w = 0.36
    b1 = ax.bar(x - w / 2, roc_v, width=w, yerr=roc_err, capsize=4, color="#1f4e79", label="Test ROC-AUC (%95 Bootstrap GA)")
    b2 = ax.bar(x + w / 2, prb_v, width=w, yerr=prb_err, capsize=4, color="#c0392b", label="Test PR-AUC Bildirildi (%95 Bootstrap GA)")
    for b in b1:
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.015, f"{b.get_height():.3f}", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color="#143757")
    for b in b2:
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.015, f"{b.get_height():.3f}", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color="#8e2217")
    ax.set_xticks(x)
    ax.set_xticklabels(kisa_adlar, fontsize=9.2)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("Skor (Test Seti, N = 56.306)")
    ax.set_title("Yapısal (S2 GBT), Metin (TF-IDF / PubMedBERT) ve Geç Füzyon Ablasyonu", fontsize=11.5)
    ax.legend(loc="upper left", frameon=True)
    fig.tight_layout()
    fig.savefig(GRAFIK_DIZINI / "20_metin_ablasyonu.png")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 8. Test tahminlerini Delta'ya yaz: data/delta/tahmin_test_bert
    # ------------------------------------------------------------------
    spark2 = spark_oturumu_olustur(
        uygulama_adi="Adim09d_TahminYaz",
        driver_memory="4g",
        shuffle_partitions=16,
    )
    try:
        satirlar_delta = [
            (nid, float(pg), float(pt), float(pm), float(pf))
            for nid, pg, pt, pm, pf in zip(
                test_nct_gbt,
                test_p_gbt_eg.tolist(),
                tfidf_test_pdf["p_tfidf_maskeli_eg"].tolist(),
                test_bert_df["p_bert_maskeli"].tolist(),
                p_test_fuz_bert.tolist(),
            )
        ]
        df_delta = spark2.createDataFrame(
            satirlar_delta,
            ["nctId", "p_gbt_eg", "p_tfidf", "p_metin", "p_fuzyon"],
        )
        (
            df_delta.coalesce(8)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(delta_yolu("tahmin_test_bert"))
        )
        print("data/delta/tahmin_test_bert yazıldı.", flush=True)
    finally:
        spark2.stop()

    gecen = round(time.monotonic() - baslangic, 2)
    ozet = {
        "fuzyon_katsayilar": fuzyon_katsayilar,
        "ablasyon_tablosu": ablasyon_tablosu,
        "bootstrap_model_ga": model_ga,
        "bootstrap_farklar": fark_boot,
        "turkiye_alt_grubu": {"n": int(test_has_tr.sum()), "modeller": turkiye_alt},
        "sure_sn": gecen,
    }
    with OZET_JSON.open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    print(f"\nAdım 9d füzyon ve ablasyon tamamlandı ({gecen:.2f} sn) -> {OZET_JSON}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
