"""
ADIM 6 — Spark MLlib ile Klinik Araştırma Kaybolma Tahmini.
Kapsam:
  - 4 özellik seti ablasyonu: S1 (güvenli, sponsor geçmişsiz), S2 (S1 + sponsor geçmişi),
    S3 (S2 + sızıntılı sz_*), S4 (yalnız sz_*).
  - Modeller: Çoğunluk tabanı, LogisticRegression, RandomForestClassifier, GBTClassifier.
  - Zamansal doğrulama (egitim -> dogrulama hiperparametre + eşik seçimi;
    egitim+dogrulama -> test tek seferlik değerlendirme).
  - Sınıf ağırlıklı vs ağırlıksız kıyaslama, zamansal vs rastgele %70/%30 bölme,
    3 sınıflı model (LR + RF), UNKNOWN duyarlılık analizi, alt grup adalet analizi,
    yorumlanabilirlik (GBT önem + LR odds oranları).
  - Çıktılar: models/mllib_en_iyi, data/delta/tahmin_test_mllib,
    reports/figures/10..14_*.png, data/delta/_adim06_mllib.json.
"""

from __future__ import annotations

import json
import math
import shutil
import sys
import time
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame, functions as F
from sklearn.calibration import calibration_curve
from sklearn.metrics import (
    average_precision_score,
    balanced_accuracy_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_recall_fscore_support,
    roc_auc_score,
    roc_curve,
)

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, kisa_yol, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
CKPT_KOK = DELTA_KOK / "_adim06_ckpt"
MODEL_DIZINI = PROJE_KOKU / "models" / "mllib_en_iyi"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
SONUC_JSON = DELTA_KOK / "_adim06_mllib.json"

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

# Özellik grupları
S1_KAT = [
    "allocation",
    "interventionModel",
    "primaryPurpose",
    "masking",
    "lead_sponsor_class",
    "responsible_party_type",
    "sex",
    "healthy_volunteers",
    "is_fda_regulated_drug",
    "is_fda_regulated_device",
    "oversight_has_dmc",
    "ipd_sharing",
    "ana_alan",
]

S1_SAYISAL = [
    "faz_erken1", "faz_1", "faz_2", "faz_3", "faz_4", "faz_yok",
    "mt_DRUG", "mt_DEVICE", "mt_BIOLOGICAL", "mt_PROCEDURE", "mt_BEHAVIORAL",
    "mt_DIETARY_SUPPLEMENT", "mt_RADIATION", "mt_DIAGNOSTIC_TEST",
    "mt_GENETIC", "mt_COMBINATION_PRODUCT", "mt_OTHER",
    "n_collaborators", "n_arm_groups", "n_interventions",
    "n_primary_outcomes", "n_secondary_outcomes", "n_conditions", "n_keywords",
    "kayit_yili", "geriye_donuk_kayit", "baslangic_bos",
    "ozet_uzunlugu", "uygunluk_uzunlugu",
    "min_age_yil", "max_age_yil", "yas_min_bos", "yas_max_bos",
    "yas_cocuk", "yas_yetiskin", "yas_yasli",
    "ha_neoplasms", "ha_cardiovascular", "ha_nervous_system", "ha_mental",
    "ha_infections", "ha_respiratory", "ha_digestive", "ha_endocrine",
    "ha_nutritional_metabolic", "ha_immune", "ha_urogenital",
    "ha_female_urogenital_preg", "ha_musculoskeletal", "ha_hemic_lymphatic",
    "ha_skin_connective", "ha_eye", "ha_otorhinolaryngologic",
    "ha_stomatognathic", "ha_congenital_neonatal", "ha_wounds_injuries",
    "ha_chemically_induced", "ha_environmental", "ha_pathological_conditions",
    "has_tr_site_d", "has_us_site_d", "tr_tek_ulke_d",
]

SPONSOR_GECMIS = [
    "sponsor_onceki_calisma",
    "sponsor_onceki_bildirme_orani",
    "sponsor_gecmis_yok",
]

SZ_KAT = [
    "sz_enrollment_type",
    "sz_start_date_type",
    "sz_primary_completion_type",
]

SZ_SAYISAL = [
    "sz_enrollment_count",
    "sz_n_locations",
    "sz_n_countries",
    "sz_planlanan_sure_ay",
    "sz_last_update_yil",
]

OZELLIK_SETLERI: dict[str, tuple[list[str], list[str]]] = {
    "S1": (S1_KAT, S1_SAYISAL),
    "S2": (S1_KAT, S1_SAYISAL + SPONSOR_GECMIS),
    "S3": (S1_KAT + SZ_KAT, S1_SAYISAL + SPONSOR_GECMIS + SZ_SAYISAL),
    "S4": (SZ_KAT, SZ_SAYISAL),
}


def hazirla_df(gold: DataFrame) -> DataFrame:
    """Boolean ve sayısal sütunları Imputer/VectorAssembler için double tipine çevirir."""
    df = (
        gold.withColumn("has_tr_site_d", F.col("has_tr_site").cast("double"))
        .withColumn("has_us_site_d", F.col("has_us_site").cast("double"))
        .withColumn("tr_tek_ulke_d", F.col("tr_tek_ulke").cast("double"))
    )
    tum_sayisal = set(S1_SAYISAL + SPONSOR_GECMIS + SZ_SAYISAL)
    for c in tum_sayisal:
        if c not in {"has_tr_site_d", "has_us_site_d", "tr_tek_ulke_d"}:
            df = df.withColumn(c, F.col(c).cast("double"))
    return df


def on_isleme_asamalari(kat_sutunlar: list[str], sayisal_sutunlar: list[str], olcekle: bool) -> tuple[list, str]:
    """Spark ML ön işleme aşamalarını döndürür."""
    asamalar = []
    birlesik_girdiler = []

    if kat_sutunlar:
        idx_cikti = [f"{c}__idx" for c in kat_sutunlar]
        ohe_cikti = [f"{c}__ohe" for c in kat_sutunlar]
        asamalar.append(
            StringIndexer(inputCols=kat_sutunlar, outputCols=idx_cikti, handleInvalid="keep")
        )
        asamalar.append(
            OneHotEncoder(inputCols=idx_cikti, outputCols=ohe_cikti, handleInvalid="keep")
        )
        birlesik_girdiler.extend(ohe_cikti)

    if sayisal_sutunlar:
        imp_cikti = [f"{c}__imp" for c in sayisal_sutunlar]
        asamalar.append(
            Imputer(inputCols=sayisal_sutunlar, outputCols=imp_cikti, strategy="median")
        )
        birlesik_girdiler.extend(imp_cikti)

    asamalar.append(
        VectorAssembler(inputCols=birlesik_girdiler, outputCol="ham_ozellikler", handleInvalid="keep")
    )
    son_sutun = "ham_ozellikler"
    if olcekle:
        asamalar.append(
            StandardScaler(
                inputCol="ham_ozellikler",
                outputCol="ozellikler",
                withStd=True,
                withMean=False,
            )
        )
        son_sutun = "ozellikler"
    return asamalar, son_sutun


def olasilik_ve_etiket_cek(
    pred_df: DataFrame,
    etiket_sutun: str = "etiket",
    nct_sirala: bool = False,
) -> tuple[np.ndarray, np.ndarray]:
    """Tahmin DataFrame'inden y_true ve pozitif sınıf (1) olasılığını numpy dizisi olarak çeker."""
    if nct_sirala:
        satirlar = pred_df.select("nctId", etiket_sutun, "probability").collect()
        satirlar.sort(key=lambda r: r[0])
        y_true = np.array([int(r[1]) for r in satirlar], dtype=np.int32)
        y_prob = np.array([float(r[2][1]) for r in satirlar], dtype=np.float64)
        return y_true, y_prob
    satirlar = pred_df.select(etiket_sutun, "probability").collect()
    y_true = np.array([int(r[0]) for r in satirlar], dtype=np.int32)
    y_prob = np.array([float(r[1][1]) for r in satirlar], dtype=np.float64)
    return y_true, y_prob


def en_iyi_esik_bul(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    """Doğrulama setinde dengeli doğruluğu maksimize eden olasılık eşiğini bulur."""
    en_iyi_t, en_iyi_ba = 0.5, -1.0
    for t in np.linspace(0.05, 0.95, 91):
        ba = balanced_accuracy_score(y_true, (y_prob >= t).astype(int))
        if ba > en_iyi_ba:
            en_iyi_ba = ba
            en_iyi_t = float(t)
    return round(en_iyi_t, 4)


def ikili_metrikler(y_true: np.ndarray, y_prob: np.ndarray, esik: float) -> dict[str, Any]:
    """İkili sınıflandırma için tüm istenen metrikleri hesaplar."""
    y_pred = (y_prob >= esik).astype(int)
    tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()
    roc_auc = float(roc_auc_score(y_true, y_prob)) if len(np.unique(y_true)) == 2 else 0.5
    pr_kayboldu = float(average_precision_score(y_true, y_prob))
    pr_bildirildi = float(average_precision_score(1 - y_true, 1.0 - y_prob))
    dengeli_dog = float(balanced_accuracy_score(y_true, y_pred))
    f1_kayboldu = float(f1_score(y_true, y_pred, pos_label=1, zero_division=0))
    f1_bildirildi = float(f1_score(y_true, y_pred, pos_label=0, zero_division=0))
    brier = float(brier_score_loss(y_true, y_prob))
    fpr = float(fp / (fp + tn)) if (fp + tn) > 0 else 0.0
    return {
        "roc_auc": round(roc_auc, 4),
        "pr_auc_kayboldu": round(pr_kayboldu, 4),
        "pr_auc_bildirildi": round(pr_bildirildi, 4),
        "dengeli_dogruluk": round(dengeli_dog, 4),
        "f1_kayboldu": round(f1_kayboldu, 4),
        "f1_bildirildi": round(f1_bildirildi, 4),
        "brier": round(brier, 4),
        "esik": round(esik, 4),
        "fpr": round(fpr, 4),
        "karisiklik": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
    }


def ozellik_adlarini_coz(donusturulmus_df: DataFrame, vec_sutun: str) -> list[str]:
    """VectorAssembler meta verisinden okunur özellik adlarını (kat=DEĞER) çıkarır."""
    meta = donusturulmus_df.schema[vec_sutun].metadata
    attrs = meta.get("ml_attr", {}).get("attrs", {})
    parcalar: list[tuple[int, str]] = []
    for _, liste in attrs.items():
        for oge in liste:
            ad = oge["name"]
            ad = ad.replace("__ohe_", "=").replace("__imp", "")
            parcalar.append((int(oge["idx"]), ad))
    parcalar.sort(key=lambda x: x[0])
    return [ad for _, ad in parcalar]


def agirlik_sutunu_ekle(df: DataFrame, etiket_sutun: str = "etiket") -> DataFrame:
    """Sınıf frekansıyla ters orantılı dengeli sınıf ağırlığı sütunu ekler."""
    sayim = {
        int(r[0]): int(r[1])
        for r in df.groupBy(etiket_sutun).count().collect()
    }
    toplam = sum(sayim.values())
    w0 = toplam / (2.0 * sayim[0])
    w1 = toplam / (2.0 * sayim[1])
    return df.withColumn(
        "sinif_agirligi",
        F.when(F.col(etiket_sutun) == 1, F.lit(w1)).otherwise(F.lit(w0)),
    )


def model_olustur(aile: str, params: dict[str, Any], ozellik_sutun: str, agirlik_sutun: str | None = None):
    """Verilen aile ve hiperparametrelere göre Spark ML sınıflandırıcı döndürür."""
    ortak: dict[str, Any] = {"featuresCol": ozellik_sutun, "labelCol": "etiket"}
    if agirlik_sutun:
        ortak["weightCol"] = agirlik_sutun

    if aile == "LR":
        return LogisticRegression(
            **ortak,
            maxIter=100,
            regParam=params["regParam"],
            elasticNetParam=params["elasticNetParam"],
        )
    if aile == "RF":
        return RandomForestClassifier(
            **ortak,
            numTrees=params["numTrees"],
            maxDepth=params["maxDepth"],
            subsamplingRate=0.8,
            featureSubsetStrategy="sqrt",
            cacheNodeIds=True,
            maxMemoryInMB=512,
            checkpointInterval=25,
            seed=42,
        )
    if aile == "GBT":
        return GBTClassifier(
            **ortak,
            maxIter=params["maxIter"],
            maxDepth=params["maxDepth"],
            stepSize=0.1,
            subsamplingRate=0.8,
            cacheNodeIds=True,
            maxMemoryInMB=512,
            checkpointInterval=25,
            seed=42,
        )
    raise ValueError(f"Bilinmeyen model ailesi: {aile}")


IZGARALAR: dict[str, list[dict[str, Any]]] = {
    "LR": [
        {"regParam": r, "elasticNetParam": e}
        for r in [0.001, 0.01, 0.1]
        for e in [0.0, 0.5]
    ],
    "RF": [
        {"numTrees": n, "maxDepth": d}
        for n in [100, 200]
        for d in [8, 12]
    ],
    "GBT": [
        {"maxIter": m, "maxDepth": d}
        for m in [50, 100]
        for d in [5, 7]
    ],
}


def main() -> int:
    baslangic = time.monotonic()
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)
    MODEL_DIZINI.parent.mkdir(parents=True, exist_ok=True)
    CKPT_KOK.mkdir(parents=True, exist_ok=True)

    spark = spark_oturumu_olustur(
        uygulama_adi="Adim06_MLlib",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        # GBT/RF 100 iterasyonda DAG büyümesini önlemek için checkpoint dizini
        ckpt_dir = PROJE_KOKU / "data" / "_spark_tmp" / "mllib_ckpt"
        ckpt_dir.mkdir(parents=True, exist_ok=True)
        spark.sparkContext.setCheckpointDir(kisa_yol(ckpt_dir))

        gold_ham = spark.read.format("delta").load(delta_yolu("gold_features"))
        gold_tum = hazirla_df(gold_ham)

        ana_df = gold_tum.filter(F.col("etiket").isNotNull()).repartition(20).cache()
        egitim_df = ana_df.filter(F.col("bolum") == "egitim").repartition(20).cache()
        dogrulama_df = ana_df.filter(F.col("bolum") == "dogrulama").repartition(20).cache()
        eg_dog_df = ana_df.filter(F.col("bolum").isin(["egitim", "dogrulama"])).repartition(20).cache()
        test_df = ana_df.filter(F.col("bolum") == "test").repartition(20).cache()

        n_eg = egitim_df.count()
        n_dog = dogrulama_df.count()
        n_test = test_df.count()
        print(f"Ana evren (etiketli): egitim={n_eg:,}, dogrulama={n_dog:,}, test={n_test:,}")

        # Çoğunluk sınıfı tabanı (sabit olasılık = eğitim+doğrulama pozitif oranı)
        y_test_satir = test_df.select("nctId", "etiket").collect()
        y_test_satir.sort(key=lambda r: r["nctId"])
        test_nct_sirali = [r["nctId"] for r in y_test_satir]
        y_test_gercek = np.array([int(r["etiket"]) for r in y_test_satir], dtype=np.int32)
        p_cogunluk = float(eg_dog_df.agg(F.avg("etiket")).collect()[0][0])
        cogunluk_metrik = ikili_metrikler(
            y_test_gercek, np.full_like(y_test_gercek, p_cogunluk, dtype=float), esik=0.5
        )
        print(f"Çoğunluk tabanı -> test ROC-AUC={cogunluk_metrik['roc_auc']}, Brier={cogunluk_metrik['brier']}")

        # ------------------------------------------------------------------
        # 1. Ablasyon: S1, S2, S3, S4 × {LR, RF, GBT} (model bazlı checkpoint'li)
        # ------------------------------------------------------------------
        tum_sonuclar: list[dict[str, Any]] = []
        set_en_iyileri: dict[str, dict[str, Any]] = {}
        set_test_tahminleri: dict[str, tuple[np.ndarray, np.ndarray, str]] = {}
        gbt_onem_ilk20: list[dict[str, Any]] = []
        lr_poz_ilk20: list[dict[str, Any]] = []
        lr_neg_ilk20: list[dict[str, Any]] = []
        s2_en_iyi_aile: str = "GBT"
        s2_en_iyi_params: dict[str, Any] = {}
        s2_en_iyi_esik: float = 0.5

        tahmin_satirlari_delta = []

        for set_adi, (kat_cols, say_cols) in OZELLIK_SETLERI.items():
            print(f"\n=== Özellik Seti: {set_adi} (kat={len(kat_cols)}, say={len(say_cols)}) ===", flush=True)

            # Bu set için hangi aileler henüz tamamlanmamış?
            eksik_aileler = [
                a for a in ["LR", "RF", "GBT"]
                if not (CKPT_KOK / f"{set_adi}_{a}.json").exists()
                or not (CKPT_KOK / f"{set_adi}_{a}_pt.npy").exists()
            ]
            # S2'de model diske yazılmamışsa yeniden üretmek gerekmez ama kontrol et
            eg_agac = dog_agac = eg_lr = dog_lr = None
            vec_agac = vec_lr = ""

            if any(a in eksik_aileler for a in ["RF", "GBT"]):
                asama_agac, vec_agac = on_isleme_asamalari(kat_cols, say_cols, olcekle=False)
                pre_agac_eg = Pipeline(stages=asama_agac).fit(egitim_df)
                eg_agac = pre_agac_eg.transform(egitim_df).select("nctId", "etiket", vec_agac).cache()
                dog_agac = pre_agac_eg.transform(dogrulama_df).select("nctId", "etiket", vec_agac).cache()
                eg_agac.count()
                dog_agac.count()

            if "LR" in eksik_aileler:
                asama_lr, vec_lr = on_isleme_asamalari(kat_cols, say_cols, olcekle=True)
                pre_lr_eg = Pipeline(stages=asama_lr).fit(egitim_df)
                eg_lr = pre_lr_eg.transform(egitim_df).select("nctId", "etiket", vec_lr).cache()
                dog_lr = pre_lr_eg.transform(dogrulama_df).select("nctId", "etiket", vec_lr).cache()
                eg_lr.count()
                dog_lr.count()

            en_iyi_set_auc = -1.0

            for aile in ["LR", "RF", "GBT"]:
                ckpt_json = CKPT_KOK / f"{set_adi}_{aile}.json"
                ckpt_pt = CKPT_KOK / f"{set_adi}_{aile}_pt.npy"

                if ckpt_json.exists() and ckpt_pt.exists():
                    with ckpt_json.open("r", encoding="utf-8") as f:
                        veri = json.load(f)
                    kayit = veri["kayit"]
                    pt = np.load(ckpt_pt)
                    yt = y_test_gercek
                    if set_adi == "S2" and aile == "LR":
                        lr_poz_ilk20 = veri.get("lr_poz_ilk20", [])
                        lr_neg_ilk20 = veri.get("lr_neg_ilk20", [])
                    if set_adi == "S2" and aile == "GBT":
                        gbt_onem_ilk20 = veri.get("gbt_onem_ilk20", [])
                    tum_sonuclar.append(kayit)
                    print(
                        f"  {set_adi} | {aile:<3} | [CKPT] val_AUC={kayit['dogrulama_roc_auc']:.4f} | "
                        f"TEST ROC={kayit['roc_auc']:.4f} PR(bild)={kayit['pr_auc_bildirildi']:.4f} "
                        f"BalAcc={kayit['dengeli_dogruluk']:.4f} Brier={kayit['brier']:.4f}",
                        flush=True,
                    )
                    if kayit["roc_auc"] > en_iyi_set_auc:
                        en_iyi_set_auc = kayit["roc_auc"]
                        set_en_iyileri[set_adi] = kayit
                        set_test_tahminleri[set_adi] = (yt, pt, aile)
                        if set_adi == "S2":
                            s2_en_iyi_aile = aile
                            s2_en_iyi_params = kayit["en_iyi_params"]
                            s2_en_iyi_esik = kayit["esik"]
                    continue

                t_aile0 = time.monotonic()
                tr_hazir = eg_lr if aile == "LR" else eg_agac
                val_hazir = dog_lr if aile == "LR" else dog_agac
                vec_col = vec_lr if aile == "LR" else vec_agac

                en_iyi_val_auc = -1.0
                en_iyi_p: dict[str, Any] = {}
                en_iyi_tau = 0.5

                # Hızlandırma (Claude): S3/S4 yalnız sızıntı ablasyonu içindir; ızgara aramasını
                # tekrarlamak yerine aynı ailenin S2'de seçilen hiperparametreleri kullanılır.
                izgara = IZGARALAR[aile]
                s2_ckpt = CKPT_KOK / f"S2_{aile}.json"
                if set_adi in ("S3", "S4") and s2_ckpt.exists():
                    with s2_ckpt.open("r", encoding="utf-8") as f:
                        izgara = [json.load(f)["kayit"]["en_iyi_params"]]
                    print(f"  {set_adi} | {aile:<3} | S2 hiperparametreleri kullanılıyor: {izgara[0]}", flush=True)

                for params in izgara:
                    clf = model_olustur(aile, params, vec_col)
                    m = clf.fit(tr_hazir)
                    yv, pv = olasilik_ve_etiket_cek(m.transform(val_hazir))
                    v_auc = float(roc_auc_score(yv, pv))
                    if v_auc > en_iyi_val_auc:
                        en_iyi_val_auc = v_auc
                        en_iyi_p = params
                        en_iyi_tau = en_iyi_esik_bul(yv, pv)

                # Seçilen hiperparametrelerle eğitim+doğrulama üzerinde tam Pipeline olarak yeniden eğit
                asamalar_tam, vec_tam = on_isleme_asamalari(kat_cols, say_cols, olcekle=(aile == "LR"))
                clf_tam = model_olustur(aile, en_iyi_p, vec_tam)
                tam_pipe = Pipeline(stages=asamalar_tam + [clf_tam]).fit(eg_dog_df)
                test_pred = tam_pipe.transform(test_df)
                yt, pt = olasilik_ve_etiket_cek(test_pred, nct_sirala=True)
                metrik = ikili_metrikler(yt, pt, esik=en_iyi_tau)
                sure_aile = round(time.monotonic() - t_aile0, 2)

                kayit = {
                    "ozellik_seti": set_adi,
                    "model": aile,
                    "en_iyi_params": en_iyi_p,
                    "dogrulama_roc_auc": round(en_iyi_val_auc, 4),
                    "sure_sn": sure_aile,
                    **metrik,
                }
                tum_sonuclar.append(kayit)
                print(
                    f"  {set_adi} | {aile:<3} | val_AUC={en_iyi_val_auc:.4f} | "
                    f"TEST ROC={metrik['roc_auc']:.4f} PR(bild)={metrik['pr_auc_bildirildi']:.4f} "
                    f"BalAcc={metrik['dengeli_dogruluk']:.4f} Brier={metrik['brier']:.4f} "
                    f"({sure_aile:.1f}s) params={en_iyi_p}",
                    flush=True,
                )

                ek_ckpt: dict[str, Any] = {}
                # Yorumlanabilirlik için S2 LR ve S2 GBT çıktılarını hemen çıkar ve checkpoint'e yaz
                if set_adi == "S2" and aile == "LR":
                    lr_adlar = ozellik_adlarini_coz(test_pred, "ham_ozellikler")
                    katsayilar = tam_pipe.stages[-1].coefficients.toArray()
                    ciftler_lr = [
                        (lr_adlar[i], float(katsayilar[i]), float(math.exp(max(-10.0, min(10.0, katsayilar[i])))))
                        for i in range(len(lr_adlar))
                        if abs(katsayilar[i]) > 1e-9
                    ]
                    ciftler_lr.sort(key=lambda x: -x[1])
                    lr_poz_ilk20 = [
                        {"ozellik": a, "katsayi": round(k, 4), "odds_orani": round(o, 4)}
                        for a, k, o in ciftler_lr[:20]
                    ]
                    ciftler_lr.sort(key=lambda x: x[1])
                    lr_neg_ilk20 = [
                        {"ozellik": a, "katsayi": round(k, 4), "odds_orani": round(o, 4)}
                        for a, k, o in ciftler_lr[:20]
                    ]
                    ek_ckpt["lr_poz_ilk20"] = lr_poz_ilk20
                    ek_ckpt["lr_neg_ilk20"] = lr_neg_ilk20

                if set_adi == "S2" and aile == "GBT":
                    gbt_adlar = ozellik_adlarini_coz(test_pred, "ham_ozellikler")
                    onemler = tam_pipe.stages[-1].featureImportances.toArray()
                    sirali_idx = np.argsort(onemler)[::-1][:20]
                    gbt_onem_ilk20 = [
                        {"ozellik": gbt_adlar[i], "onem": round(float(onemler[i]), 5)}
                        for i in sirali_idx
                    ]
                    ek_ckpt["gbt_onem_ilk20"] = gbt_onem_ilk20

                # Checkpoint kaydet
                np.save(ckpt_pt, pt)
                with ckpt_json.open("w", encoding="utf-8") as f:
                    json.dump({"kayit": kayit, **ek_ckpt}, f, ensure_ascii=False, indent=2)

                if metrik["roc_auc"] > en_iyi_set_auc:
                    en_iyi_set_auc = metrik["roc_auc"]
                    set_en_iyileri[set_adi] = kayit
                    set_test_tahminleri[set_adi] = (yt, pt, aile)
                    if set_adi == "S2":
                        s2_en_iyi_aile = aile
                        s2_en_iyi_params = en_iyi_p
                        s2_en_iyi_esik = en_iyi_tau
                        if MODEL_DIZINI.exists():
                            shutil.rmtree(MODEL_DIZINI)
                        MODEL_DIZINI.mkdir(parents=True, exist_ok=True)
                        tam_pipe.write().overwrite().save(kisa_yol(MODEL_DIZINI))
                        print(f"  -> En iyi S2 modeli diske kaydedildi: {MODEL_DIZINI} ({aile})", flush=True)

            if eg_agac is not None:
                eg_agac.unpersist()
                dog_agac.unpersist()
            if eg_lr is not None:
                eg_lr.unpersist()
                dog_lr.unpersist()

            # Her özellik setinin en iyi modelinin test tahminlerini Delta'ya yazmak için topla
            yt_best, pt_best, aile_best = set_test_tahminleri[set_adi]
            for nid, y_v, p_v in zip(test_nct_sirali, yt_best.tolist(), pt_best.tolist()):
                tahmin_satirlari_delta.append((nid, float(p_v), int(y_v), aile_best, set_adi))

        # Test tahminlerini Delta'ya kaydet
        tahmin_df = spark.createDataFrame(
            tahmin_satirlari_delta,
            ["nctId", "olasilik", "etiket", "model", "ozellik_seti"],
        )
        (
            tahmin_df.coalesce(8)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(delta_yolu("tahmin_test_mllib"))
        )

        # ------------------------------------------------------------------
        # 2. Sınıf ağırlıklı (weightCol) vs ağırlıksız (en iyi S2 ailesi)
        # ------------------------------------------------------------------
        print(f"\n=== 2. Sınıf Ağırlığı Karşılaştırması (S2, {s2_en_iyi_aile}) ===", flush=True)
        s2_kat, s2_say = OZELLIK_SETLERI["S2"]
        ckpt_w = CKPT_KOK / "extra_agirlikli.json"
        if ckpt_w.exists():
            with ckpt_w.open("r", encoding="utf-8") as f:
                agirlikli_metrik = json.load(f)
            print("  [CKPT] Sınıf ağırlıklı sonuç yüklendi.", flush=True)
        else:
            as_w, vec_w = on_isleme_asamalari(s2_kat, s2_say, olcekle=(s2_en_iyi_aile == "LR"))
            eg_w = agirlik_sutunu_ekle(egitim_df)
            eg_dog_w = agirlik_sutunu_ekle(eg_dog_df)
            m_w_val = Pipeline(stages=as_w + [model_olustur(s2_en_iyi_aile, s2_en_iyi_params, vec_w, "sinif_agirligi")]).fit(eg_w)
            yvw, pvw = olasilik_ve_etiket_cek(m_w_val.transform(dogrulama_df))
            tau_w = en_iyi_esik_bul(yvw, pvw)
            m_w_tam = Pipeline(stages=as_w + [model_olustur(s2_en_iyi_aile, s2_en_iyi_params, vec_w, "sinif_agirligi")]).fit(eg_dog_w)
            ytw, ptw = olasilik_ve_etiket_cek(m_w_tam.transform(test_df), nct_sirala=True)
            agirlikli_metrik = ikili_metrikler(ytw, ptw, esik=tau_w)
            with ckpt_w.open("w", encoding="utf-8") as f:
                json.dump(agirlikli_metrik, f, ensure_ascii=False, indent=2)
        print(
            f"  Ağırlıksız -> ROC={set_en_iyileri['S2']['roc_auc']}, PR(bild)={set_en_iyileri['S2']['pr_auc_bildirildi']}, Brier={set_en_iyileri['S2']['brier']}\n"
            f"  Ağırlıklı  -> ROC={agirlikli_metrik['roc_auc']}, PR(bild)={agirlikli_metrik['pr_auc_bildirildi']}, Brier={agirlikli_metrik['brier']}",
            flush=True,
        )

        # ------------------------------------------------------------------
        # 3. Zamansal vs Rastgele %70/%30 Bölme Karşılaştırması (S2, en iyi aile)
        # ------------------------------------------------------------------
        print(f"\n=== 3. Zamansal vs Rastgele %70/%30 Bölme (S2, {s2_en_iyi_aile}) ===", flush=True)
        ckpt_r = CKPT_KOK / "extra_rastgele.json"
        if ckpt_r.exists():
            with ckpt_r.open("r", encoding="utf-8") as f:
                rastgele_metrik = json.load(f)
            print("  [CKPT] Rastgele bölme sonucu yüklendi.", flush=True)
        else:
            r_eg, r_test = ana_df.randomSplit([0.7, 0.3], seed=42)
            as_r, vec_r = on_isleme_asamalari(s2_kat, s2_say, olcekle=(s2_en_iyi_aile == "LR"))
            m_rand = Pipeline(stages=as_r + [model_olustur(s2_en_iyi_aile, s2_en_iyi_params, vec_r)]).fit(r_eg)
            ytr, ptr = olasilik_ve_etiket_cek(m_rand.transform(r_test))
            tau_r = en_iyi_esik_bul(ytr, ptr)
            rastgele_metrik = ikili_metrikler(ytr, ptr, esik=tau_r)
            with ckpt_r.open("w", encoding="utf-8") as f:
                json.dump(rastgele_metrik, f, ensure_ascii=False, indent=2)
        print(
            f"  Zamansal -> ROC={set_en_iyileri['S2']['roc_auc']}, PR(bild)={set_en_iyileri['S2']['pr_auc_bildirildi']}\n"
            f"  Rastgele -> ROC={rastgele_metrik['roc_auc']}, PR(bild)={rastgele_metrik['pr_auc_bildirildi']}",
            flush=True,
        )

        # ------------------------------------------------------------------
        # 4. Üç Sınıflı Model (etiket_uclu: LR multinomial + RF, S2)
        # ------------------------------------------------------------------
        print("\n=== 4. Üç Sınıflı Model (etiket_uclu, S2) ===", flush=True)
        ckpt_u = CKPT_KOK / "extra_uclu.json"
        if ckpt_u.exists():
            with ckpt_u.open("r", encoding="utf-8") as f:
                uclu_sonuclar = json.load(f)
            print("  [CKPT] Üç sınıflı sonuç yüklendi.", flush=True)
        else:
            uclu_sonuclar = {}
            for u_ad, olcekle_u in [("LR_multinomial", True), ("RF_uclu", False)]:
                as_u, vec_u = on_isleme_asamalari(s2_kat, s2_say, olcekle=olcekle_u)
                if u_ad == "LR_multinomial":
                    clf_u = LogisticRegression(
                        featuresCol=vec_u, labelCol="etiket_uclu", family="multinomial",
                        maxIter=100, regParam=0.01, elasticNetParam=0.0
                    )
                else:
                    clf_u = RandomForestClassifier(
                        featuresCol=vec_u, labelCol="etiket_uclu", numTrees=100, maxDepth=12,
                        subsamplingRate=0.8, featureSubsetStrategy="sqrt",
                        cacheNodeIds=True, maxMemoryInMB=512, checkpointInterval=25, seed=42
                    )
                m_u = Pipeline(stages=as_u + [clf_u]).fit(eg_dog_df)
                sat_u = m_u.transform(test_df).select("etiket_uclu", "prediction").collect()
                yu = np.array([int(r[0]) for r in sat_u])
                pu = np.array([int(r[1]) for r in sat_u])
                prec, rec, f1s, supp = precision_recall_fscore_support(yu, pu, labels=[0, 1, 2], zero_division=0)
                makro_f1 = float(f1_score(yu, pu, average="macro", zero_division=0))
                uclu_sonuclar[u_ad] = {
                    "makro_f1": round(makro_f1, 4),
                    "siniflar": {
                        ad: {
                            "kesinlik": round(float(prec[i]), 4),
                            "duyarlilik": round(float(rec[i]), 4),
                            "f1": round(float(f1s[i]), 4),
                            "destek": int(supp[i]),
                        }
                        for i, ad in enumerate(["bildirildi_0", "erken_sonlanma_1", "sonucsuz_tamamlanma_2"])
                    },
                }
                print(f"  {u_ad}: makro_F1={makro_f1:.4f} | F1={np.round(f1s, 4).tolist()}", flush=True)
            with ckpt_u.open("w", encoding="utf-8") as f:
                json.dump(uclu_sonuclar, f, ensure_ascii=False, indent=2)

        # ------------------------------------------------------------------
        # 5. Duyarlılık Analizi: etiket_unknown_dahil (S2, en iyi aile)
        # ------------------------------------------------------------------
        print(f"\n=== 5. UNKNOWN Dahil Duyarlılık Analizi (S2, {s2_en_iyi_aile}) ===", flush=True)
        ckpt_unk = CKPT_KOK / "extra_unknown.json"
        if ckpt_unk.exists():
            with ckpt_unk.open("r", encoding="utf-8") as f:
                unknown_metrik = json.load(f)
            print("  [CKPT] UNKNOWN duyarlılık sonucu yüklendi.", flush=True)
        else:
            unk_eg = gold_tum.filter(F.col("bolum") == "egitim").withColumn("etiket", F.col("etiket_unknown_dahil"))
            unk_dog = gold_tum.filter(F.col("bolum") == "dogrulama").withColumn("etiket", F.col("etiket_unknown_dahil"))
            unk_eg_dog = gold_tum.filter(F.col("bolum").isin(["egitim", "dogrulama"])).withColumn("etiket", F.col("etiket_unknown_dahil"))
            unk_test = gold_tum.filter(F.col("bolum") == "test").withColumn("etiket", F.col("etiket_unknown_dahil"))

            as_unk, vec_unk = on_isleme_asamalari(s2_kat, s2_say, olcekle=(s2_en_iyi_aile == "LR"))
            m_unk_v = Pipeline(stages=as_unk + [model_olustur(s2_en_iyi_aile, s2_en_iyi_params, vec_unk)]).fit(unk_eg)
            yvu, pvu = olasilik_ve_etiket_cek(m_unk_v.transform(unk_dog))
            tau_unk = en_iyi_esik_bul(yvu, pvu)
            m_unk_t = Pipeline(stages=as_unk + [model_olustur(s2_en_iyi_aile, s2_en_iyi_params, vec_unk)]).fit(unk_eg_dog)
            ytu, ptu = olasilik_ve_etiket_cek(m_unk_t.transform(unk_test))
            unknown_metrik = ikili_metrikler(ytu, ptu, esik=tau_unk)
            unknown_metrik["test_n"] = int(len(ytu))
            with ckpt_unk.open("w", encoding="utf-8") as f:
                json.dump(unknown_metrik, f, ensure_ascii=False, indent=2)
        print(
            f"  UNKNOWN dahil test (N={unknown_metrik.get('test_n', '?')}) -> ROC={unknown_metrik['roc_auc']}, "
            f"PR(bild)={unknown_metrik['pr_auc_bildirildi']}, BalAcc={unknown_metrik['dengeli_dogruluk']}",
            flush=True,
        )

        # ------------------------------------------------------------------
        # 6. Alt Grup Performansı (Adalet / Etik, S2 en iyi model, test seti)
        # ------------------------------------------------------------------
        print("\n=== 6. Alt Grup Performansı (Test Seti, S2 En İyi Model) ===", flush=True)
        yt_s2, pt_s2, _ = set_test_tahminleri["S2"]
        alt_meta = (
            test_df.select("nctId", "has_tr_site", "has_us_site", "lead_sponsor_class", "ana_alan")
            .toPandas()
            .sort_values("nctId")
            .reset_index(drop=True)
        )
        alt_meta["y"] = yt_s2
        alt_meta["p"] = pt_s2

        alt_grup_sonuclari: list[dict[str, Any]] = []

        def alt_grup_ekle(boyut_ad: str, deger_ad: str, sub: pd.DataFrame) -> None:
            m = ikili_metrikler(sub["y"].to_numpy(), sub["p"].to_numpy(), esik=s2_en_iyi_esik)
            alt_grup_sonuclari.append(
                {
                    "boyut": boyut_ad,
                    "grup": deger_ad,
                    "n": int(len(sub)),
                    "gercek_kayboldu_orani": round(100.0 * float(sub["y"].mean()), 2),
                    "roc_auc": m["roc_auc"],
                    "pr_auc_bildirildi": m["pr_auc_bildirildi"],
                    "fpr": m["fpr"],
                    "dengeli_dogruluk": m["dengeli_dogruluk"],
                }
            )

        for v in [True, False]:
            alt_grup_ekle("has_tr_site", str(v), alt_meta[alt_meta["has_tr_site"] == v])
        for v in [True, False]:
            alt_grup_ekle("has_us_site", str(v), alt_meta[alt_meta["has_us_site"] == v])
        for sp, grp in alt_meta.groupby("lead_sponsor_class"):
            if len(grp) >= 500:
                alt_grup_ekle("lead_sponsor_class", str(sp), grp)
        ilk6_alan = (
            alt_meta[alt_meta["ana_alan"] != "BILINMIYOR"]["ana_alan"]
            .value_counts()
            .head(6)
            .index.tolist()
        )
        for al in ilk6_alan:
            alt_grup_ekle("ana_alan", str(al), alt_meta[alt_meta["ana_alan"] == al])

        # ------------------------------------------------------------------
        # 7. Yorumlanabilirlik (S2 LR ve GBT checkpoint'lerinden hazır)
        # ------------------------------------------------------------------
        print(
            f"\n=== 7. Yorumlanabilirlik: GBT ilk {len(gbt_onem_ilk20)} önem, "
            f"LR +{len(lr_poz_ilk20)} / -{len(lr_neg_ilk20)} katsayı ===",
            flush=True,
        )
        # Kaydedilen en iyi S2 PipelineModel'in yüklenebilirliğini doğrula
        if MODEL_DIZINI.exists():
            _yuklenen = PipelineModel.load(kisa_yol(MODEL_DIZINI))
            print(f"  Model yeniden yükleme doğrulandı: {len(_yuklenen.stages)} aşama", flush=True)

        # ------------------------------------------------------------------
        # 8. Grafikler (10..14)
        # ------------------------------------------------------------------
        print("\n=== 8. Grafikler Üretiliyor (10..14) ===")
        # Grafik 10: ROC ve PR (azınlık = bildirildi) eğrileri — S1, S2, S3, S4 en iyi modeller
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.5, 5.2))
        renk_set = {"S1": "#2b6cb0", "S2": "#1f4e79", "S3": "#c0392b", "S4": "#e67e22"}
        stil_set = {"S1": "-", "S2": "-", "S3": "--", "S4": ":"}
        for s_ad in ["S1", "S2", "S3", "S4"]:
            yt_s, pt_s, mdl_ad = set_test_tahminleri[s_ad]
            fpr_v, tpr_v, _ = roc_curve(yt_s, pt_s)
            auc_v = roc_auc_score(yt_s, pt_s)
            ax1.plot(
                fpr_v, tpr_v, linestyle=stil_set[s_ad], linewidth=2.2, color=renk_set[s_ad],
                label=f"{s_ad} ({mdl_ad}, AUC={auc_v:.3f})"
            )
            prec_v, rec_v, _ = precision_recall_curve(1 - yt_s, 1.0 - pt_s)
            ap_v = average_precision_score(1 - yt_s, 1.0 - pt_s)
            ax2.plot(
                rec_v, prec_v, linestyle=stil_set[s_ad], linewidth=2.2, color=renk_set[s_ad],
                label=f"{s_ad} ({mdl_ad}, PR-AUC={ap_v:.3f})"
            )
        ax1.plot([0, 1], [0, 1], "k--", alpha=0.35)
        ax1.set_title("Test ROC Eğrileri (S1–S4 En İyi Modeller)")
        ax1.set_xlabel("Yanlış Pozitif Oranı (FPR)")
        ax1.set_ylabel("Doğru Pozitif Oranı (TPR)")
        ax1.legend(loc="lower right", fontsize=8.5)

        taban_bild = float((1 - y_test_gercek).mean())
        ax2.axhline(taban_bild, color="k", linestyle="--", alpha=0.35, label=f"Taban ({taban_bild:.3f})")
        ax2.set_title("Test PR Eğrileri — Azınlık Sınıf (Bildirildi = 0)")
        ax2.set_xlabel("Duyarlılık (Recall — Bildirildi)")
        ax2.set_ylabel("Kesinlik (Precision — Bildirildi)")
        ax2.legend(loc="upper right", fontsize=8.5)
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "10_roc_pr_egrileri.png")
        plt.close(fig)

        # Grafik 11: GBT İlk 20 Özellik Önemi (S2)
        if gbt_onem_ilk20:
            pdf_on = pd.DataFrame(gbt_onem_ilk20)[::-1]
            fig, ax = plt.subplots(figsize=(10.5, 6.8))
            bars = ax.barh(pdf_on["ozellik"], pdf_on["onem"], color="#1f4e79", height=0.68)
            for b in bars:
                ax.text(b.get_width() + 0.003, b.get_y() + b.get_height() / 2, f"{b.get_width():.3f}", va="center", fontsize=8)
            ax.set_xlim(0, pdf_on["onem"].max() * 1.18)
            ax.set_xlabel("GBT Özellik Önemi (Gain Payı)")
            ax.set_title("S2 (Sızıntısız + Sponsor Geçmişi) GBT İlk 20 Özellik Önemi")
            fig.tight_layout()
            fig.savefig(GRAFIK_DIZINI / "11_ozellik_onemi.png")
            plt.close(fig)

        # Grafik 12: Sızıntı Ablasyonu (S1, S2, S3, S4 -> ROC-AUC & PR-AUC bildirildi)
        fig, ax = plt.subplots(figsize=(9.2, 5.2))
        x = np.arange(4)
        w = 0.34
        setler_sira = ["S1", "S2", "S3", "S4"]
        roc_vals = [set_en_iyileri[s]["roc_auc"] for s in setler_sira]
        prb_vals = [set_en_iyileri[s]["pr_auc_bildirildi"] for s in setler_sira]
        b1 = ax.bar(x - w / 2, roc_vals, width=w, color="#1f4e79", label="Test ROC-AUC")
        b2 = ax.bar(x + w / 2, prb_vals, width=w, color="#c0392b", label="Test PR-AUC (Bildirildi)")
        for b in list(b1) + list(b2):
            ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 0.012, f"{b.get_height():.3f}", ha="center", va="bottom", fontsize=8.5, fontweight="bold")
        ax.set_xticks(x)
        ax.set_xticklabels([
            "S1\n(Güvenli,\ngeçmişsiz)",
            "S2\n(S1 + sponsor\ngeçmişi)",
            "S3\n(S2 + sızıntılı\nsz_*)",
            "S4\n(Yalnız\nsz_*)",
        ])
        ax.set_ylim(0, 1.08)
        ax.set_ylabel("Skor")
        ax.set_title("Özellik Seti ve Sızıntı Ablasyonu (Test Seti, En İyi Modeller)")
        ax.legend(frameon=True, loc="upper right")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "12_sizinti_ablasyonu.png")
        plt.close(fig)

        # Grafik 13: Kalibrasyon (Güvenilirlik Eğrisi, 10 kova, S1 vs S2 vs S3)
        fig, ax = plt.subplots(figsize=(7.5, 6.0))
        ax.plot([0, 1], [0, 1], "k--", alpha=0.45, label="Mükemmel Kalibrasyon")
        for s_ad in ["S1", "S2", "S3"]:
            yt_s, pt_s, mdl_ad = set_test_tahminleri[s_ad]
            frac_pos, mean_pred = calibration_curve(yt_s, pt_s, n_bins=10, strategy="uniform")
            br = brier_score_loss(yt_s, pt_s)
            ax.plot(mean_pred, frac_pos, "o-", linewidth=2.2, color=renk_set[s_ad], label=f"{s_ad} ({mdl_ad}, Brier={br:.3f})")
        ax.set_xlabel("Ortalama Tahmin Edilen Kaybolma Olasılığı")
        ax.set_ylabel("Gerçekleşen Kaybolma Oranı")
        ax.set_title("Kalibrasyon (Güvenilirlik) Eğrisi — Test Seti (10 Kova)")
        ax.legend(loc="upper left", frameon=True)
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "13_kalibrasyon.png")
        plt.close(fig)

        # Grafik 14: Alt Grup Performansı (ROC-AUC ve FPR)
        pdf_ag = pd.DataFrame(alt_grup_sonuclari)
        pdf_ag["etiket_ad"] = pdf_ag["boyut"] + ": " + pdf_ag["grup"]
        pdf_ag = pdf_ag.sort_values("roc_auc", ascending=True)
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 6.2), sharey=True)
        y_pos = np.arange(len(pdf_ag))
        ax1.barh(y_pos, pdf_ag["roc_auc"], color="#1f4e79", height=0.65)
        for i, v in enumerate(pdf_ag["roc_auc"]):
            ax1.text(v + 0.01, i, f"{v:.3f}", va="center", fontsize=8)
        ax1.set_yticks(y_pos)
        ax1.set_yticklabels(pdf_ag["etiket_ad"], fontsize=8.5)
        ax1.set_xlim(0.4, 1.02)
        ax1.set_xlabel("Test ROC-AUC")
        ax1.set_title("Alt Grup ROC-AUC (S2 En İyi Model)")

        ax2.barh(y_pos, pdf_ag["fpr"], color="#c0392b", height=0.65)
        for i, v in enumerate(pdf_ag["fpr"]):
            ax2.text(v + 0.01, i, f"{v:.3f}", va="center", fontsize=8)
        ax2.set_xlim(0, 1.05)
        ax2.set_xlabel("Yanlış Pozitif Oranı (FPR — Bildirecek Çalışmaya 'Kaybolur' Deme)")
        ax2.set_title("Alt Grup Yanlış Pozitif Oranı (Adalet Denetimi)")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "14_alt_grup_performans.png")
        plt.close(fig)

        gecen_sn = round(time.monotonic() - baslangic, 2)
        cikti = {
            "bolum_boyutlari": {"egitim": n_eg, "dogrulama": n_dog, "test": n_test},
            "cogunluk_tabani": cogunluk_metrik,
            "tum_modeller": tum_sonuclar,
            "set_en_iyileri": set_en_iyileri,
            "s2_en_iyi_aile": s2_en_iyi_aile,
            "s2_en_iyi_params": s2_en_iyi_params,
            "s2_agirlikli": agirlikli_metrik,
            "s2_rastgele_70_30": rastgele_metrik,
            "uclu_siniflandirma": uclu_sonuclar,
            "unknown_duyarlilik": unknown_metrik,
            "alt_grup_performans": alt_grup_sonuclari,
            "gbt_onem_ilk20": gbt_onem_ilk20,
            "lr_pozitif_ilk20": lr_poz_ilk20,
            "lr_negatif_ilk20": lr_neg_ilk20,
            "sure_sn": gecen_sn,
        }
        with SONUC_JSON.open("w", encoding="utf-8") as f:
            json.dump(cikti, f, ensure_ascii=False, indent=2)

        print(f"\nAdım 6 Spark MLlib modelleme tamamlandı ({gecen_sn:.2f} sn) -> {SONUC_JSON}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
