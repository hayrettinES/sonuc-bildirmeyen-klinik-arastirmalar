"""
ADIM 9b — Spark MLlib TF-IDF + Lojistik Regresyon Metin Tabanı (Büyük Veri).

Kapsam:
  - Tüm eğitim bölümü (125.026 satır) üzerinde:
    Tokenizer -> StopWordsRemover -> HashingTF(2^18) -> IDF -> LogisticRegression
  - Doğrulama setinde (32.407) regParam ∈ {0.01, 0.1} ve dengeli doğruluk eşiği seçimi.
  - Hem `metin_maskeli` hem `metin` (maskesiz) için ayrı ayrı:
      (1) eğitim+doğrulama üzerinde yeniden eğit -> test (56.306) değerlendirmesi
      (2) geç füzyon (09d) için yalnız eğitim modelinin doğrulama & test olasılıkları
  - Çıktılar:
      data/delta/tahmin_test_tfidf
      data/delta/_adim09b_val_tfidf.parquet
      data/delta/_adim09b_tfidf.json
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import HashingTF, IDF, StopWordsRemover, Tokenizer
from pyspark.sql import DataFrame, functions as F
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

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
OZET_JSON = DELTA_KOK / "_adim09b_tfidf.json"
VAL_PARQUET = DELTA_KOK / "_adim09b_val_tfidf.parquet"


def olasilik_cek(pred_df: DataFrame) -> tuple[list[str], np.ndarray, np.ndarray]:
    satirlar = pred_df.select("nctId", "etiket", "probability").collect()
    satirlar.sort(key=lambda r: r[0])
    ncts = [str(r[0]) for r in satirlar]
    y = np.array([int(r[1]) for r in satirlar], dtype=np.int32)
    p = np.array([float(r[2][1]) for r in satirlar], dtype=np.float64)
    return ncts, y, p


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


def tfidf_egit_degerlendir(
    eg_df: DataFrame,
    dog_df: DataFrame,
    eg_dog_df: DataFrame,
    test_df: DataFrame,
    metin_sutunu: str,
) -> dict[str, Any]:
    t0 = time.monotonic()
    print(f"\n=== TF-IDF + LR: {metin_sutunu} ===", flush=True)

    # Ön işleme (egitim üzerinde 1 kez fit)
    on_islem = Pipeline(
        stages=[
            Tokenizer(inputCol=metin_sutunu, outputCol="kelimeler"),
            StopWordsRemover(inputCol="kelimeler", outputCol="temiz_kelimeler"),
            HashingTF(inputCol="temiz_kelimeler", outputCol="tf", numFeatures=2**18),
            IDF(inputCol="tf", outputCol="ozellikler", minDocFreq=5),
        ]
    )
    pre_eg = on_islem.fit(eg_df)
    eg_vec = pre_eg.transform(eg_df).select("nctId", "etiket", "ozellikler").cache()
    dog_vec = pre_eg.transform(dog_df).select("nctId", "etiket", "ozellikler").cache()
    test_vec_eg = pre_eg.transform(test_df).select("nctId", "etiket", "ozellikler").cache()
    eg_vec.count()
    dog_vec.count()

    en_iyi_val_auc = -1.0
    en_iyi_reg = 0.01
    en_iyi_tau = 0.5
    en_iyi_val_nct: list[str] = []
    en_iyi_val_y = np.array([])
    en_iyi_val_p = np.array([])
    en_iyi_mdl_eg = None
    izgara_sonuc = []

    for reg in [0.01, 0.1]:
        lr = LogisticRegression(
            featuresCol="ozellikler",
            labelCol="etiket",
            maxIter=50,
            regParam=reg,
            elasticNetParam=0.0,
        )
        mdl = lr.fit(eg_vec)
        vnct, vy, vp = olasilik_cek(mdl.transform(dog_vec))
        v_auc = float(roc_auc_score(vy, vp))
        izgara_sonuc.append({"regParam": reg, "val_roc_auc": round(v_auc, 4)})
        print(f"  regParam={reg:<4} -> dogrulama ROC-AUC={v_auc:.4f}", flush=True)
        if v_auc > en_iyi_val_auc:
            en_iyi_val_auc = v_auc
            en_iyi_reg = reg
            en_iyi_tau = en_iyi_esik(vy, vp)
            en_iyi_val_nct, en_iyi_val_y, en_iyi_val_p = vnct, vy, vp
            en_iyi_mdl_eg = mdl

    # Yalnız eğitim modelinin test tahminleri (geç füzyon adil kıyaslaması için)
    assert en_iyi_mdl_eg is not None
    tnct_eg, ty_eg, tp_eg = olasilik_cek(en_iyi_mdl_eg.transform(test_vec_eg))
    eg_only_metrik = metrik_hesapla(ty_eg, tp_eg, esik=en_iyi_tau)

    eg_vec.unpersist()
    dog_vec.unpersist()
    test_vec_eg.unpersist()

    # Seçilen regParam ile eğitim + doğrulama birleşiminde yeniden eğit -> test değerlendirmesi
    tam_pipe = Pipeline(
        stages=[
            Tokenizer(inputCol=metin_sutunu, outputCol="kelimeler"),
            StopWordsRemover(inputCol="kelimeler", outputCol="temiz_kelimeler"),
            HashingTF(inputCol="temiz_kelimeler", outputCol="tf", numFeatures=2**18),
            IDF(inputCol="tf", outputCol="ozellikler", minDocFreq=5),
            LogisticRegression(
                featuresCol="ozellikler",
                labelCol="etiket",
                maxIter=50,
                regParam=en_iyi_reg,
                elasticNetParam=0.0,
            ),
        ]
    )
    tam_mdl = tam_pipe.fit(eg_dog_df)
    tnct, ty, tp = olasilik_cek(tam_mdl.transform(test_df))
    test_metrik = metrik_hesapla(ty, tp, esik=en_iyi_tau)
    sure = round(time.monotonic() - t0, 2)

    print(
        f"  SEÇİLEN regParam={en_iyi_reg} | val_AUC={en_iyi_val_auc:.4f} | "
        f"TEST(eg+dog) ROC={test_metrik['roc_auc']:.4f} PR(bild)={test_metrik['pr_auc_bildirildi']:.4f} "
        f"BalAcc={test_metrik['dengeli_dogruluk']:.4f} Brier={test_metrik['brier']:.4f} ({sure:.1f}s)",
        flush=True,
    )

    return {
        "ozet": {
            "metin_sutunu": metin_sutunu,
            "secilen_regParam": en_iyi_reg,
            "izgara": izgara_sonuc,
            "dogrulama_roc_auc": round(en_iyi_val_auc, 4),
            "test_eg_dog": test_metrik,
            "test_yalniz_eg": eg_only_metrik,
            "sure_sn": sure,
        },
        "val_nct": en_iyi_val_nct,
        "val_y": en_iyi_val_y,
        "val_p": en_iyi_val_p,
        "test_nct": tnct,
        "test_y": ty,
        "test_p_tam": tp,
        "test_p_eg": tp_eg,
    }


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim09b_TFIDF",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gm = spark.read.format("delta").load(delta_yolu("gold_metin")).repartition(20).cache()
        eg_df = gm.filter(F.col("bolum") == "egitim").cache()
        dog_df = gm.filter(F.col("bolum") == "dogrulama").cache()
        eg_dog_df = gm.filter(F.col("bolum").isin(["egitim", "dogrulama"])).cache()
        test_df = gm.filter(F.col("bolum") == "test").cache()

        print(
            f"gold_metin yüklendi: egitim={eg_df.count():,}, dogrulama={dog_df.count():,}, test={test_df.count():,}",
            flush=True,
        )

        son_maskeli = tfidf_egit_degerlendir(eg_df, dog_df, eg_dog_df, test_df, "metin_maskeli")
        son_ham = tfidf_egit_degerlendir(eg_df, dog_df, eg_dog_df, test_df, "metin")

        # Test tahminlerini Delta'ya yaz
        assert son_maskeli["test_nct"] == son_ham["test_nct"]
        satirlar_test = [
            (nid, int(y), float(pm), float(ph), float(pme), float(phe))
            for nid, y, pm, ph, pme, phe in zip(
                son_maskeli["test_nct"],
                son_maskeli["test_y"].tolist(),
                son_maskeli["test_p_tam"].tolist(),
                son_ham["test_p_tam"].tolist(),
                son_maskeli["test_p_eg"].tolist(),
                son_ham["test_p_eg"].tolist(),
            )
        ]
        tahmin_df = spark.createDataFrame(
            satirlar_test,
            ["nctId", "etiket", "p_tfidf_maskeli", "p_tfidf_ham", "p_tfidf_maskeli_eg", "p_tfidf_ham_eg"],
        )
        (
            tahmin_df.coalesce(8)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(delta_yolu("tahmin_test_tfidf"))
        )

        # Doğrulama olasılıklarını geç füzyon (09d) için parquet olarak kaydet
        val_pdf = pd.DataFrame(
            {
                "nctId": son_maskeli["val_nct"],
                "etiket": son_maskeli["val_y"],
                "p_tfidf_maskeli_eg": son_maskeli["val_p"],
                "p_tfidf_ham_eg": son_ham["val_p"],
            }
        )
        val_pdf.to_parquet(VAL_PARQUET, index=False)

        gecen = round(time.monotonic() - baslangic, 2)
        cikti = {
            "metin_maskeli": son_maskeli["ozet"],
            "metin_ham": son_ham["ozet"],
            "sure_sn": gecen,
        }
        with OZET_JSON.open("w", encoding="utf-8") as f:
            json.dump(cikti, f, ensure_ascii=False, indent=2)

        print(f"\nAdım 9b TF-IDF tabanı tamamlandı ({gecen:.2f} sn) -> {OZET_JSON}", flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
