"""
ADIM 10 — Streamlit Demosu Spark Tahmin Motoru (S2 GBT PipelineModel).

Bu modül hem `app/app.py` hem de `scripts/10b_demo_dogrula.py` tarafından ortak
olarak kullanılır; böylece doğrulama betiği demoda çalışan kodun birebir aynısını sınar.
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import kisa_yol, spark_oturumu_olustur

DEMO_VERI = PROJE_KOKU / "app" / "veri"
MODEL_YOLU = PROJE_KOKU / "models" / "s2_gbt_pipeline"


def varsayilanlari_oku() -> dict[str, Any]:
    with (DEMO_VERI / "varsayilanlar.json").open("r", encoding="utf-8") as f:
        return json.load(f)


def spark_ve_model_yukle() -> tuple[SparkSession, PipelineModel]:
    """SparkSession (driver_memory=2g) ve models/s2_gbt_pipeline modelini yükler."""
    spark = spark_oturumu_olustur(
        uygulama_adi="Demo_S2_GBT",
        driver_memory="2g",
        shuffle_partitions=8,
        master="local[2]",  # Tek satırlık tahminde her çekirdek için ayrı Python işlemi açılmasın
        delta=False,  # Demo Delta okumaz; internet olmadan da açılsın
    )
    model = PipelineModel.load(kisa_yol(MODEL_YOLU))
    return spark, model


def spark_semasi_olustur(varsayilanlar: dict[str, Any]) -> StructType:
    """S2 GBT giriş sütunları için açık Spark şeması (tüm-null sütunlarda tip hatasını önler)."""
    alanlar: list[StructField] = []
    for c in varsayilanlar["s2_kat"]:
        alanlar.append(StructField(c, StringType(), True))
    for c in varsayilanlar["s2_say"]:
        alanlar.append(StructField(c, DoubleType(), True))
    return StructType(alanlar)


def _temiz_double(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, (bool, np.bool_)):
        return 1.0 if val else 0.0
    try:
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def _temiz_str(val: Any) -> str:
    if val is None:
        return "BILINMIYOR"
    if isinstance(val, float) and math.isnan(val):
        return "BILINMIYOR"
    s = str(val).strip()
    return s if s else "BILINMIYOR"


def varsayilan_kayit_olustur(varsayilanlar: dict[str, Any]) -> dict[str, Any]:
    """'Yeni kayıt' modu için eğitim medyan/mod değerleriyle tam bir S2 kayıt sözlüğü üretir."""
    kayit: dict[str, Any] = {}
    for c in varsayilanlar["s2_kat"]:
        kayit[c] = varsayilanlar["kategorik"][c]["mod"]
    for c in varsayilanlar["s2_say"]:
        kayit[c] = float(varsayilanlar["sayisal"][c]["medyan"])
    return kayit


def olasilik_hesapla(
    spark: SparkSession,
    model: PipelineModel,
    kayitlar: list[dict[str, Any]],
    varsayilanlar: dict[str, Any],
) -> list[float]:
    """
    Verilen S2 kayıt sözlükleri listesi için `kayboldu = 1` olasılıklarını döndürür.
    Eksik sayısal değerler None bırakılır ki Spark Imputer Adım 6 ile birebir aynı çalışsın.
    """
    s2_kat = varsayilanlar["s2_kat"]
    s2_say = varsayilanlar["s2_say"]
    sema = spark_semasi_olustur(varsayilanlar)

    satirlar = []
    for k in kayitlar:
        sat = [_temiz_str(k.get(c)) for c in s2_kat] + [_temiz_double(k.get(c)) for c in s2_say]
        satirlar.append(tuple(sat))

    sdf = spark.createDataFrame(satirlar, schema=sema)
    pred = model.transform(sdf).select("probability").collect()
    return [float(r[0][1]) for r in pred]


def duyarlilik_hesapla(
    spark: SparkSession,
    model: PipelineModel,
    temel_kayit: dict[str, Any],
    varsayilanlar: dict[str, Any],
    temel_p: float,
) -> pd.DataFrame:
    """
    Seçili çalışmada her değiştirilebilir alanı tek tek karşıt değere çevirerek
    olasılık değişimini (yüzde puan) tek toplu Spark çağrısında hesaplar.
    """
    senaryolar: list[tuple[str, dict[str, Any]]] = []

    def ekle(etiket: str, guncelleme: dict[str, Any]) -> None:
        k = dict(temel_kayit)
        k.update(guncelleme)
        senaryolar.append((etiket, k))

    # ABD merkezi
    us_var = _temiz_double(temel_kayit.get("has_us_site_d")) == 1.0
    ekle(
        "ABD merkezi: Hayır → Evet" if not us_var else "ABD merkezi: Evet → Hayır",
        {"has_us_site_d": 0.0 if us_var else 1.0},
    )
    # Türkiye merkezi
    tr_var = _temiz_double(temel_kayit.get("has_tr_site_d")) == 1.0
    ekle(
        "Türkiye merkezi: Hayır → Evet" if not tr_var else "Türkiye merkezi: Evet → Hayır",
        {"has_tr_site_d": 0.0 if tr_var else 1.0},
    )
    # Sponsor sınıfı
    sp = _temiz_str(temel_kayit.get("lead_sponsor_class"))
    if sp == "INDUSTRY":
        ekle("Sponsor: INDUSTRY → OTHER", {"lead_sponsor_class": "OTHER"})
    else:
        ekle(f"Sponsor: {sp} → INDUSTRY", {"lead_sponsor_class": "INDUSTRY"})
    # Faz 3
    f3 = _temiz_double(temel_kayit.get("faz_3")) == 1.0
    ekle(
        "Faz 3: Hayır → Evet" if not f3 else "Faz 3: Evet → Hayır",
        {"faz_3": 0.0 if f3 else 1.0, "faz_yok": 0.0 if not f3 else _temiz_double(temel_kayit.get("faz_yok"))},
    )
    # FDA ilaç düzenlemesi
    fda_d = _temiz_str(temel_kayit.get("is_fda_regulated_drug"))
    ekle(
        f"FDA İlaç: {fda_d} → true" if fda_d != "true" else "FDA İlaç: true → false",
        {"is_fda_regulated_drug": "false" if fda_d == "true" else "true"},
    )
    # DMC
    dmc = _temiz_str(temel_kayit.get("oversight_has_dmc"))
    ekle(
        f"DMC: {dmc} → true" if dmc != "true" else "DMC: true → false",
        {"oversight_has_dmc": "false" if dmc == "true" else "true"},
    )
    # Geriye dönük kayıt
    gd = _temiz_double(temel_kayit.get("geriye_donuk_kayit")) == 1.0
    ekle(
        "Geriye dönük kayıt: Hayır → Evet" if not gd else "Geriye dönük kayıt: Evet → Hayır",
        {"geriye_donuk_kayit": 0.0 if gd else 1.0},
    )
    # Sponsor geçmiş bildirme oranı
    sbo = _temiz_double(temel_kayit.get("sponsor_onceki_bildirme_orani"))
    if sbo is None or sbo < 0.5:
        ekle("Sponsor geçmiş bildirme → %80", {"sponsor_onceki_bildirme_orani": 0.8, "sponsor_gecmis_yok": 0.0, "sponsor_onceki_calisma": max(5.0, _temiz_double(temel_kayit.get("sponsor_onceki_calisma")) or 5.0)})
    else:
        ekle("Sponsor geçmiş bildirme → %0", {"sponsor_onceki_bildirme_orani": 0.0, "sponsor_gecmis_yok": 0.0})
    # İlaç müdahalesi
    ilac = _temiz_double(temel_kayit.get("mt_DRUG")) == 1.0
    ekle(
        "İlaç müdahalesi: Hayır → Evet" if not ilac else "İlaç müdahalesi: Evet → Hayır",
        {"mt_DRUG": 0.0 if ilac else 1.0},
    )

    p_liste = olasilik_hesapla(spark, model, [s[1] for s in senaryolar], varsayilanlar)
    satirlar = [
        {
            "Degisiklik": ad,
            "Yeni Olasılık (%)": round(100.0 * p, 2),
            "Etki (yp)": round(100.0 * (p - temel_p), 2),
        }
        for (ad, _), p in zip(senaryolar, p_liste)
    ]
    return pd.DataFrame(satirlar).sort_values("Etki (yp)", key=lambda s: s.abs(), ascending=True).reset_index(drop=True)
