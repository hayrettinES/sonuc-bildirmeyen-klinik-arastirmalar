"""
ADIM 3c — Gold özellik tablosu kalite ve dağılım raporu.
Evren hunisi, etiket_uclu dağılımları (tüm evren, bolum, has_tr_site, has_us_site,
lead_sponsor_class), kayıt yılına göre kayboldu oranı, ha_* kapsamaları, ana_alan
dağılımı, sütun boş oranları, sponsor_gecmis_yok oranı, disk boyutu ve süreleri üretir.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
HUNI_JSON = DELTA_KOK / "_adim03_huni.json"
SURE_JSON = DELTA_KOK / "_adim03_sureler.json"
KALITE_JSON = DELTA_KOK / "_adim03_gold_kalite.json"


def dizin_boyutu_mb(dizin: Path) -> float:
    """Bir klasörün toplam disk boyutunu MB cinsinden döndürür."""
    toplam = sum(p.stat().st_size for p in dizin.rglob("*") if p.is_file())
    return round(toplam / (1024**2), 2)


def etiket_uclu_kirilimi(df: DataFrame, grup_sutunu: str | None = None) -> list[dict[str, Any]]:
    """
    Verilen grup sütununa göre etiket_uclu (0=bildirildi, 1=erken_sonlanma,
    2=sonucsuz_tamamlanma) ve UNKNOWN (etiket_uclu IS NULL) sayılarını + yüzdelerini hesaplar.
    """
    ifadeler = [
        F.count("*").alias("toplam"),
        F.sum(F.when(F.col("etiket_uclu") == 0, 1).otherwise(0)).alias("bildirildi"),
        F.sum(F.when(F.col("etiket_uclu") == 1, 1).otherwise(0)).alias("erken_sonlanma"),
        F.sum(F.when(F.col("etiket_uclu") == 2, 1).otherwise(0)).alias("sonucsuz_tamamlanma"),
        F.sum(F.when(F.col("etiket_uclu").isNull(), 1).otherwise(0)).alias("unknown_sayisi"),
    ]
    if grup_sutunu is None:
        rows = df.agg(*ifadeler).collect()
    else:
        rows = df.groupBy(grup_sutunu).agg(*ifadeler).orderBy(F.desc("toplam")).collect()

    sonuc = []
    for r in rows:
        toplam = int(r["toplam"])
        b = int(r["bildirildi"])
        e = int(r["erken_sonlanma"])
        s = int(r["sonucsuz_tamamlanma"])
        u = int(r["unknown_sayisi"])
        etiketli = b + e + s
        kayboldu_orani = round(100.0 * (e + s) / etiketli, 2) if etiketli > 0 else None
        kayit = {
            "grup": "TÜM EVREN" if grup_sutunu is None else str(r[grup_sutunu]),
            "toplam": toplam,
            "etiketli": etiketli,
            "bildirildi": b,
            "bildirildi_yuzde": round(100.0 * b / etiketli, 2) if etiketli > 0 else 0.0,
            "erken_sonlanma": e,
            "erken_sonlanma_yuzde": round(100.0 * e / etiketli, 2) if etiketli > 0 else 0.0,
            "sonucsuz_tamamlanma": s,
            "sonucsuz_tamamlanma_yuzde": round(100.0 * s / etiketli, 2) if etiketli > 0 else 0.0,
            "kayboldu_orani_yuzde": kayboldu_orani,
            "unknown_sayisi": u,
            "unknown_yuzde_evren": round(100.0 * u / toplam, 2) if toplam > 0 else 0.0,
        }
        sonuc.append(kayit)
    return sonuc


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim03c_GoldKalite",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gold = spark.read.format("delta").load(delta_yolu("gold_features"))
        n_satir = gold.count()
        n_sutun = len(gold.columns)
        disk_mb = dizin_boyutu_mb(DELTA_KOK / "gold_features")

        print(f"gold_features: {n_satir:,} satır × {n_sutun} sütun | {disk_mb:.2f} MB")

        # 1. Evren hunisi
        huni = []
        if HUNI_JSON.exists():
            with HUNI_JSON.open("r", encoding="utf-8") as f:
                huni = json.load(f)

        # 2. etiket_uclu dağılımları
        print("Etiket kırılımları hesaplanıyor...")
        kirilimlar = {
            "tum_evren": etiket_uclu_kirilimi(gold, None),
            "bolum": etiket_uclu_kirilimi(gold, "bolum"),
            "has_tr_site": etiket_uclu_kirilimi(gold, "has_tr_site"),
            "has_us_site": etiket_uclu_kirilimi(gold, "has_us_site"),
            "lead_sponsor_class": etiket_uclu_kirilimi(gold, "lead_sponsor_class"),
        }

        # 3. kayit_yili bazında kayboldu oranı (2008-2023)
        print("Kayıt yılı bazında kayboldu oranı hesaplanıyor...")
        yil_rows = (
            gold.groupBy("kayit_yili")
            .agg(
                F.count("*").alias("toplam"),
                F.sum(F.when(F.col("etiket").isNotNull(), 1).otherwise(0)).alias("etiketli"),
                F.sum(F.when(F.col("etiket") == 1, 1).otherwise(0)).alias("kayboldu"),
                F.sum(F.when(F.col("etiket").isNull(), 1).otherwise(0)).alias("unknown"),
            )
            .orderBy("kayit_yili")
            .collect()
        )
        yil_bazli = []
        for r in yil_rows:
            et = int(r["etiketli"])
            ky = int(r["kayboldu"])
            yil_bazli.append(
                {
                    "kayit_yili": int(r["kayit_yili"]),
                    "toplam": int(r["toplam"]),
                    "etiketli": et,
                    "kayboldu": ky,
                    "kayboldu_orani_yuzde": round(100.0 * ky / et, 2) if et > 0 else None,
                    "unknown": int(r["unknown"]),
                }
            )

        # 4. ha_* bayrak kapsamaları ve ana_alan dağılımı
        print("Hastalık alanı kapsamaları hesaplanıyor...")
        ha_sutunlari = [c for c in gold.columns if c.startswith("ha_")]
        ha_satir = gold.agg(*[F.sum(F.col(c)).alias(c) for c in ha_sutunlari]).collect()[0]
        ha_kapsama = sorted(
            [
                {
                    "bayrak": c,
                    "sayisi": int(ha_satir[c]),
                    "oran_yuzde": round(100.0 * int(ha_satir[c]) / n_satir, 2),
                }
                for c in ha_sutunlari
            ],
            key=lambda x: x["sayisi"],
            reverse=True,
        )

        ana_alan_rows = (
            gold.groupBy("ana_alan")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
        ana_alan_dagilim = [
            {
                "ana_alan": r["ana_alan"],
                "sayisi": int(r["count"]),
                "oran_yuzde": round(100.0 * int(r["count"]) / n_satir, 2),
            }
            for r in ana_alan_rows
        ]

        # 5. Her özelliğin boş oranı + sponsor_gecmis_yok oranı
        print("Sütun boş oranları hesaplanıyor...")
        bos_satir = gold.agg(
            *[
                F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                for c in gold.columns
            ]
        ).collect()[0]
        bos_oranlari = {
            c: {
                "bos_sayisi": int(bos_satir[c]),
                "bos_orani_yuzde": round(100.0 * int(bos_satir[c]) / n_satir, 2),
            }
            for c in gold.columns
        }

        sgy_n = gold.filter(F.col("sponsor_gecmis_yok") == 1).count()
        sponsor_gecmis_yok_orani = round(100.0 * sgy_n / n_satir, 2)

        gecen_sn = round(time.monotonic() - baslangic, 2)
        sureler = {}
        if SURE_JSON.exists():
            with SURE_JSON.open("r", encoding="utf-8") as f:
                sureler = json.load(f)
        sureler["03c_gold_kalite"] = gecen_sn
        with SURE_JSON.open("w", encoding="utf-8") as f:
            json.dump(sureler, f, ensure_ascii=False, indent=2)

        cikti = {
            "satir_sayisi": n_satir,
            "sutun_sayisi": n_sutun,
            "disk_mb": disk_mb,
            "sutun_tipleri": [(f.name, f.dataType.simpleString()) for f in gold.schema.fields],
            "huni": huni,
            "etiket_kirilimlari": kirilimlar,
            "kayit_yili_bazli": yil_bazli,
            "ha_kapsama": ha_kapsama,
            "ana_alan_dagilim": ana_alan_dagilim,
            "bos_oranlari": bos_oranlari,
            "sponsor_gecmis_yok": {
                "sayisi": sgy_n,
                "oran_yuzde": sponsor_gecmis_yok_orani,
            },
            "sureler": sureler,
        }

        with KALITE_JSON.open("w", encoding="utf-8") as f:
            json.dump(cikti, f, ensure_ascii=False, indent=2)

        print(f"\nGold kalite raporu tamamlandı ({gecen_sn:.2f} sn) -> {KALITE_JSON}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
