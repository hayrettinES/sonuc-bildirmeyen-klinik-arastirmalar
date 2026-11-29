"""
ADIM 3d — Sponsor geçmişi kaba kuvvet (brute-force) self-join doğrulaması.
gold_features'tan rastgele 3.000 çalışma seçer; sponsor_onceki_calisma ve
sponsor_onceki_bildirme_orani değerlerini tüm silver_studies ile kaba kuvvet
self-join (aynı sponsor, j != i, katı tanım: kayit_j < kayit_i, olgun_j < kayit_i,
sonuc_j < kayit_i) üzerinden yeniden hesaplayıp uyuşmazlık sayısını raporlar.
Hedef: 0 uyuşmazlık (tolerans 1e-6).
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
DOGRULAMA_JSON = DELTA_KOK / "_adim03_sponsor_dogrulama.json"
SURE_JSON = DELTA_KOK / "_adim03_sureler.json"
ORNEKLEM_N = 3000
TOLERANS = 1e-6


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim03d_SponsorDogrulama",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gold = spark.read.format("delta").load(delta_yolu("gold_features"))
        studies = spark.read.format("delta").load(delta_yolu("silver_studies"))

        # gold_features'tan rastgele 3.000 çalışma seç
        ornek_id = (
            gold.select(
                "nctId",
                "sponsor_onceki_calisma",
                "sponsor_onceki_bildirme_orani",
                "sponsor_gecmis_yok",
            )
            .orderBy(F.rand(42))
            .limit(ORNEKLEM_N)
        )

        # Örneklem kayıtlarının sponsor_norm ve kayıt tarihini silver_studies'den al
        baz_tum = studies.select(
            F.col("nctId").alias("j_nctId"),
            F.lower(F.trim(F.col("lead_sponsor_name"))).alias("sponsor_norm"),
            F.col("study_first_submit_date").alias("j_kayit"),
            F.add_months(F.col("primary_completion_date"), 12).alias("j_olgun"),
            F.col("results_first_post_date").alias("j_sonuc"),
        )

        ornek_zengin = ornek_id.join(
            studies.select(
                F.col("nctId"),
                F.lower(F.trim(F.col("lead_sponsor_name"))).alias("sponsor_norm"),
                F.col("study_first_submit_date").alias("i_kayit"),
            ),
            on="nctId",
            how="inner",
        )

        # Kaba kuvvet self-join: aynı sponsor, j != i, katı tanım (j_kayit < i_kayit)
        eslesme = ornek_zengin.join(
            baz_tum,
            on=[
                ornek_zengin["sponsor_norm"] == baz_tum["sponsor_norm"],
                baz_tum["j_nctId"] != ornek_zengin["nctId"],
                baz_tum["j_kayit"] < ornek_zengin["i_kayit"],
            ],
            how="left",
        )

        kaba_ozet = (
            eslesme.groupBy(
                ornek_zengin["nctId"],
                "sponsor_onceki_calisma",
                "sponsor_onceki_bildirme_orani",
                "sponsor_gecmis_yok",
            )
            .agg(
                F.count("j_nctId").alias("bf_calisma"),
                F.sum(
                    F.when(
                        F.col("j_olgun").isNotNull() & (F.col("j_olgun") < F.col("i_kayit")),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                ).alias("bf_olgun"),
                F.sum(
                    F.when(
                        F.col("j_olgun").isNotNull()
                        & (F.col("j_olgun") < F.col("i_kayit"))
                        & F.col("j_sonuc").isNotNull()
                        & (F.col("j_sonuc") < F.col("i_kayit")),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                ).alias("bf_bildirim"),
            )
            .withColumn(
                "bf_oran",
                F.when(
                    F.col("bf_olgun") > 0,
                    F.col("bf_bildirim").cast("double") / F.col("bf_olgun").cast("double"),
                ).otherwise(F.lit(None).cast("double")),
            )
            .withColumn(
                "bf_gecmis_yok",
                F.when(F.col("bf_olgun") == 0, F.lit(1)).otherwise(F.lit(0)),
            )
        )

        # Uyuşmazlık kontrolleri
        calisma_uyusmaz = kaba_ozet.filter(
            F.col("sponsor_onceki_calisma") != F.col("bf_calisma")
        ).count()

        gecmis_yok_uyusmaz = kaba_ozet.filter(
            F.col("sponsor_gecmis_yok") != F.col("bf_gecmis_yok")
        ).count()

        oran_uyusmaz = kaba_ozet.filter(
            (F.col("sponsor_onceki_bildirme_orani").isNull() != F.col("bf_oran").isNull())
            | (
                F.col("sponsor_onceki_bildirme_orani").isNotNull()
                & F.col("bf_oran").isNotNull()
                & (
                    F.abs(F.col("sponsor_onceki_bildirme_orani") - F.col("bf_oran"))
                    > F.lit(TOLERANS)
                )
            )
        ).count()

        toplam_ornek = kaba_ozet.count()
        gecen_sn = round(time.monotonic() - baslangic, 2)

        sonuc = {
            "orneklem_sayisi": toplam_ornek,
            "tolerans": TOLERANS,
            "calisma_sayisi_uyusmaz": calisma_uyusmaz,
            "bildirme_orani_uyusmaz": oran_uyusmaz,
            "gecmis_yok_uyusmaz": gecmis_yok_uyusmaz,
            "toplam_uyusmaz": calisma_uyusmaz + oran_uyusmaz + gecmis_yok_uyusmaz,
            "gecti_mi": (calisma_uyusmaz == 0 and oran_uyusmaz == 0 and gecmis_yok_uyusmaz == 0),
            "sure_sn": gecen_sn,
        }

        with DOGRULAMA_JSON.open("w", encoding="utf-8") as f:
            json.dump(sonuc, f, ensure_ascii=False, indent=2)

        if SURE_JSON.exists():
            with SURE_JSON.open("r", encoding="utf-8") as f:
                sureler = json.load(f)
        else:
            sureler = {}
        sureler["03d_sponsor_dogrulama"] = gecen_sn
        with SURE_JSON.open("w", encoding="utf-8") as f:
            json.dump(sureler, f, ensure_ascii=False, indent=2)

        print("\n" + "=" * 60)
        print("ADIM 3d — SPONSOR GEÇMİŞİ KABA KUVVET DOĞRULAMASI")
        print("=" * 60)
        print(f"  Örneklem sayısı                 : {toplam_ornek:,}")
        print(f"  sponsor_onceki_calisma uyuşmaz  : {calisma_uyusmaz}")
        print(f"  sponsor_onceki_bildirme uyuşmaz : {oran_uyusmaz} (tol={TOLERANS})")
        print(f"  sponsor_gecmis_yok uyuşmaz      : {gecmis_yok_uyusmaz}")
        print(f"  Durum                           : {'GEÇTİ' if sonuc['gecti_mi'] else 'KALDI'}")
        print(f"  Süre                            : {gecen_sn:.2f} sn")
        print("=" * 60)

        return 0 if sonuc["gecti_mi"] else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
