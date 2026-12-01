"""
ADIM 8a — Yayın Bağlantıları (Spark: bronze_studies -> silver_references & gold_yayin).

Yapılanlar:
  1. bronze_studies'ten protocolSection.referencesModule.references[] dizisini patlatıp
     data/delta/silver_references tablosuna yazar (nctId, pmid, type, citation[:300]).
  2. Çalışma bazında yayin_derived (en az 1 DERIVED pmid), yayin_result (en az 1 RESULT)
     ve yayin_var (derived VEYA result; BACKGROUND sayılmaz) bayraklarını üretir.
  3. gold_features + silver_studies (hasResults, overallStatus, study_first_post_date,
     last_update_post_date) ile birleştirip 4'lü yayın sınıflandırması (TAM_BILDIRIM,
     YALNIZ_REGISTRY, YALNIZ_YAYIN, TAM_KAYIP) ve erken_sonlanma_mi sütunu ile
     data/delta/gold_yayin tablosunu yazar.
  4. 08b_openalex_orneklem.py için Spark gerektirmeyen deterministik örneklem listesini
     (pilot 20 + 600 TR + 600 Dünya TAM_KAYIP COMPLETED, seed=42) JSON olarak kaydeder.
"""

from __future__ import annotations

import json
import random
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
OZET_JSON = DELTA_KOK / "_adim08a_yayin.json"
HEDEFLER_JSON = DELTA_KOK / "_adim08_openalex_hedefler.json"


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim08a_YayinBaglantisi",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        bronze = spark.read.format("delta").load(delta_yolu("bronze_studies"))
        ps = F.col("protocolSection")

        # 1. silver_references
        silver_refs = (
            bronze.select(
                ps["identificationModule"]["nctId"].alias("nctId"),
                F.explode(ps["referencesModule"]["references"]).alias("ref"),
            )
            .select(
                F.col("nctId"),
                F.col("ref.pmid").alias("pmid"),
                F.col("ref.type").alias("type"),
                F.substring(F.col("ref.citation"), 1, 300).alias("citation"),
            )
        )

        (
            silver_refs.coalesce(16)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(delta_yolu("silver_references"))
        )

        refs_okunan = spark.read.format("delta").load(delta_yolu("silver_references"))
        n_refs_toplam = refs_okunan.count()
        tip_dagilim = {
            str(r["type"]): int(r["count"])
            for r in refs_okunan.groupBy("type").count().collect()
        }
        print(f"silver_references yazıldı: {n_refs_toplam:,} satır | dağılım={tip_dagilim}", flush=True)

        # 2. Çalışma bazında yayın bayrakları (BACKGROUND sayılmaz)
        yayin_ozet = (
            refs_okunan.groupBy("nctId")
            .agg(
                F.max(
                    F.when(
                        (F.col("type") == "DERIVED") & F.col("pmid").isNotNull() & (F.trim(F.col("pmid")) != ""),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                ).alias("_d"),
                F.max(F.when(F.col("type") == "RESULT", F.lit(1)).otherwise(F.lit(0))).alias("_r"),
                F.sum(F.when(F.col("type") == "DERIVED", F.lit(1)).otherwise(F.lit(0))).alias("n_ref_derived"),
                F.sum(F.when(F.col("type") == "RESULT", F.lit(1)).otherwise(F.lit(0))).alias("n_ref_result"),
                F.sum(F.when(F.col("type") == "BACKGROUND", F.lit(1)).otherwise(F.lit(0))).alias("n_ref_background"),
            )
            .select(
                "nctId",
                (F.col("_d") == 1).alias("yayin_derived"),
                (F.col("_r") == 1).alias("yayin_result"),
                ((F.col("_d") == 1) | (F.col("_r") == 1)).alias("yayin_var"),
                "n_ref_derived",
                "n_ref_result",
                "n_ref_background",
            )
        )

        # 3. gold_features + silver_studies + yayin_ozet -> gold_yayin
        gold = spark.read.format("delta").load(delta_yolu("gold_features"))
        mevcut_sutunlar = set(gold.columns)
        ek_silver_sutunlar = [
            c
            for c in ["hasResults", "overallStatus", "study_first_post_date", "last_update_post_date"]
            if c not in mevcut_sutunlar
        ]
        silver_st = (
            spark.read.format("delta")
            .load(delta_yolu("silver_studies"))
            .select(["nctId"] + ek_silver_sutunlar)
        )

        gold_yayin = (
            gold.join(silver_st, on="nctId", how="left")
            .join(yayin_ozet, on="nctId", how="left")
            .withColumn("hasResults", F.coalesce(F.col("hasResults"), F.lit(False)))
            .withColumn("yayin_derived", F.coalesce(F.col("yayin_derived"), F.lit(False)))
            .withColumn("yayin_result", F.coalesce(F.col("yayin_result"), F.lit(False)))
            .withColumn("yayin_var", F.coalesce(F.col("yayin_var"), F.lit(False)))
            .withColumn("n_ref_derived", F.coalesce(F.col("n_ref_derived"), F.lit(0)))
            .withColumn("n_ref_result", F.coalesce(F.col("n_ref_result"), F.lit(0)))
            .withColumn("n_ref_background", F.coalesce(F.col("n_ref_background"), F.lit(0)))
            .withColumn(
                "erken_sonlanma_mi",
                F.col("overallStatus").isin(["TERMINATED", "WITHDRAWN", "SUSPENDED"]),
            )
            .withColumn(
                "yayin_sinifi",
                F.when(F.col("hasResults") & F.col("yayin_var"), F.lit("TAM_BILDIRIM"))
                .when(F.col("hasResults") & (~F.col("yayin_var")), F.lit("YALNIZ_REGISTRY"))
                .when((~F.col("hasResults")) & F.col("yayin_var"), F.lit("YALNIZ_YAYIN"))
                .otherwise(F.lit("TAM_KAYIP")),
            )
        )

        (
            gold_yayin.coalesce(16)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(delta_yolu("gold_yayin"))
        )

        gy = spark.read.format("delta").load(delta_yolu("gold_yayin"))
        n_gy = gy.count()

        # Özet dağılımlar (etiketli + COMPLETED)
        sinif_tum = {
            r["yayin_sinifi"]: int(r["count"])
            for r in gy.filter(F.col("etiket").isNotNull()).groupBy("yayin_sinifi").count().collect()
        }
        sinif_comp = {
            r["yayin_sinifi"]: int(r["count"])
            for r in gy.filter(F.col("overallStatus") == "COMPLETED").groupBy("yayin_sinifi").count().collect()
        }
        print(f"gold_yayin yazıldı: {n_gy:,} satır", flush=True)
        print(f"  Etiketli 4'lü sınıf: {sinif_tum}", flush=True)
        print(f"  COMPLETED 4'lü sınıf: {sinif_comp}", flush=True)

        # 4. 08b_openalex_orneklem.py için deterministik örneklem listesi (seed=42)
        rng = random.Random(42)

        # TAM_KAYIP + COMPLETED havuzları
        tr_tam_kayip = sorted(
            r[0]
            for r in gy.filter(
                (F.col("overallStatus") == "COMPLETED")
                & (F.col("yayin_sinifi") == "TAM_KAYIP")
                & (F.col("has_tr_site") == True)
            )
            .select("nctId")
            .collect()
        )
        dunya_tam_kayip = sorted(
            r[0]
            for r in gy.filter(
                (F.col("overallStatus") == "COMPLETED")
                & (F.col("yayin_sinifi") == "TAM_KAYIP")
                & (F.col("has_tr_site") == False)
            )
            .select("nctId")
            .collect()
        )
        # Pilot duyarlılık testi için bilinen DERIVED yayını olan COMPLETED çalışmalar
        bilinen_derived = sorted(
            r[0]
            for r in gy.filter(
                (F.col("overallStatus") == "COMPLETED")
                & (F.col("yayin_derived") == True)
            )
            .select("nctId")
            .collect()
        )

        ornek_tr = rng.sample(tr_tam_kayip, min(600, len(tr_tam_kayip)))
        ornek_dunya = rng.sample(dunya_tam_kayip, min(600, len(dunya_tam_kayip)))
        pilot_derived = rng.sample(bilinen_derived, 10)
        pilot_tam_kayip = ornek_tr[:5] + ornek_dunya[:5]

        hedefler = {
            "havuz_boyutlari": {
                "tr_tam_kayip_completed": len(tr_tam_kayip),
                "dunya_tam_kayip_completed": len(dunya_tam_kayip),
                "bilinen_derived_completed": len(bilinen_derived),
            },
            "pilot_derived_10": pilot_derived,
            "pilot_tam_kayip_10": pilot_tam_kayip,
            "orneklem_tr_600": ornek_tr,
            "orneklem_dunya_600": ornek_dunya,
        }
        with HEDEFLER_JSON.open("w", encoding="utf-8") as f:
            json.dump(hedefler, f, ensure_ascii=False, indent=2)

        gecen = round(time.monotonic() - baslangic, 2)
        ozet = {
            "silver_references_satir": n_refs_toplam,
            "silver_references_tip_dagilim": tip_dagilim,
            "gold_yayin_satir": n_gy,
            "etiketli_yayin_sinifi": sinif_tum,
            "completed_yayin_sinifi": sinif_comp,
            "havuz_boyutlari": hedefler["havuz_boyutlari"],
            "sure_sn": gecen,
        }
        with OZET_JSON.open("w", encoding="utf-8") as f:
            json.dump(ozet, f, ensure_ascii=False, indent=2)

        print(f"Adım 8a tamamlandı ({gecen:.2f} sn) -> {OZET_JSON}", flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
