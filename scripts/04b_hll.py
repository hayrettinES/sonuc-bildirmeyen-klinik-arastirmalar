"""
ADIM 4b — HyperLogLog (approx_count_distinct) doğruluk ve hız kıyaslaması.
silver_sites ⨝ silver_studies (~3,57 milyon lokasyon satırı) üzerinde:
  1. ülke × faz × kayıt_yılı kırılımında kesin (countDistinct) vs HLL (rsd=0.05, 0.02, 0.01)
     süre (1 ısınma + 3 tekrar ortalaması) ve göreli hata ölçümü.
  2. Ülke başına tekil merkez (facility) sayısı: kesin vs HLL (ilk 20 ülke + Türkiye).
  3. GROUPING SETS ile tek geçişte (ülke), (ülke, faz), (ülke, faz, yıl) HLL küpü
     -> data/delta/ozet_hll_kup.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
HLL_JSON = DELTA_KOK / "_adim04_hll.json"


def sure_olc(fn, tekrar: int = 3) -> tuple[Any, float, list[float]]:
    """1 ısınma çalıştırması + `tekrar` zamanlı çalıştırma ortalamasını döndürür."""
    # Isınma
    sonuc = fn()
    sureler: list[float] = []
    for _ in range(tekrar):
        t0 = time.monotonic()
        sonuc = fn()
        sureler.append(round(time.monotonic() - t0, 4))
    ort = round(sum(sureler) / len(sureler), 4)
    return sonuc, ort, sureler


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim04b_HLL",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        sites = spark.read.format("delta").load(delta_yolu("silver_sites"))
        studies = spark.read.format("delta").load(delta_yolu("silver_studies"))

        # Birleştirilmiş veri setini bellekte önbelleğe al (G/Ç gürültüsünü elemek için)
        birlesik = (
            sites.select(
                F.col("nctId"),
                F.col("country"),
                F.when(
                    F.col("facility").isNotNull() & (F.trim(F.col("facility")) != ""),
                    F.lower(F.trim(F.col("facility"))),
                ).alias("facility_norm"),
            )
            .filter(F.col("country").isNotNull())
            .join(
                studies.select("nctId", "phases", "kayit_yili"),
                on="nctId",
                how="inner",
            )
            .cache()
        )
        toplam_satir = birlesik.count()
        print(f"Önbelleğe alınan silver_sites ⨝ silver_studies satır sayısı: {toplam_satir:,}")

        # ------------------------------------------------------------------
        # 1. ülke × faz × kayıt_yılı: kesin vs HLL (rsd = 0.05, 0.02, 0.01)
        # ------------------------------------------------------------------
        print("1/3 ülke × faz × kayıt_yılı kesin vs HLL kıyaslaması çalışıyor...")

        def kesin_hesapla():
            return (
                birlesik.groupBy("country", "phases", "kayit_yili")
                .agg(F.countDistinct("nctId").alias("kesin"))
                .collect()
            )

        kesin_rows, kesin_ort_sn, kesin_sureler = sure_olc(kesin_hesapla, tekrar=3)
        kesin_sozluk = {
            (r["country"], r["phases"], r["kayit_yili"]): int(r["kesin"]) for r in kesin_rows
        }
        hucre_sayisi = len(kesin_sozluk)
        print(
            f"    Kesin (countDistinct): {kesin_ort_sn:.4f} sn ({kesin_sureler}) | "
            f"Hücre sayısı: {hucre_sayisi:,}"
        )

        hll_kiyas: list[dict[str, Any]] = [
            {
                "yontem": "Kesin (countDistinct)",
                "rsd": None,
                "ort_sure_sn": kesin_ort_sn,
                "sureler_sn": kesin_sureler,
                "hucre_sayisi": hucre_sayisi,
                "ort_goreli_hata_yuzde": 0.0,
                "maks_goreli_hata_yuzde": 0.0,
                "yuzde5_ustu_hucre_orani": 0.0,
            }
        ]

        for rsd in [0.05, 0.02, 0.01]:
            def hll_hesapla(r_val=rsd):
                return (
                    birlesik.groupBy("country", "phases", "kayit_yili")
                    .agg(F.approx_count_distinct("nctId", rsd=r_val).alias("tahmin"))
                    .collect()
                )

            hll_rows, hll_ort_sn, hll_sureler = sure_olc(hll_hesapla, tekrar=3)
            hatalar = []
            yuzde5_ustu = 0
            for r in hll_rows:
                anahtar = (r["country"], r["phases"], r["kayit_yili"])
                gercek = kesin_sozluk[anahtar]
                tahmin = int(r["tahmin"])
                hata = abs(tahmin - gercek) / gercek if gercek > 0 else 0.0
                hatalar.append(hata)
                if hata > 0.05:
                    yuzde5_ustu += 1

            ort_hata = round(100.0 * sum(hatalar) / len(hatalar), 4)
            maks_hata = round(100.0 * max(hatalar), 4)
            ustu_oran = round(100.0 * yuzde5_ustu / len(hatalar), 4)

            kayit = {
                "yontem": f"HLL (rsd={rsd})",
                "rsd": rsd,
                "ort_sure_sn": hll_ort_sn,
                "sureler_sn": hll_sureler,
                "hucre_sayisi": len(hatalar),
                "ort_goreli_hata_yuzde": ort_hata,
                "maks_goreli_hata_yuzde": maks_hata,
                "yuzde5_ustu_hucre_orani": ustu_oran,
            }
            hll_kiyas.append(kayit)
            print(
                f"    HLL (rsd={rsd:<4}): {hll_ort_sn:.4f} sn ({hll_sureler}) | "
                f"ort hata=%{ort_hata:.3f}, maks=%{maks_hata:.2f}, >%5=%{ustu_oran:.2f}"
            )

        # ------------------------------------------------------------------
        # 2. Ülke başına tekil merkez (facility) sayısı: kesin vs HLL (ilk 20 + TR)
        # ------------------------------------------------------------------
        print("2/3 Ülke başına tekil merkez (facility) sayısı hesaplanıyor...")
        ulke_merkez_df = (
            birlesik.filter(F.col("facility_norm").isNotNull())
            .groupBy("country")
            .agg(
                F.count("*").alias("toplam_lokasyon"),
                F.countDistinct("facility_norm").alias("kesin_merkez"),
                F.approx_count_distinct("facility_norm", rsd=0.02).alias("hll_002_merkez"),
                F.approx_count_distinct("facility_norm", rsd=0.05).alias("hll_005_merkez"),
            )
            .orderBy(F.desc("kesin_merkez"))
        )
        tum_ulkeler = ulke_merkez_df.collect()

        ilk20_ve_tr: list[dict[str, Any]] = []
        tr_eklendi = False
        for sira, r in enumerate(tum_ulkeler, 1):
            kesin_m = int(r["kesin_merkez"])
            h02 = int(r["hll_002_merkez"])
            h05 = int(r["hll_005_merkez"])
            satir = {
                "sira": sira,
                "country": r["country"],
                "toplam_lokasyon": int(r["toplam_lokasyon"]),
                "kesin_merkez": kesin_m,
                "hll_002_merkez": h02,
                "hll_002_hata_yuzde": round(100.0 * abs(h02 - kesin_m) / kesin_m, 2),
                "hll_005_merkez": h05,
                "hll_005_hata_yuzde": round(100.0 * abs(h05 - kesin_m) / kesin_m, 2),
            }
            if sira <= 20:
                ilk20_ve_tr.append(satir)
                if r["country"] == "Turkey (Türkiye)":
                    tr_eklendi = True
            elif r["country"] == "Turkey (Türkiye)" and not tr_eklendi:
                ilk20_ve_tr.append(satir)
                tr_eklendi = True
                break

        # ------------------------------------------------------------------
        # 3. GROUPING SETS ile tek geçişte HLL küpü -> data/delta/ozet_hll_kup
        # ------------------------------------------------------------------
        print("3/3 GROUPING SETS ile tek geçişte HLL küpü üretiliyor...")
        birlesik.createOrReplaceTempView("sites_studies")
        t_kup0 = time.monotonic()
        kup_df = spark.sql(
            """
            SELECT
                country,
                phases,
                kayit_yili,
                CASE grouping_id(country, phases, kayit_yili)
                    WHEN 3 THEN 'ulke'
                    WHEN 1 THEN 'ulke_faz'
                    WHEN 0 THEN 'ulke_faz_yil'
                END AS seviye,
                approx_count_distinct(nctId, 0.02) AS hll_tekil_calisma,
                approx_count_distinct(facility_norm, 0.02) AS hll_tekil_merkez,
                count(*) AS lokasyon_satir
            FROM sites_studies
            GROUP BY GROUPING SETS (
                (country),
                (country, phases),
                (country, phases, kayit_yili)
            )
            """
        )
        hedef_kup = delta_yolu("ozet_hll_kup")
        (
            kup_df.coalesce(4)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(hedef_kup)
        )
        kup_sure_sn = round(time.monotonic() - t_kup0, 2)

        kup_okunan = spark.read.format("delta").load(hedef_kup)
        kup_seviye_sayilari = {
            r["seviye"]: int(r["count"])
            for r in kup_okunan.groupBy("seviye").count().collect()
        }
        kup_toplam = sum(kup_seviye_sayilari.values())
        print(f"    ozet_hll_kup yazıldı: {kup_toplam:,} satır ({kup_seviye_sayilari}), süre: {kup_sure_sn:.2f} sn")

        gecen_sn = round(time.monotonic() - baslangic, 2)
        sonuc = {
            "toplam_lokasyon_satir": toplam_satir,
            "hll_kiyaslama": hll_kiyas,
            "ulke_merkez_ilk20_ve_tr": ilk20_ve_tr,
            "kup": {
                "toplam_satir": kup_toplam,
                "seviyeler": kup_seviye_sayilari,
                "sure_sn": kup_sure_sn,
            },
            "toplam_sure_sn": gecen_sn,
        }
        with HLL_JSON.open("w", encoding="utf-8") as f:
            json.dump(sonuc, f, ensure_ascii=False, indent=2)

        print(f"\nAdım 4b HLL deneyi tamamlandı ({gecen_sn:.2f} sn) -> {HLL_JSON}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
