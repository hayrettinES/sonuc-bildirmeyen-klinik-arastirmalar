"""
ADIM 2c — Bronze ve Silver Delta tabloları için kapsamlı veri kalite raporu.
Satır sayıları, disk boyutları, tekillik, yetim kayıt kontrolü, sütun boş oranları,
tarih çevirme başarısızlık oranları, Türkiye tutarlılığı, en sık 15 hastalık alanı,
Delta DESCRIBE HISTORY ve betik çalışma sürelerini hesaplayıp raporlar.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
SURE_DOSYASI = DELTA_KOK / "_adim02_sureler.json"
KALITE_JSON = DELTA_KOK / "_silver_kalite.json"

TABLOLAR = [
    "bronze_studies",
    "silver_studies",
    "silver_sites",
    "silver_interventions",
    "silver_conditions",
    "silver_conditions_mesh",
    "silver_sponsors",
]

ALT_TABLOLAR = [
    "silver_sites",
    "silver_interventions",
    "silver_conditions",
    "silver_conditions_mesh",
    "silver_sponsors",
]

TARIH_CIFTLERI = [
    ("start_date_raw", "start_date"),
    ("primary_completion_date_raw", "primary_completion_date"),
    ("completion_date_raw", "completion_date"),
    ("study_first_submit_date_raw", "study_first_submit_date"),
    ("study_first_post_date_raw", "study_first_post_date"),
    ("results_first_post_date_raw", "results_first_post_date"),
    ("last_update_post_date_raw", "last_update_post_date"),
]


def dizin_boyutu_mb(dizin: Path) -> float:
    """Bir klasörün toplam disk boyutunu MB cinsinden döndürür."""
    toplam_bayt = sum(p.stat().st_size for p in dizin.rglob("*") if p.is_file())
    return round(toplam_bayt / (1024**2), 2)


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim02c_SilverKalite",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        rapor: dict[str, Any] = {}

        # ------------------------------------------------------------------
        # 1. Her tablonun satır sayısı, disk boyutu ve Delta DESCRIBE HISTORY
        # ------------------------------------------------------------------
        print("1/7 Tablo boyutları, satır sayıları ve Delta geçmişi hesaplanıyor...")
        tablo_ozetleri: dict[str, Any] = {}
        for tablo in TABLOLAR:
            yol = delta_yolu(tablo)
            df = spark.read.format("delta").load(yol)
            satir = df.count()
            boyut_mb = dizin_boyutu_mb(DELTA_KOK / tablo)

            hist_row = DeltaTable.forPath(spark, yol).history(1).collect()[0]
            hist_dict = {
                "version": hist_row["version"],
                "timestamp": str(hist_row["timestamp"]),
                "operation": hist_row["operation"],
                "operationMetrics": dict(hist_row["operationMetrics"] or {}),
            }

            tablo_ozetleri[tablo] = {
                "satir_sayisi": satir,
                "disk_mb": boyut_mb,
                "delta_history_son": hist_dict,
            }
            print(f"    {tablo:<24}: {satir:>10,} satır | {boyut_mb:>8.2f} MB | v{hist_dict['version']}")

        rapor["tablolar"] = tablo_ozetleri

        # ------------------------------------------------------------------
        # 2. silver_studies tekillik kontrolü
        # ------------------------------------------------------------------
        print("2/7 silver_studies tekillik kontrolü yapılıyor...")
        studies = spark.read.format("delta").load(delta_yolu("silver_studies"))
        n_studies = tablo_ozetleri["silver_studies"]["satir_sayisi"]
        tekil_nct = studies.select("nctId").distinct().count()
        null_nct = studies.filter(F.col("nctId").isNull()).count()
        rapor["tekillik"] = {
            "silver_studies_satir": n_studies,
            "tekil_nctId": tekil_nct,
            "null_nctId": null_nct,
            "tekil_mi": (n_studies == tekil_nct) and (null_nct == 0),
            "beklenen_613799_esit_mi": n_studies == 613_799,
        }

        # ------------------------------------------------------------------
        # 3. Yetim kayıt kontrolü (alt tablolardaki tüm nctId'ler silver_studies'de var mı?)
        # ------------------------------------------------------------------
        print("3/7 Yetim kayıt kontrolü yapılıyor...")
        studies_id = studies.select("nctId")
        yetim_sonuclari: dict[str, int] = {}
        for alt in ALT_TABLOLAR:
            df_alt = spark.read.format("delta").load(delta_yolu(alt)).select("nctId")
            yetim = df_alt.join(studies_id, on="nctId", how="left_anti").count()
            yetim_sonuclari[alt] = yetim
            print(f"    {alt:<24}: yetim kayıt = {yetim}")
        rapor["yetim_kayitlar"] = yetim_sonuclari

        # ------------------------------------------------------------------
        # 4. silver_studies her sütun için boş (null) oranı (%)
        # ------------------------------------------------------------------
        print("4/7 silver_studies sütun boş oranları hesaplanıyor...")
        ifade_listesi = [
            F.sum(F.when(F.col(c).isNull(), F.lit(1)).otherwise(F.lit(0))).alias(c)
            for c in studies.columns
        ]
        bos_satiri = studies.agg(*ifade_listesi).collect()[0]
        bos_oranlari: dict[str, dict[str, Any]] = {}
        for c in studies.columns:
            bos_n = int(bos_satiri[c])
            bos_oranlari[c] = {
                "bos_sayisi": bos_n,
                "bos_orani_yuzde": round(100.0 * bos_n / n_studies, 2),
            }
        rapor["silver_studies_bos_oranlari"] = bos_oranlari

        # ------------------------------------------------------------------
        # 5. Tarih çevirme başarısızlık oranları
        # ------------------------------------------------------------------
        print("5/7 Tarih çevirme başarısızlık oranları hesaplanıyor...")
        tarih_ifadeleri = []
        for ham, tarih in TARIH_CIFTLERI:
            ham_dolu = F.col(ham).isNotNull() & (F.trim(F.col(ham)) != "")
            tarih_ifadeleri.append(
                F.sum(F.when(ham_dolu, F.lit(1)).otherwise(F.lit(0))).alias(f"{tarih}__dolu")
            )
            tarih_ifadeleri.append(
                F.sum(
                    F.when(ham_dolu & F.col(tarih).isNull(), F.lit(1)).otherwise(F.lit(0))
                ).alias(f"{tarih}__hata")
            )
        t_satir = studies.agg(*tarih_ifadeleri).collect()[0]
        tarih_kalite: dict[str, Any] = {}
        for ham, tarih in TARIH_CIFTLERI:
            dolu = int(t_satir[f"{tarih}__dolu"])
            hata = int(t_satir[f"{tarih}__hata"])
            oran = round(100.0 * hata / dolu, 4) if dolu > 0 else 0.0
            ornekler = []
            if hata > 0:
                ornekler = [
                    r[ham]
                    for r in (
                        studies.filter(
                            F.col(ham).isNotNull()
                            & (F.trim(F.col(ham)) != "")
                            & F.col(tarih).isNull()
                        )
                        .select(ham)
                        .distinct()
                        .limit(5)
                        .collect()
                    )
                ]
            tarih_kalite[tarih] = {
                "ham_dolu": dolu,
                "cevrilemedi": hata,
                "hata_orani_yuzde": oran,
                "ornek_cevrilemeyen": ornekler,
            }
            print(f"    {tarih:<26}: dolu={dolu:>7,}, çevrilemedi={hata:>5,} ({oran:.4f}%)")
        rapor["tarih_cevirme"] = tarih_kalite

        # ------------------------------------------------------------------
        # 6. Türkiye tutarlılığı
        # ------------------------------------------------------------------
        print("6/7 Türkiye tutarlılığı kontrol ediliyor...")
        tr_studies_sayisi = studies.filter(F.col("has_tr_site") == F.lit(True)).count()
        sites = spark.read.format("delta").load(delta_yolu("silver_sites"))
        tr_sites_tekil_nct = (
            sites.filter(F.col("country") == F.lit("Turkey (Türkiye)"))
            .select("nctId")
            .distinct()
            .count()
        )
        tr_sites_toplam = sites.filter(F.col("country") == F.lit("Turkey (Türkiye)")).count()
        rapor["turkiye_tutarliligi"] = {
            "has_tr_site_true": tr_studies_sayisi,
            "silver_sites_tr_tekil_nct": tr_sites_tekil_nct,
            "silver_sites_tr_lokasyon": tr_sites_toplam,
            "esit_mi": tr_studies_sayisi == tr_sites_tekil_nct,
            "beklenen_27588_esit_mi": (tr_studies_sayisi == 27_588)
            and (tr_sites_tekil_nct == 27_588),
        }
        print(
            f"    has_tr_site=True: {tr_studies_sayisi:,} | "
            f"silver_sites TR tekil nctId: {tr_sites_tekil_nct:,} | "
            f"eşit mi: {tr_studies_sayisi == tr_sites_tekil_nct}"
        )

        # ------------------------------------------------------------------
        # 7. En sık 15 hastalık alanı (derivedSection.conditionBrowseModule.ancestors[].term)
        # ------------------------------------------------------------------
        print("7/7 En sık 15 hastalık alanı hesaplanıyor...")
        top15_rows = (
            studies.select(F.explode("hastalik_alanlari").alias("alan"))
            .groupBy("alan")
            .count()
            .orderBy(F.desc("count"))
            .limit(15)
            .collect()
        )
        rapor["en_sik_15_hastalik_alani"] = [
            {"alan": r["alan"], "calisma_sayisi": int(r["count"])} for r in top15_rows
        ]
        for i, item in enumerate(rapor["en_sik_15_hastalik_alani"], 1):
            print(f"    {i:>2}. {item['alan']:<45} : {item['calisma_sayisi']:>8,}")

        gecen_sn = round(time.monotonic() - baslangic, 2)

        # Süreleri birleştir
        sureler = {}
        if SURE_DOSYASI.exists():
            with SURE_DOSYASI.open("r", encoding="utf-8") as f:
                sureler = json.load(f)
        sureler["02c_silver_kalite"] = {"sure_sn": gecen_sn}
        with SURE_DOSYASI.open("w", encoding="utf-8") as f:
            json.dump(sureler, f, ensure_ascii=False, indent=2)

        rapor["sureler"] = sureler

        with KALITE_JSON.open("w", encoding="utf-8") as f:
            json.dump(rapor, f, ensure_ascii=False, indent=2)

        print("\n" + "=" * 60)
        print(f"ADIM 2c — VERİ KALİTE RAPORU TAMAMLANDI ({gecen_sn:.2f} sn)")
        print(f"Özet JSON: {KALITE_JSON}")
        print("=" * 60)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
