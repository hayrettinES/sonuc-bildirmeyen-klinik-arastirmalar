"""
ADIM 2b — Bronze Delta tablosundan düzleştirilmiş Silver Delta tablolarının üretilmesi.
Üretilen tablolar (data/delta/ altında):
  - silver_studies
  - silver_sites
  - silver_interventions
  - silver_conditions
  - silver_conditions_mesh
  - silver_sponsors

Etik kural: Kişi adları (overallOfficials, centralContacts, locations[].contacts,
responsibleParty.investigatorFullName) Silver katmanına alınmaz.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from pyspark.sql import Column, DataFrame, functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

SURE_DOSYASI = PROJE_KOKU / "data" / "delta" / "_adim02_sureler.json"


def dizi_uzunlugu(sutun: Column) -> Column:
    """Null dizilerde -1 yerine 0 döndüren güvenli dizi uzunluğu ifadesi."""
    return F.when(sutun.isNull(), F.lit(0)).otherwise(F.size(sutun))


def tarih_cevir(ham_sutun: Column) -> Column:
    """
    'YYYY-MM-DD' biçimini doğrudan, 'YYYY-MM' biçimini ayın 1'i ('YYYY-MM-01')
    olarak DATE tipine çevirir. Diğer biçimlerde NULL döner.
    """
    temiz = F.trim(ham_sutun)
    return (
        F.when(temiz.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(temiz, "yyyy-MM-dd"))
        .when(
            temiz.rlike(r"^\d{4}-\d{2}$"),
            F.to_date(F.concat(temiz, F.lit("-01")), "yyyy-MM-dd"),
        )
        .otherwise(F.lit(None).cast("date"))
    )


def yas_yila_cevir(yas_sutun: Column) -> Column:
    """
    '18 Years', '6 Months', '2 Weeks', '30 Days', '12 Hours', '30 Minutes'
    gibi yaş metinlerini yıl (double) birimine çevirir.
    """
    temiz = F.trim(yas_sutun)
    sayi = F.regexp_extract(temiz, r"^(\d+(?:\.\d+)?)", 1).cast("double")
    birim = F.lower(F.regexp_extract(temiz, r"^\d+(?:\.\d+)?\s+([A-Za-z]+)", 1))

    return (
        F.when(sayi.isNull(), F.lit(None).cast("double"))
        .when(birim.startswith("year"), sayi)
        .when(birim.startswith("month"), F.round(sayi / F.lit(12.0), 4))
        .when(birim.startswith("week"), F.round(sayi / F.lit(52.1775), 4))
        .when(birim.startswith("day"), F.round(sayi / F.lit(365.25), 4))
        .when(birim.startswith("hour"), F.round(sayi / F.lit(365.25 * 24.0), 6))
        .when(birim.startswith("minute"), F.round(sayi / F.lit(365.25 * 24.0 * 60.0), 6))
        .otherwise(F.lit(None).cast("double"))
    )


def delta_yaz(df: DataFrame, tablo_adi: str, bolum_sayisi: int) -> int:
    """DataFrame'i Delta formatında yazar ve satır sayısını döndürür."""
    hedef = delta_yolu(tablo_adi)
    (
        df.coalesce(bolum_sayisi)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(hedef)
    )
    return df.sparkSession.read.format("delta").load(hedef).count()


def sure_kaydet(anahtar: str, sure_sn: float, ekstra: dict | None = None) -> None:
    """Adım 2 betik çalışma sürelerini ortak JSON dosyasına kaydeder."""
    SURE_DOSYASI.parent.mkdir(parents=True, exist_ok=True)
    veri = {}
    if SURE_DOSYASI.exists():
        with SURE_DOSYASI.open("r", encoding="utf-8") as f:
            veri = json.load(f)
    kayit = {"sure_sn": round(sure_sn, 2)}
    if ekstra:
        kayit.update(ekstra)
    veri[anahtar] = kayit
    with SURE_DOSYASI.open("w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=2)


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim02b_Silver",
        driver_memory="8g",
        shuffle_partitions=64,
        ek_ayarlar={
            "spark.sql.parquet.datetimeRebaseModeInWrite": "CORRECTED",
            "spark.sql.parquet.int96RebaseModeInWrite": "CORRECTED",
        },
    )

    try:
        bronze = spark.read.format("delta").load(delta_yolu("bronze_studies"))

        ps = F.col("protocolSection")
        ds = F.col("derivedSection")
        locs = ps["contactsLocationsModule"]["locations"]
        phases_col = ps["designModule"]["phases"]
        std_ages_col = ps["eligibilityModule"]["stdAges"]
        ancestors_col = ds["conditionBrowseModule"]["ancestors"]

        # ------------------------------------------------------------------
        # a) silver_studies — çalışma başına 1 satır
        # ------------------------------------------------------------------
        print("1/6 silver_studies üretiliyor...")
        silver_studies = bronze.select(
            ps["identificationModule"]["nctId"].alias("nctId"),
            ps["identificationModule"]["briefTitle"].alias("briefTitle"),
            ps["identificationModule"]["officialTitle"].alias("officialTitle"),
            ps["statusModule"]["overallStatus"].alias("overallStatus"),
            ps["statusModule"]["whyStopped"].alias("whyStopped"),
            F.col("hasResults").alias("hasResults"),
            ps["designModule"]["studyType"].alias("studyType"),
            F.when(
                phases_col.isNotNull() & (F.size(phases_col) > 0),
                F.array_join(F.array_sort(phases_col), "|"),
            )
            .otherwise(F.lit("NA"))
            .alias("phases"),
            ps["designModule"]["designInfo"]["allocation"].alias("allocation"),
            ps["designModule"]["designInfo"]["interventionModel"].alias("interventionModel"),
            ps["designModule"]["designInfo"]["primaryPurpose"].alias("primaryPurpose"),
            ps["designModule"]["designInfo"]["maskingInfo"]["masking"].alias("masking"),
            ps["designModule"]["enrollmentInfo"]["count"].alias("enrollment_count"),
            ps["designModule"]["enrollmentInfo"]["type"].alias("enrollment_type"),
            # Tarih alanları (ham + DATE + tip)
            ps["statusModule"]["startDateStruct"]["date"].alias("start_date_raw"),
            tarih_cevir(ps["statusModule"]["startDateStruct"]["date"]).alias("start_date"),
            ps["statusModule"]["startDateStruct"]["type"].alias("start_date_type"),
            ps["statusModule"]["primaryCompletionDateStruct"]["date"].alias(
                "primary_completion_date_raw"
            ),
            tarih_cevir(ps["statusModule"]["primaryCompletionDateStruct"]["date"]).alias(
                "primary_completion_date"
            ),
            ps["statusModule"]["primaryCompletionDateStruct"]["type"].alias(
                "primary_completion_date_type"
            ),
            ps["statusModule"]["completionDateStruct"]["date"].alias("completion_date_raw"),
            tarih_cevir(ps["statusModule"]["completionDateStruct"]["date"]).alias(
                "completion_date"
            ),
            ps["statusModule"]["completionDateStruct"]["type"].alias("completion_date_type"),
            ps["statusModule"]["studyFirstSubmitDate"].alias("study_first_submit_date_raw"),
            tarih_cevir(ps["statusModule"]["studyFirstSubmitDate"]).alias(
                "study_first_submit_date"
            ),
            ps["statusModule"]["studyFirstPostDateStruct"]["date"].alias(
                "study_first_post_date_raw"
            ),
            tarih_cevir(ps["statusModule"]["studyFirstPostDateStruct"]["date"]).alias(
                "study_first_post_date"
            ),
            ps["statusModule"]["resultsFirstPostDateStruct"]["date"].alias(
                "results_first_post_date_raw"
            ),
            tarih_cevir(ps["statusModule"]["resultsFirstPostDateStruct"]["date"]).alias(
                "results_first_post_date"
            ),
            ps["statusModule"]["lastUpdatePostDateStruct"]["date"].alias(
                "last_update_post_date_raw"
            ),
            tarih_cevir(ps["statusModule"]["lastUpdatePostDateStruct"]["date"]).alias(
                "last_update_post_date"
            ),
            # Kayıt yılı
            F.year(tarih_cevir(ps["statusModule"]["studyFirstSubmitDate"])).alias("kayit_yili"),
            # Sponsor & denetim (kişi adı olmadan)
            ps["sponsorCollaboratorsModule"]["leadSponsor"]["name"].alias("lead_sponsor_name"),
            ps["sponsorCollaboratorsModule"]["leadSponsor"]["class"].alias("lead_sponsor_class"),
            ps["sponsorCollaboratorsModule"]["responsibleParty"]["type"].alias(
                "responsible_party_type"
            ),
            dizi_uzunlugu(ps["sponsorCollaboratorsModule"]["collaborators"]).alias(
                "n_collaborators"
            ),
            ps["oversightModule"]["isFdaRegulatedDrug"].alias("is_fda_regulated_drug"),
            ps["oversightModule"]["isFdaRegulatedDevice"].alias("is_fda_regulated_device"),
            ps["oversightModule"]["oversightHasDmc"].alias("oversight_has_dmc"),
            # Uygunluk ölçütleri
            ps["eligibilityModule"]["healthyVolunteers"].alias("healthy_volunteers"),
            ps["eligibilityModule"]["sex"].alias("sex"),
            yas_yila_cevir(ps["eligibilityModule"]["minimumAge"]).alias("min_age_yil"),
            yas_yila_cevir(ps["eligibilityModule"]["maximumAge"]).alias("max_age_yil"),
            F.when(
                std_ages_col.isNotNull() & (F.size(std_ages_col) > 0),
                F.array_join(std_ages_col, "|"),
            )
            .otherwise(F.lit(None).cast("string"))
            .alias("std_ages"),
            # Sayımlar
            dizi_uzunlugu(ps["armsInterventionsModule"]["armGroups"]).alias("n_arm_groups"),
            dizi_uzunlugu(ps["armsInterventionsModule"]["interventions"]).alias(
                "n_interventions"
            ),
            dizi_uzunlugu(ps["outcomesModule"]["primaryOutcomes"]).alias("n_primary_outcomes"),
            dizi_uzunlugu(ps["outcomesModule"]["secondaryOutcomes"]).alias(
                "n_secondary_outcomes"
            ),
            dizi_uzunlugu(ps["conditionsModule"]["conditions"]).alias("n_conditions"),
            dizi_uzunlugu(ps["conditionsModule"]["keywords"]).alias("n_keywords"),
            dizi_uzunlugu(locs).alias("n_locations"),
            F.when(locs.isNull(), F.lit(0))
            .otherwise(
                F.size(
                    F.array_distinct(
                        F.filter(
                            F.transform(locs, lambda x: x["country"]),
                            lambda c: c.isNotNull(),
                        )
                    )
                )
            )
            .alias("n_countries"),
            F.coalesce(
                F.exists(locs, lambda x: x["country"] == F.lit("United States")),
                F.lit(False),
            ).alias("has_us_site"),
            F.coalesce(
                F.exists(locs, lambda x: x["country"] == F.lit("Turkey (Türkiye)")),
                F.lit(False),
            ).alias("has_tr_site"),
            # Metin ve paylaşım alanları
            ps["ipdSharingStatementModule"]["ipdSharing"].alias("ipd_sharing"),
            ps["descriptionModule"]["briefSummary"].alias("brief_summary"),
            ps["eligibilityModule"]["eligibilityCriteria"].alias("eligibility_criteria"),
            # Hastalık alanları: API v2.0.5'te browseBranches yerine conditionBrowseModule.ancestors[].term mevcut
            F.when(
                ancestors_col.isNotNull() & (F.size(ancestors_col) > 0),
                F.array_distinct(
                    F.filter(
                        F.transform(ancestors_col, lambda x: x["term"]),
                        lambda t: t.isNotNull(),
                    )
                ),
            )
            .otherwise(F.lit(None).cast("array<string>"))
            .alias("hastalik_alanlari"),
        )
        n_studies = delta_yaz(silver_studies, "silver_studies", bolum_sayisi=32)
        print(f"    -> silver_studies: {n_studies:,} satır")

        # ------------------------------------------------------------------
        # b) silver_sites — lokasyon başına 1 satır (kişi bilgisi olmadan)
        # ------------------------------------------------------------------
        print("2/6 silver_sites üretiliyor...")
        silver_sites = (
            bronze.select(
                ps["identificationModule"]["nctId"].alias("nctId"),
                F.explode(locs).alias("lok"),
            )
            .select(
                F.col("nctId"),
                F.col("lok.facility").alias("facility"),
                F.col("lok.city").alias("city"),
                F.col("lok.state").alias("state"),
                F.col("lok.zip").alias("zip"),
                F.col("lok.country").alias("country"),
                F.col("lok.geoPoint.lat").alias("lat"),
                F.col("lok.geoPoint.lon").alias("lon"),
                F.col("lok.status").alias("site_status"),
            )
        )
        n_sites = delta_yaz(silver_sites, "silver_sites", bolum_sayisi=32)
        print(f"    -> silver_sites: {n_sites:,} satır")

        # ------------------------------------------------------------------
        # c) silver_interventions
        # ------------------------------------------------------------------
        print("3/6 silver_interventions üretiliyor...")
        silver_interventions = (
            bronze.select(
                ps["identificationModule"]["nctId"].alias("nctId"),
                F.explode(ps["armsInterventionsModule"]["interventions"]).alias("intv"),
            )
            .select(
                F.col("nctId"),
                F.col("intv.type").alias("intervention_type"),
                F.col("intv.name").alias("intervention_name"),
            )
        )
        n_interventions = delta_yaz(silver_interventions, "silver_interventions", bolum_sayisi=16)
        print(f"    -> silver_interventions: {n_interventions:,} satır")

        # ------------------------------------------------------------------
        # d) silver_conditions ve silver_conditions_mesh
        # ------------------------------------------------------------------
        print("4/6 silver_conditions üretiliyor...")
        silver_conditions = bronze.select(
            ps["identificationModule"]["nctId"].alias("nctId"),
            F.explode(ps["conditionsModule"]["conditions"]).alias("condition"),
        )
        n_conditions = delta_yaz(silver_conditions, "silver_conditions", bolum_sayisi=16)
        print(f"    -> silver_conditions: {n_conditions:,} satır")

        print("5/6 silver_conditions_mesh üretiliyor...")
        silver_conditions_mesh = (
            bronze.select(
                ps["identificationModule"]["nctId"].alias("nctId"),
                F.explode(ds["conditionBrowseModule"]["meshes"]).alias("m"),
            )
            .select(
                F.col("nctId"),
                F.col("m.id").alias("mesh_id"),
                F.col("m.term").alias("mesh_term"),
            )
        )
        n_conditions_mesh = delta_yaz(
            silver_conditions_mesh, "silver_conditions_mesh", bolum_sayisi=16
        )
        print(f"    -> silver_conditions_mesh: {n_conditions_mesh:,} satır")

        # ------------------------------------------------------------------
        # e) silver_sponsors (LEAD + COLLABORATOR)
        # ------------------------------------------------------------------
        print("6/6 silver_sponsors üretiliyor...")
        lead_df = (
            bronze.select(
                ps["identificationModule"]["nctId"].alias("nctId"),
                ps["sponsorCollaboratorsModule"]["leadSponsor"]["name"].alias("sponsor_name"),
                ps["sponsorCollaboratorsModule"]["leadSponsor"]["class"].alias("sponsor_class"),
                F.lit("LEAD").alias("rol"),
            )
            .filter(F.col("sponsor_name").isNotNull())
        )
        collab_df = (
            bronze.select(
                ps["identificationModule"]["nctId"].alias("nctId"),
                F.explode(ps["sponsorCollaboratorsModule"]["collaborators"]).alias("c"),
            )
            .select(
                F.col("nctId"),
                F.col("c.name").alias("sponsor_name"),
                F.col("c.class").alias("sponsor_class"),
                F.lit("COLLABORATOR").alias("rol"),
            )
            .filter(F.col("sponsor_name").isNotNull())
        )
        silver_sponsors = lead_df.unionByName(collab_df)
        n_sponsors = delta_yaz(silver_sponsors, "silver_sponsors", bolum_sayisi=16)
        print(f"    -> silver_sponsors: {n_sponsors:,} satır")

        gecen_sn = time.monotonic() - baslangic
        sure_kaydet(
            "02b_silver",
            gecen_sn,
            {
                "satir_sayilari": {
                    "silver_studies": n_studies,
                    "silver_sites": n_sites,
                    "silver_interventions": n_interventions,
                    "silver_conditions": n_conditions,
                    "silver_conditions_mesh": n_conditions_mesh,
                    "silver_sponsors": n_sponsors,
                }
            },
        )

        print("\n" + "=" * 60)
        print("ADIM 2b — SILVER TABLOLARI TAMAMLANDI")
        print("=" * 60)
        print(f"  Toplam süre: {gecen_sn:.2f} sn ({gecen_sn / 60:.2f} dk)")
        print("=" * 60)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
