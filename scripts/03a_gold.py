"""
ADIM 3a — Etiket, olgunluk filtresi ve sızıntısız Gold özellik tablosunun üretilmesi.
Tamamen yerel PySpark SQL ifadeleri kullanır (Python UDF yok).
Çıktı: data/delta/gold_features
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from pyspark.sql import Window, functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
HUNI_JSON = DELTA_KOK / "_adim03_huni.json"
SURE_JSON = DELTA_KOK / "_adim03_sureler.json"

# Veri tarihi: 2026-11-27 -> 3 yıl öncesi olgunluk eşiği: 2023-11-27
FDAAA_BASLANGIC = "2008-01-01"
OLGUNLUK_ESIGI = "2023-11-27"

MUDAHALE_TURLERI = [
    "DRUG",
    "DEVICE",
    "BIOLOGICAL",
    "PROCEDURE",
    "BEHAVIORAL",
    "DIETARY_SUPPLEMENT",
    "RADIATION",
    "DIAGNOSTIC_TEST",
    "GENETIC",
    "COMBINATION_PRODUCT",
    "OTHER",
]

# Üst düzey 23 MeSH hastalık kategorisi: (sütun_kısa_adı, tam_MeSH_terimi)
# Liste sırası aynı zamanda ana_alan öncelik sırasıdır (Pathological Conditions en sonda).
HASTALIK_KATEGORILERI: list[tuple[str, str]] = [
    ("ha_neoplasms", "Neoplasms"),
    ("ha_cardiovascular", "Cardiovascular Diseases"),
    ("ha_nervous_system", "Nervous System Diseases"),
    ("ha_mental", "Mental Disorders"),
    ("ha_infections", "Infections"),
    ("ha_respiratory", "Respiratory Tract Diseases"),
    ("ha_digestive", "Digestive System Diseases"),
    ("ha_endocrine", "Endocrine System Diseases"),
    ("ha_nutritional_metabolic", "Nutritional and Metabolic Diseases"),
    ("ha_immune", "Immune System Diseases"),
    ("ha_urogenital", "Urogenital Diseases"),
    ("ha_female_urogenital_preg", "Female Urogenital Diseases and Pregnancy Complications"),
    ("ha_musculoskeletal", "Musculoskeletal Diseases"),
    ("ha_hemic_lymphatic", "Hemic and Lymphatic Diseases"),
    ("ha_skin_connective", "Skin and Connective Tissue Diseases"),
    ("ha_eye", "Eye Diseases"),
    ("ha_otorhinolaryngologic", "Otorhinolaryngologic Diseases"),
    ("ha_stomatognathic", "Stomatognathic Diseases"),
    (
        "ha_congenital_neonatal",
        "Congenital, Hereditary, and Neonatal Diseases and Abnormalities",
    ),
    ("ha_wounds_injuries", "Wounds and Injuries"),
    ("ha_chemically_induced", "Chemically-Induced Disorders"),
    ("ha_environmental", "Disorders of Environmental Origin"),
    ("ha_pathological_conditions", "Pathological Conditions, Signs and Symptoms"),
]


def sure_kaydet(anahtar: str, sure_sn: float) -> None:
    """Adım 3 betik çalışma sürelerini kaydeder."""
    SURE_JSON.parent.mkdir(parents=True, exist_ok=True)
    veri = {}
    if SURE_JSON.exists():
        with SURE_JSON.open("r", encoding="utf-8") as f:
            veri = json.load(f)
    veri[anahtar] = round(sure_sn, 2)
    with SURE_JSON.open("w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=2)


def sponsor_gecmisi_hesapla(studies):
    """
    TÜM silver_studies üzerinden KATI zaman-güvenli sponsor geçmişini O(N log N)
    pencere fonksiyonlarıyla (birebir self-join eşdeğeri) hesaplar.

    Katı tanım (j çalışmasının i çalışmasının kayıt anında gerçekten kayıtlı olması):
    - sponsor_onceki_calisma: kayit_j < kayit_i
    - olgunlaşmış önceki çalışma (payda): kayit_j < kayit_i VE (primary_completion_j + 1 yıl) < kayit_i
      <=> max(olgun_j, kayit_j) < kayit_i
    - sonuç bildirmiş önceki çalışma (pay): kayit_j < kayit_i VE olgun_j < kayit_i VE sonuc_j < kayit_i
      <=> max(olgun_j, sonuc_j, kayit_j) < kayit_i
    Not: Her olay günü >= kayit_j olduğundan rangeBetween(unboundedPreceding, -1)
    hiçbir çalışmanın kendi kaydını saymaz (ek kendini dışlama düzeltmesine gerek yoktur).
    """
    baz = studies.select(
        F.col("nctId"),
        F.lower(F.trim(F.col("lead_sponsor_name"))).alias("sponsor_norm"),
        F.col("study_first_submit_date").alias("kayit_t"),
        F.add_months(F.col("primary_completion_date"), 12).alias("olgun_t"),
        F.col("results_first_post_date").alias("sonuc_t"),
    ).withColumn(
        "kayit_gun", F.datediff(F.col("kayit_t"), F.lit("1970-01-01"))
    ).withColumn(
        # Katı tanım: olgunluk olayı max(olgun_t, kayit_t) gününe kaydırılır
        "etkin_olgun_gun",
        F.when(
            F.col("olgun_t").isNotNull(),
            F.datediff(
                F.greatest(F.col("olgun_t"), F.col("kayit_t")),
                F.lit("1970-01-01"),
            ),
        ),
    ).withColumn(
        # Katı tanım: bildirim olayı max(olgun_t, sonuc_t, kayit_t) gününe kaydırılır
        "etkin_bildirim_gun",
        F.when(
            F.col("olgun_t").isNotNull() & F.col("sonuc_t").isNotNull(),
            F.datediff(
                F.greatest(F.col("olgun_t"), F.col("sonuc_t"), F.col("kayit_t")),
                F.lit("1970-01-01"),
            ),
        ),
    )

    # Olay akışı: her çalışma kendi sponsoru için kayıt, olgunluk ve bildirim günlerinde +1 olay üretir
    olay_kayit = baz.select(
        F.col("sponsor_norm"),
        F.col("kayit_gun").alias("gun"),
        F.lit(1).alias("d_kayit"),
        F.lit(0).alias("d_olgun"),
        F.lit(0).alias("d_bildirim"),
    )
    olay_olgun = baz.filter(F.col("etkin_olgun_gun").isNotNull()).select(
        F.col("sponsor_norm"),
        F.col("etkin_olgun_gun").alias("gun"),
        F.lit(0).alias("d_kayit"),
        F.lit(1).alias("d_olgun"),
        F.lit(0).alias("d_bildirim"),
    )
    olay_bildirim = baz.filter(F.col("etkin_bildirim_gun").isNotNull()).select(
        F.col("sponsor_norm"),
        F.col("etkin_bildirim_gun").alias("gun"),
        F.lit(0).alias("d_kayit"),
        F.lit(0).alias("d_olgun"),
        F.lit(1).alias("d_bildirim"),
    )

    # Günlük bazda sıkıştırıp tek pencere geçişiyle kümülatif toplam al (gun < kayit_gun için -1)
    gunluk_olaylar = (
        olay_kayit.unionAll(olay_olgun)
        .unionAll(olay_bildirim)
        .groupBy("sponsor_norm", "gun")
        .agg(
            F.sum("d_kayit").alias("d_kayit"),
            F.sum("d_olgun").alias("d_olgun"),
            F.sum("d_bildirim").alias("d_bildirim"),
        )
    )

    # Sorgu günleri: her sponsorun kayıt tarihleri
    sorgu_gunleri = (
        baz.select("sponsor_norm", F.col("kayit_gun").alias("gun"))
        .distinct()
        .withColumn("d_kayit", F.lit(0))
        .withColumn("d_olgun", F.lit(0))
        .withColumn("d_bildirim", F.lit(0))
    )

    birlesik_gunler = (
        gunluk_olaylar.unionAll(sorgu_gunleri)
        .groupBy("sponsor_norm", "gun")
        .agg(
            F.sum("d_kayit").alias("d_kayit"),
            F.sum("d_olgun").alias("d_olgun"),
            F.sum("d_bildirim").alias("d_bildirim"),
        )
    )

    w = Window.partitionBy("sponsor_norm").orderBy("gun").rangeBetween(
        Window.unboundedPreceding, -1
    )

    sponsor_tarih_ozet = birlesik_gunler.select(
        F.col("sponsor_norm"),
        F.col("gun").alias("kayit_gun"),
        F.coalesce(F.sum("d_kayit").over(w), F.lit(0)).alias("onceki_calisma"),
        F.coalesce(F.sum("d_olgun").over(w), F.lit(0)).alias("onceki_olgun"),
        F.coalesce(F.sum("d_bildirim").over(w), F.lit(0)).alias("onceki_bildirim"),
    )

    # Oranı yuvarlamadan tam double olarak sakla
    sonuc = baz.join(sponsor_tarih_ozet, on=["sponsor_norm", "kayit_gun"], how="left").select(
        F.col("nctId"),
        F.coalesce(F.col("onceki_calisma"), F.lit(0)).cast("int").alias("sponsor_onceki_calisma"),
        F.when(
            F.coalesce(F.col("onceki_olgun"), F.lit(0)) > 0,
            F.coalesce(F.col("onceki_bildirim"), F.lit(0)).cast("double")
            / F.col("onceki_olgun").cast("double"),
        )
        .otherwise(F.lit(None).cast("double"))
        .alias("sponsor_onceki_bildirme_orani"),
        F.when(F.coalesce(F.col("onceki_olgun"), F.lit(0)) == 0, F.lit(1))
        .otherwise(F.lit(0))
        .alias("sponsor_gecmis_yok"),
    )
    return sonuc


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim03a_Gold",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        studies = spark.read.format("delta").load(delta_yolu("silver_studies"))
        interventions = spark.read.format("delta").load(delta_yolu("silver_interventions"))
        conditions_mesh = spark.read.format("delta").load(delta_yolu("silver_conditions_mesh"))

        # ------------------------------------------------------------------
        # 1. Sponsor geçmişini TÜM silver_studies üzerinden hesapla
        # ------------------------------------------------------------------
        print("1/5 Zaman-güvenli sponsor geçmişi hesaplanıyor (tüm silver_studies)...")
        sponsor_gecmis = sponsor_gecmisi_hesapla(studies)

        # ------------------------------------------------------------------
        # 2. Evren filtreleri ve huni sayımları
        # ------------------------------------------------------------------
        print("2/5 Evren filtreleri uygulanıyor...")
        n0 = studies.count()

        df1 = studies.filter(F.col("studyType") == F.lit("INTERVENTIONAL"))
        n1 = df1.count()

        df2 = df1.filter(
            F.col("overallStatus").isin(
                ["COMPLETED", "TERMINATED", "WITHDRAWN", "SUSPENDED", "UNKNOWN"]
            )
        )
        n2 = df2.count()

        df3 = df2.filter(F.col("study_first_submit_date") >= F.to_date(F.lit(FDAAA_BASLANGIC)))
        n3 = df3.count()

        olgunluk_tarihi = F.coalesce(
            F.col("primary_completion_date"),
            F.col("completion_date"),
            F.col("start_date"),
        )
        df4 = df3.filter(
            olgunluk_tarihi.isNotNull() & (olgunluk_tarihi <= F.to_date(F.lit(OLGUNLUK_ESIGI)))
        )
        n4 = df4.count()

        # Revizyon 1 (A2): Kayıttan sonra da en az 3 yıl geçmiş olsun (geriye dönük 2024-2026 kayıtları dışarıda)
        evren = df4.filter(F.col("study_first_submit_date") <= F.to_date(F.lit(OLGUNLUK_ESIGI)))
        n5 = evren.count()

        huni = [
            {"asama": "0. Tüm silver_studies", "satir": n0},
            {"asama": "1. studyType == INTERVENTIONAL", "satir": n1},
            {
                "asama": "2. overallStatus ∈ {COMPLETED, TERMINATED, WITHDRAWN, SUSPENDED, UNKNOWN}",
                "satir": n2,
            },
            {"asama": f"3. study_first_submit_date >= {FDAAA_BASLANGIC}", "satir": n3},
            {
                "asama": f"4. Olgunluk <= {OLGUNLUK_ESIGI} (coalesce(primary_comp, comp, start))",
                "satir": n4,
            },
            {
                "asama": f"5. study_first_submit_date <= {OLGUNLUK_ESIGI} (kayıttan sonra ≥ 3 yıl)",
                "satir": n5,
            },
        ]
        for h in huni:
            print(f"    {h['asama']:<74}: {h['satir']:>8,}")
        with HUNI_JSON.open("w", encoding="utf-8") as f:
            json.dump(huni, f, ensure_ascii=False, indent=2)

        # ------------------------------------------------------------------
        # 3. Müdahale türü bayrakları (silver_interventions) ve MeSH birleşimi
        # ------------------------------------------------------------------
        print("3/5 Müdahale türü bayrakları ve MeSH terim birleşimi hazırlanıyor...")
        mt_ifadeleri = [
            F.max(
                F.when(F.col("intervention_type") == F.lit(tur), F.lit(1)).otherwise(F.lit(0))
            ).alias(f"mt_{tur}")
            for tur in MUDAHALE_TURLERI
        ]
        mt_ozet = interventions.groupBy("nctId").agg(*mt_ifadeleri)

        mesh_ozet = conditions_mesh.groupBy("nctId").agg(
            F.collect_set("mesh_term").alias("_mesh_terms")
        )

        # ------------------------------------------------------------------
        # 4. Özelliklerin birleştirilmesi ve Gold tablosunun oluşturulması
        # ------------------------------------------------------------------
        print("4/5 Gold özellikleri oluşturuluyor...")
        df = (
            evren.join(mt_ozet, on="nctId", how="left")
            .join(mesh_ozet, on="nctId", how="left")
            .join(sponsor_gecmis, on="nctId", how="left")
        )

        # Birleşik MeSH kümesi: hastalik_alanlari (ancestors) ∪ _mesh_terms
        tum_mesh = F.array_union(
            F.coalesce(F.col("hastalik_alanlari"), F.array().cast("array<string>")),
            F.coalesce(F.col("_mesh_terms"), F.array().cast("array<string>")),
        )
        df = df.withColumn("_tum_mesh", tum_mesh)

        # Faz ve std_ages dizileri
        faz_dizi = F.split(F.coalesce(F.col("phases"), F.lit("")), r"\|")
        yas_dizi = F.split(F.coalesce(F.col("std_ages"), F.lit("")), r"\|")

        # Etiketler
        etiket_uclu_col = (
            F.when(
                (F.col("overallStatus") == F.lit("COMPLETED")) & (F.col("hasResults") == F.lit(True)),
                F.lit(0),
            )
            .when(
                F.col("overallStatus").isin(["TERMINATED", "WITHDRAWN", "SUSPENDED"]),
                F.lit(1),
            )
            .when(
                (F.col("overallStatus") == F.lit("COMPLETED"))
                & (F.col("hasResults") == F.lit(False)),
                F.lit(2),
            )
            .otherwise(F.lit(None).cast("int"))
        )

        # Hastalık alanı bayrakları
        ha_sutunlari = [
            F.when(F.array_contains(F.col("_tum_mesh"), F.lit(terim)), F.lit(1))
            .otherwise(F.lit(0))
            .alias(sutun_adi)
            for sutun_adi, terim in HASTALIK_KATEGORILERI
        ]

        # Tek ana_alan sütunu (öncelik sırasına göre; Pathological Conditions en sonda)
        ana_alan_col = None
        for _, terim in HASTALIK_KATEGORILERI:
            kosul = F.array_contains(F.col("_tum_mesh"), F.lit(terim))
            if ana_alan_col is None:
                ana_alan_col = F.when(kosul, F.lit(terim))
            else:
                ana_alan_col = ana_alan_col.when(kosul, F.lit(terim))
        ana_alan_col = ana_alan_col.otherwise(F.lit("BILINMIYOR")).alias("ana_alan")

        # Kategorik yardımcı: boş -> "BILINMIYOR"
        def kat(ad: str) -> F.Column:
            return F.coalesce(F.col(ad).cast("string"), F.lit("BILINMIYOR")).alias(ad)

        # Yaş kırpma [0, 100]
        min_yas_kirp = (
            F.when(F.col("min_age_yil").isNull(), F.lit(None).cast("double"))
            .when(F.col("min_age_yil") < 0.0, F.lit(0.0))
            .when(F.col("min_age_yil") > 100.0, F.lit(100.0))
            .otherwise(F.col("min_age_yil"))
        )
        max_yas_kirp = (
            F.when(F.col("max_age_yil").isNull(), F.lit(None).cast("double"))
            .when(F.col("max_age_yil") < 0.0, F.lit(0.0))
            .when(F.col("max_age_yil") > 100.0, F.lit(100.0))
            .otherwise(F.col("max_age_yil"))
        )

        # Sızıntılı planlanan süre (ay): 1950-2050 dışı yer tutucu tarihleri dışla
        planlanan_sure_ay = F.when(
            F.col("start_date").isNotNull()
            & F.col("primary_completion_date").isNotNull()
            & F.year("start_date").between(1950, 2050)
            & F.year("primary_completion_date").between(1950, 2050),
            F.round(F.months_between("primary_completion_date", "start_date"), 2),
        ).otherwise(F.lit(None).cast("double"))

        gold_df = (
            df.withColumn("etiket_uclu", etiket_uclu_col)
            .withColumn(
                "etiket",
                F.when(F.col("etiket_uclu").isin([1, 2]), F.lit(1))
                .when(F.col("etiket_uclu") == F.lit(0), F.lit(0))
                .otherwise(F.lit(None).cast("int")),
            )
            .withColumn(
                "etiket_unknown_dahil",
                F.when(F.col("etiket_uclu") == F.lit(0), F.lit(0)).otherwise(F.lit(1)),
            )
            .select(
                # Kimlik, denetim ve zamansal bölme
                F.col("nctId"),
                F.col("overallStatus"),
                F.col("etiket_uclu"),
                F.col("etiket"),
                F.col("etiket_unknown_dahil"),
                F.when(F.col("kayit_yili") <= 2016, F.lit("egitim"))
                .when(F.col("kayit_yili").between(2017, 2018), F.lit("dogrulama"))
                .otherwise(F.lit("test"))
                .alias("bolum"),
                # Güvenli kategorik özellikler (boş -> "BILINMIYOR")
                kat("allocation"),
                kat("interventionModel"),
                kat("primaryPurpose"),
                kat("masking"),
                kat("lead_sponsor_class"),
                kat("responsible_party_type"),
                kat("sex"),
                kat("healthy_volunteers"),
                kat("is_fda_regulated_drug"),
                kat("is_fda_regulated_device"),
                kat("oversight_has_dmc"),
                kat("ipd_sharing"),
                # Faz bayrakları
                F.when(F.array_contains(faz_dizi, "EARLY_PHASE1"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("faz_erken1"),
                F.when(F.array_contains(faz_dizi, "PHASE1"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("faz_1"),
                F.when(F.array_contains(faz_dizi, "PHASE2"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("faz_2"),
                F.when(F.array_contains(faz_dizi, "PHASE3"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("faz_3"),
                F.when(F.array_contains(faz_dizi, "PHASE4"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("faz_4"),
                F.when(F.col("phases") == F.lit("NA"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("faz_yok"),
                # Müdahale türü bayrakları
                *[
                    F.coalesce(F.col(f"mt_{tur}"), F.lit(0)).cast("int").alias(f"mt_{tur}")
                    for tur in MUDAHALE_TURLERI
                ],
                # Güvenli sayısal özellikler
                F.col("n_collaborators").cast("int"),
                F.col("n_arm_groups").cast("int"),
                F.col("n_interventions").cast("int"),
                F.col("n_primary_outcomes").cast("int"),
                F.col("n_secondary_outcomes").cast("int"),
                F.col("n_conditions").cast("int"),
                F.col("n_keywords").cast("int"),
                F.col("kayit_yili").cast("int"),
                # Revizyon 1 (A3): Geriye dönük kayıt ve başlangıç tarihi boş bayrakları
                F.when(
                    F.col("start_date").isNotNull()
                    & (F.col("study_first_submit_date") > F.col("start_date")),
                    F.lit(1),
                )
                .otherwise(F.lit(0))
                .alias("geriye_donuk_kayit"),
                F.when(F.col("start_date").isNull(), F.lit(1))
                .otherwise(F.lit(0))
                .alias("baslangic_bos"),
                F.coalesce(F.length("brief_summary"), F.lit(0)).cast("int").alias("ozet_uzunlugu"),
                F.coalesce(F.length("eligibility_criteria"), F.lit(0))
                .cast("int")
                .alias("uygunluk_uzunlugu"),
                # Yaş özellikleri
                min_yas_kirp.alias("min_age_yil"),
                max_yas_kirp.alias("max_age_yil"),
                F.when(F.col("min_age_yil").isNull(), F.lit(1))
                .otherwise(F.lit(0))
                .alias("yas_min_bos"),
                F.when(F.col("max_age_yil").isNull(), F.lit(1))
                .otherwise(F.lit(0))
                .alias("yas_max_bos"),
                F.when(F.array_contains(yas_dizi, "CHILD"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("yas_cocuk"),
                F.when(F.array_contains(yas_dizi, "ADULT"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("yas_yetiskin"),
                F.when(F.array_contains(yas_dizi, "OLDER_ADULT"), F.lit(1))
                .otherwise(F.lit(0))
                .alias("yas_yasli"),
                # Hastalık alanı bayrakları ve tek ana_alan
                *ha_sutunlari,
                ana_alan_col,
                # Sponsor geçmişi (zaman-güvenli)
                F.coalesce(F.col("sponsor_onceki_calisma"), F.lit(0))
                .cast("int")
                .alias("sponsor_onceki_calisma"),
                F.col("sponsor_onceki_bildirme_orani"),
                F.coalesce(F.col("sponsor_gecmis_yok"), F.lit(1))
                .cast("int")
                .alias("sponsor_gecmis_yok"),
                # Türkiye / ABD kontrol değişkenleri
                F.col("has_tr_site").cast("boolean"),
                F.col("has_us_site").cast("boolean"),
                (F.col("has_tr_site") & (F.col("n_countries") == F.lit(1)))
                .cast("boolean")
                .alias("tr_tek_ulke"),
                # Sızıntılı özellikler (yalnız karşılaştırma için, sz_ önekiyle)
                F.when(F.col("enrollment_count") >= 0, F.log1p(F.col("enrollment_count")))
                .otherwise(F.lit(None).cast("double"))
                .alias("sz_enrollment_count"),
                F.coalesce(F.col("enrollment_type"), F.lit("BILINMIYOR")).alias(
                    "sz_enrollment_type"
                ),
                F.coalesce(F.col("start_date_type"), F.lit("BILINMIYOR")).alias(
                    "sz_start_date_type"
                ),
                F.coalesce(F.col("primary_completion_date_type"), F.lit("BILINMIYOR")).alias(
                    "sz_primary_completion_type"
                ),
                F.col("n_locations").cast("int").alias("sz_n_locations"),
                F.col("n_countries").cast("int").alias("sz_n_countries"),
                planlanan_sure_ay.alias("sz_planlanan_sure_ay"),
                F.year("last_update_post_date").cast("int").alias("sz_last_update_yil"),
                # Metin sütunları (Adım 9 PubMedBERT için)
                F.col("briefTitle"),
                F.col("brief_summary"),
                F.col("eligibility_criteria"),
            )
        )

        # ------------------------------------------------------------------
        # 5. Delta olarak yaz ve doğrula
        # ------------------------------------------------------------------
        hedef = delta_yolu("gold_features")
        print(f"5/5 gold_features Delta tablosu yazılıyor: {hedef}")
        (
            gold_df.coalesce(16)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(hedef)
        )

        son_n = spark.read.format("delta").load(hedef).count()
        gecen_sn = time.monotonic() - baslangic
        sure_kaydet("03a_gold", gecen_sn)

        print("\n" + "=" * 60)
        print("ADIM 3a — GOLD TABLOSU TAMAMLANDI")
        print("=" * 60)
        print(f"  Satır sayısı : {son_n:,}")
        print(f"  Sütun sayısı : {len(gold_df.columns)}")
        print(f"  Çalışma süre : {gecen_sn:.2f} sn ({gecen_sn / 60:.2f} dk)")
        print("=" * 60)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
