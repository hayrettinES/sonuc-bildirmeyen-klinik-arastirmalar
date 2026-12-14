"""
ADIM 12a — Kalite kuralları, karantina, hata enjeksiyonu ve idempotentlik kanıtı.

1. silver_studies üzerinde 16 kalite kuralı (12'si "hata", 4'ü "uyarı") çalıştırılır.
   Hata kuralını bozan satırlar, bozdukları kuralların listesiyle silver_studies_karantina
   Delta tablosuna yazılır. Uyarı kuralları satırı karantinaya almaz, yalnız sayılır.
2. Hata enjeksiyonu: 20.000 satırlık bir örnekleme 6 tür hata bilinçli olarak eklenir;
   kuralların her hatayı yakalayıp yakalamadığı, temiz örneklemin taban çizgisiyle kıyaslanır.
3. İdempotentlik: silver_studies, nctId anahtarıyla MERGE kullanan yükleyiciyle boş bir
   hedefe önce yarı, sonra iki kez tam yüklenir. İkinci tam yüklemede 0 ekleme ve 0 güncelleme
   olmalı; hedefin satır sayısı ve içerik özeti kaynakla aynı olmalıdır.

Çıktılar: data/delta/silver_studies_karantina, data/delta/_idem_silver_studies,
reports/olcumler/12a_kalite_karantina.json
"""

from __future__ import annotations

import json
import shutil
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

OLCUM_DIZINI = PROJE_KOKU / "reports" / "olcumler"
CIKTI_JSON = OLCUM_DIZINI / "12a_kalite_karantina.json"
VERI_TARIHI = "2026-11-27"

GECERLI_DURUM = [
    "COMPLETED", "TERMINATED", "WITHDRAWN", "SUSPENDED", "RECRUITING", "NOT_YET_RECRUITING",
    "ACTIVE_NOT_RECRUITING", "ENROLLING_BY_INVITATION", "UNKNOWN", "AVAILABLE",
    "NO_LONGER_AVAILABLE", "TEMPORARILY_NOT_AVAILABLE", "APPROVED_FOR_MARKETING", "WITHHELD",
]
GECERLI_TUR = ["INTERVENTIONAL", "OBSERVATIONAL", "EXPANDED_ACCESS"]
GECERLI_SPONSOR = ["INDUSTRY", "OTHER", "OTHER_GOV", "NIH", "FED", "NETWORK", "INDIV", "UNKNOWN", "AMBIG"]


def kurallar() -> list[tuple[str, str, str, F.Column]]:
    """(kod, düzey, açıklama, ihlal koşulu). Koşul True ise satır kuralı bozar."""
    tarih_bozuk = lambda ham, tarih: F.col(ham).isNotNull() & F.col(tarih).isNull()  # noqa: E731
    return [
        ("R01", "hata", "nctId boş değil ve NCT + 8 rakam biçiminde",
         F.col("nctId").isNull() | ~F.col("nctId").rlike(r"^NCT\d{8}$")),
        ("R02", "hata", "nctId tekil (tekrarın ilk kaydı tutulur)", F.col("_sira") > 1),
        ("R03", "hata", "overallStatus izinli değerlerden biri",
         F.col("overallStatus").isNull() | ~F.col("overallStatus").isin(GECERLI_DURUM)),
        ("R04", "hata", "studyType izinli değerlerden biri",
         F.col("studyType").isNull() | ~F.col("studyType").isin(GECERLI_TUR)),
        ("R05", "hata", "İlk kayıt tarihi dolu ve tarihe çevrilebilir",
         F.col("study_first_submit_date").isNull()),
        ("R06", "hata", "İlk kayıt tarihi veri tarihinden sonra değil",
         F.col("study_first_submit_date") > F.lit(VERI_TARIHI).cast("date")),
        ("R07", "hata", "kayit_yili, ilk kayıt tarihinin yılıyla aynı",
         F.col("kayit_yili") != F.year("study_first_submit_date")),
        ("R08", "hata", "Ham başlangıç tarihi varsa tarihe çevrilebilir",
         tarih_bozuk("start_date_raw", "start_date")),
        ("R09", "hata", "Ham birincil tamamlanma tarihi varsa tarihe çevrilebilir",
         tarih_bozuk("primary_completion_date_raw", "primary_completion_date")),
        ("R10", "hata", "Katılımcı sayısı negatif değil ve 10 milyonu aşmıyor",
         (F.col("enrollment_count") < 0) | (F.col("enrollment_count") > 10_000_000)),
        ("R11", "hata", "En küçük yaş en büyük yaştan büyük değil",
         F.col("min_age_yil") > F.col("max_age_yil")),
        ("R12", "hata", "Sonuç bayrağı varsa sonuç yayın tarihi de var",
         F.col("hasResults") & F.col("results_first_post_date").isNull()),
        ("R13", "uyari", "Birincil tamamlanma, başlangıçtan önce değil",
         F.col("primary_completion_date") < F.col("start_date")),
        ("R14", "uyari", "Ülke sayısı merkez sayısını aşmıyor",
         (F.col("n_locations") > 0) & (F.col("n_countries") > F.col("n_locations"))),
        ("R15", "uyari", "lead_sponsor_class izinli değerlerden biri",
         F.col("lead_sponsor_class").isNull() | ~F.col("lead_sponsor_class").isin(GECERLI_SPONSOR)),
        ("R16", "uyari", "has_tr_site, merkez tablosundaki Türkiye kaydıyla tutarlı",
         F.col("has_tr_site") != F.col("_tr_merkezde")),
    ]


def kurallari_uygula(df: DataFrame, tr_nct: DataFrame) -> DataFrame:
    """Her satıra ihlal ettiği hata ve uyarı kurallarının listesini ekler."""
    pencere = __import__("pyspark.sql.window", fromlist=["Window"]).Window.partitionBy("nctId").orderBy(
        F.col("last_update_post_date").desc_nulls_last()
    )
    df = (
        df.withColumn("_sira", F.row_number().over(pencere))
        .join(tr_nct.withColumn("_tr_merkezde", F.lit(True)), on="nctId", how="left")
        .withColumn("_tr_merkezde", F.coalesce(F.col("_tr_merkezde"), F.lit(False)))
    )
    hata = [F.when(F.coalesce(kosul, F.lit(False)), F.lit(kod)) for kod, duzey, _, kosul in kurallar() if duzey == "hata"]
    uyari = [F.when(F.coalesce(kosul, F.lit(False)), F.lit(kod)) for kod, duzey, _, kosul in kurallar() if duzey == "uyari"]
    return df.withColumn("hata_kurallari", F.array_compact(F.array(*hata))).withColumn(
        "uyari_kurallari", F.array_compact(F.array(*uyari))
    )


def kural_sayimlari(df: DataFrame) -> dict[str, int]:
    satir = df.select(
        *[F.sum(F.array_contains("hata_kurallari", kod).cast("int")).alias(kod) for kod, d, _, _ in kurallar() if d == "hata"],
        *[F.sum(F.array_contains("uyari_kurallari", kod).cast("int")).alias(kod) for kod, d, _, _ in kurallar() if d == "uyari"],
    ).first()
    return {k: int(v or 0) for k, v in satir.asDict().items()}


def hata_enjekte_et(ornek: DataFrame) -> tuple[DataFrame, dict[str, dict]]:
    """Örnekleme 6 tür bilinçli hata ekler; her türün hangi kuralla yakalanması gerektiğini döndürür."""
    ornek = ornek.withColumn("_r", F.rand(seed=7))
    plan = {
        "E1 tekrarlı kayıt (aynı nctId ikinci kez)": ("R02", (0.00, 0.01)),
        "E2 bozuk nctId": ("R01", (0.01, 0.02)),
        "E3 geçersiz durum değeri": ("R03", (0.02, 0.03)),
        "E4 negatif katılımcı sayısı": ("R10", (0.03, 0.04)),
        "E5 gelecekteki kayıt tarihi": ("R06", (0.04, 0.05)),
        "E6 sonuç bayrağı var, sonuç tarihi yok": ("R12", (0.05, 0.06)),
    }
    aralik = lambda a, b: (F.col("_r") >= a) & (F.col("_r") < b)  # noqa: E731
    p = {k: v[1] for k, v in plan.items()}
    bozuk = (
        ornek.withColumn("nctId", F.when(aralik(*p["E2 bozuk nctId"]), F.concat(F.lit("XX"), F.col("nctId"))).otherwise(F.col("nctId")))
        .withColumn("overallStatus", F.when(aralik(*p["E3 geçersiz durum değeri"]), F.lit("BITTI_GALIBA")).otherwise(F.col("overallStatus")))
        .withColumn("enrollment_count", F.when(aralik(*p["E4 negatif katılımcı sayısı"]), F.lit(-5)).otherwise(F.col("enrollment_count")))
        .withColumn("study_first_submit_date", F.when(aralik(*p["E5 gelecekteki kayıt tarihi"]), F.lit("2031-01-01").cast("date")).otherwise(F.col("study_first_submit_date")))
        .withColumn("kayit_yili", F.when(aralik(*p["E5 gelecekteki kayıt tarihi"]), F.lit(2031)).otherwise(F.col("kayit_yili")))
        .withColumn("hasResults", F.when(aralik(*p["E6 sonuç bayrağı var, sonuç tarihi yok"]), F.lit(True)).otherwise(F.col("hasResults")))
        .withColumn("results_first_post_date", F.when(aralik(*p["E6 sonuç bayrağı var, sonuç tarihi yok"]), F.lit(None).cast("date")).otherwise(F.col("results_first_post_date")))
    )
    tekrar = ornek.where(aralik(*p["E1 tekrarlı kayıt (aynı nctId ikinci kez)"])).withColumn(
        "last_update_post_date", F.date_sub(F.col("last_update_post_date"), 1)
    )
    bozuk = bozuk.unionByName(tekrar).drop("_r")
    sayilar = {k: ornek.where(aralik(*v[1])).count() for k, v in plan.items()}
    return bozuk, {k: {"kural": plan[k][0], "enjekte_edilen": sayilar[k]} for k in plan}


def ozet_hash(df: DataFrame) -> int:
    """Satır sırasından bağımsız içerik özeti: tüm sütunların xxhash64 toplamı."""
    sutunlar = [c for c in df.columns if not c.startswith("_")]
    return int(df.select(F.sum(F.xxhash64(*sutunlar).cast("decimal(38,0)")).alias("h")).first()["h"])


def merge_yukle(spark, kaynak: DataFrame, hedef_yolu: str) -> dict:
    """nctId anahtarıyla idempotent yükleme: değişen kayıt güncellenir, yeni kayıt eklenir."""
    hedef = DeltaTable.forPath(spark, hedef_yolu)
    t0 = time.monotonic()
    (
        hedef.alias("h")
        .merge(kaynak.alias("k"), "h.nctId = k.nctId")
        .whenMatchedUpdateAll(condition="NOT (h.last_update_post_date <=> k.last_update_post_date) OR NOT (h.overallStatus <=> k.overallStatus)")
        .whenNotMatchedInsertAll()
        .execute()
    )
    sure = round(time.monotonic() - t0, 2)
    son = hedef.history(1).select("version", "operationMetrics").first()
    m = son["operationMetrics"]
    return {
        "surum": int(son["version"]),
        "sure_sn": sure,
        "eklenen": int(m.get("numTargetRowsInserted", 0)),
        "guncellenen": int(m.get("numTargetRowsUpdated", 0)),
        "kaynak_satir": int(m.get("numSourceRows", 0)),
    }


def main() -> int:
    t_bas = time.monotonic()
    OLCUM_DIZINI.mkdir(parents=True, exist_ok=True)
    spark = spark_oturumu_olustur(uygulama_adi="Adim12a_Kalite", driver_memory="8g")
    sonuc: dict = {}

    studies = spark.read.format("delta").load(delta_yolu("silver_studies"))
    tr_nct = (
        spark.read.format("delta").load(delta_yolu("silver_sites"))
        .where(F.col("country").isin("Turkey", "Turkey (Türkiye)", "Türkiye")).select("nctId").distinct()
    )

    # 1) Kurallar ve karantina
    print("1) 16 kalite kuralı silver_studies üzerinde çalışıyor...", flush=True)
    t0 = time.monotonic()
    denetli = kurallari_uygula(studies, tr_nct).cache()
    toplam = denetli.count()
    sayim = kural_sayimlari(denetli)
    karantina = denetli.where(F.size("hata_kurallari") > 0).drop("_sira", "_tr_merkezde")
    karantina.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(delta_yolu("silver_studies_karantina"))
    n_karantina = spark.read.format("delta").load(delta_yolu("silver_studies_karantina")).count()
    sonuc["kurallar"] = [
        {"kod": kod, "duzey": duzey, "aciklama": aciklama, "ihlal_satir": sayim[kod]}
        for kod, duzey, aciklama, _ in kurallar()
    ]
    sonuc["karantina"] = {
        "toplam_satir": toplam,
        "karantinaya_alinan": n_karantina,
        "temiz_satir": toplam - n_karantina,
        "karantina_orani_yuzde": round(100 * n_karantina / toplam, 4),
        "uyarili_satir": denetli.where(F.size("uyari_kurallari") > 0).count(),
        "sure_sn": round(time.monotonic() - t0, 2),
    }
    print(json.dumps(sonuc["karantina"], ensure_ascii=False), flush=True)
    for k in sonuc["kurallar"]:
        print(f"  {k['kod']} [{k['duzey']}] {k['ihlal_satir']:>8,}  {k['aciklama']}", flush=True)
    denetli.unpersist()

    # 2) Hata enjeksiyonu
    print("2) Hata enjeksiyonu (20.000 satırlık örneklem)...", flush=True)
    ornek = studies.orderBy(F.xxhash64("nctId")).limit(20_000).cache()
    ornek.count()
    taban = kural_sayimlari(kurallari_uygula(ornek, tr_nct))
    bozuk, plan = hata_enjekte_et(ornek)
    sonra = kural_sayimlari(kurallari_uygula(bozuk, tr_nct))
    enjeksiyon = []
    for ad, bilgi in plan.items():
        kod = bilgi["kural"]
        yakalanan = sonra[kod] - taban[kod]
        enjeksiyon.append({
            "hata": ad, "kural": kod, "enjekte_edilen": bilgi["enjekte_edilen"],
            "taban_ihlal": taban[kod], "enjeksiyon_sonrasi_ihlal": sonra[kod],
            "yakalanan": yakalanan, "yakalandi": yakalanan == bilgi["enjekte_edilen"],
        })
        print(f"  {ad:<42} enjekte={bilgi['enjekte_edilen']:>4} yakalanan={yakalanan:>4} ({kod})", flush=True)
    sonuc["hata_enjeksiyonu"] = enjeksiyon
    ornek.unpersist()

    # 3) İdempotentlik (MERGE)
    print("3) MERGE ile idempotent yükleme...", flush=True)
    hedef_yolu = delta_yolu("_idem_silver_studies")
    shutil.rmtree(hedef_yolu, ignore_errors=True)
    studies.limit(0).write.format("delta").save(hedef_yolu)
    yari = studies.where(F.abs(F.xxhash64("nctId")) % 2 == 0)
    adimlar = [
        ("1. yükleme: kaynağın yarısı", merge_yukle(spark, yari, hedef_yolu)),
        ("2. yükleme: kaynağın tamamı", merge_yukle(spark, studies, hedef_yolu)),
        ("3. yükleme: aynı kaynak tekrar", merge_yukle(spark, studies, hedef_yolu)),
    ]
    hedef_df = spark.read.format("delta").load(hedef_yolu)
    sonuc["idempotentlik"] = {
        "adimlar": [{"adim": a, **m} for a, m in adimlar],
        "kaynak_satir": studies.count(),
        "hedef_satir": hedef_df.count(),
        "kaynak_ozet": ozet_hash(studies),
        "hedef_ozet": ozet_hash(hedef_df),
    }
    sonuc["idempotentlik"]["ozetler_ayni"] = sonuc["idempotentlik"]["kaynak_ozet"] == sonuc["idempotentlik"]["hedef_ozet"]
    for a, m in adimlar:
        print(f"  {a:<34} eklenen={m['eklenen']:>7,} güncellenen={m['guncellenen']:>7,} ({m['sure_sn']} sn)", flush=True)
    print(f"  satır kaynak={sonuc['idempotentlik']['kaynak_satir']:,} hedef={sonuc['idempotentlik']['hedef_satir']:,} özet aynı={sonuc['idempotentlik']['ozetler_ayni']}", flush=True)

    sonuc["toplam_sure_sn"] = round(time.monotonic() - t_bas, 2)
    CIKTI_JSON.write_text(json.dumps(sonuc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Tamamlandı ({sonuc['toplam_sure_sn']} sn) -> {CIKTI_JSON}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
