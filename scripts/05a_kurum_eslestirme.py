"""
ADIM 5a — MinHash-LSH ile Türkiye kurum adlarının eşleştirilmesi.
  --orneklem : 4 Jaccard mesafe bandından tabakalı 200 aday çifti örnekler
               (data/etiket/kurum_altin_kume_taslak.csv).
  (varsayılan): data/etiket/kurum_altin_kume.csv üzerinden 0.3/0.4/0.5/0.6
               eşiklerini değerlendirir, en iyi eşikle bağlı bileşenleri bulur,
               zincirleme riskini denetler ve Delta tablolarını üretir:
                 - data/delta/silver_tr_kurum_eslesme
                 - data/delta/gold_tr_kurum (yalnız iç kullanım)
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from pyspark.ml.feature import CountVectorizer, MinHashLSH
from pyspark.sql import Column, DataFrame, functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
ETIKET_DIZINI = PROJE_KOKU / "data" / "etiket"
ALTIN_KUME_CSV = ETIKET_DIZINI / "kurum_altin_kume.csv"
TASLAK_CSV = ETIKET_DIZINI / "kurum_altin_kume_taslak.csv"
OZET_JSON = DELTA_KOK / "_adim05a_eslestirme.json"

ESIKLER = [0.3, 0.4, 0.5, 0.6]

# Zincirleme riski denetimi için başlıca Türkiye şehir adları (ASCII normalize)
TR_SEHIRLER = {
    "adana", "adiyaman", "afyon", "afyonkarahisar", "agri", "aksaray", "amasya",
    "ankara", "antalya", "ardahan", "artvin", "aydin", "balikesir", "bartin",
    "batman", "bayburt", "bilecik", "bingol", "bitlis", "bolu", "burdur", "bursa",
    "canakkale", "cankiri", "corum", "denizli", "diyarbakir", "duzce", "edirne",
    "elazig", "erzincan", "erzurum", "eskisehir", "gaziantep", "giresun", "gumushane",
    "hakkari", "hatay", "igdir", "isparta", "istanbul", "izmir", "kahramanmaras",
    "karabuk", "karaman", "kars", "kastamonu", "kayseri", "kirikkale", "kirklareli",
    "kirsehir", "kilis", "kocaeli", "konya", "kutahya", "malatya", "manisa", "mardin",
    "mersin", "mugla", "mus", "nevsehir", "nigde", "ordu", "osmaniye", "rize",
    "sakarya", "samsun", "siirt", "sinop", "sivas", "sanliurfa", "sirnak", "tekirdag",
    "tokat", "trabzon", "tunceli", "usak", "van", "yalova", "yozgat", "zonguldak",
}


def kurum_adi_normalize_spark(sutun: Column) -> Column:
    """
    Yerel Spark SQL ifadeleriyle Türkçe kurum adı normalizasyonu:
    - Türkçe karakterleri ASCII'ye çevirir
    - Küçük harfe çevirir, noktalama işaretlerini boşluk yapar
    - Yaygın kısaltmaları açar ve TR/EN eş kelimeleri tek forma indirger
    """
    # Önce büyük/küçük Türkçe harfleri ASCII'ye çevir (İ -> i, I -> i)
    c = F.translate(
        sutun,
        "İIıŞşĞğÜüÖöÇç",
        "iiissgguuoocc",
    )
    c = F.lower(c)
    c = F.regexp_replace(c, r"[^a-z0-9]+", " ")
    c = F.trim(F.regexp_replace(c, r"\s+", " "))

    # Kısaltmalar ve TR/EN eşleştirme sözlüğü (kelime sınırlarıyla)
    donusumler = [
        (r"\bsbu\b", "health sciences university"),
        (r"\bsaglik bilimleri\b", "health sciences"),
        (r"\beah\b", "training and research hospital"),
        (r"\btrh\b", "training and research hospital"),
        (r"\begitim ve arastirma\b", "training and research"),
        (r"\begitim arastirma\b", "training and research"),
        (r"\begt ve arast\b", "training and research"),
        (r"\begt arast\b", "training and research"),
        (r"\begt\b", "training"),
        (r"\begitim\b", "training"),
        (r"\barastirma\b", "research"),
        (r"\barast\b", "research"),
        (r"\buniv\b", "university"),
        (r"\buniversitesi\b", "university"),
        (r"\buniversite\b", "university"),
        (r"\bhastanesi\b", "hospital"),
        (r"\bhastane\b", "hospital"),
        (r"\bhast\b", "hospital"),
        (r"\bhosp\b", "hospital"),
        (r"\btip fakultesi\b", "faculty of medicine"),
        (r"\btip fak\b", "faculty of medicine"),
        (r"\bmedical faculty\b", "faculty of medicine"),
        (r"\bschool of medicine\b", "faculty of medicine"),
        (r"\bfakultesi\b", "faculty"),
        (r"\bfak\b", "faculty"),
        (r"\bsehir\b", "city"),
        (r"\bdevlet\b", "state"),
        (r"\bozel\b", "private"),
        (r"\bve\b", "and"),
        (r"\bt c\b", ""),
        (r"\btc\b", ""),
    ]
    for desen, yerine in donusumler:
        c = F.regexp_replace(c, desen, yerine)

    c = F.trim(F.regexp_replace(c, r"\s+", " "))
    return c


def ad_havuzu_olustur(spark) -> DataFrame:
    """
    Türkiye facility ve TR çalışmalarının lead_sponsor_name ad havuzunu oluşturur.
    Dönen sütunlar: ham_ad, norm_ad, kaynak, n_calisma, endustri_sponsor_mi
    """
    sites = spark.read.format("delta").load(delta_yolu("silver_sites"))
    studies = spark.read.format("delta").load(delta_yolu("silver_studies"))

    # (i) Türkiye lokasyon facility adları
    site_adlar = (
        sites.filter(
            (F.col("country") == F.lit("Turkey (Türkiye)"))
            & F.col("facility").isNotNull()
            & (F.trim(F.col("facility")) != "")
        )
        .select(
            F.trim(F.col("facility")).alias("ham_ad"),
            F.col("nctId"),
            F.lit("SITE").alias("kaynak_tip"),
            F.lit(0).alias("endustri_flag"),
        )
    )

    # (ii) has_tr_site çalışmalarının lead_sponsor_name adları
    sponsor_adlar = (
        studies.filter(
            (F.col("has_tr_site") == F.lit(True))
            & F.col("lead_sponsor_name").isNotNull()
            & (F.trim(F.col("lead_sponsor_name")) != "")
        )
        .select(
            F.trim(F.col("lead_sponsor_name")).alias("ham_ad"),
            F.col("nctId"),
            F.lit("SPONSOR").alias("kaynak_tip"),
            F.when(F.col("lead_sponsor_class") == F.lit("INDUSTRY"), F.lit(1))
            .otherwise(F.lit(0))
            .alias("endustri_flag"),
        )
    )

    birlesik = site_adlar.unionByName(sponsor_adlar)

    havuz = (
        birlesik.groupBy("ham_ad")
        .agg(
            F.countDistinct("nctId").alias("n_calisma"),
            F.collect_set("kaynak_tip").alias("_kaynaklar"),
            F.max("endustri_flag").alias("endustri_sponsor_mi"),
        )
        .withColumn(
            "kaynak",
            F.when(F.size("_kaynaklar") > 1, F.lit("HER_IKISI")).otherwise(
                F.element_at("_kaynaklar", 1)
            ),
        )
        .withColumn("norm_ad", kurum_adi_normalize_spark(F.col("ham_ad")))
        .filter(F.length("norm_ad") >= 3)
        .drop("_kaynaklar")
    )
    return havuz


def lsh_aday_ciftleri_uret(havuz: DataFrame, maks_esik: float = 0.6):
    """
    Tekil norm_ad'ler üzerinde karakter 3-gram + CountVectorizer(binary=True) +
    MinHashLSH(numHashTables=10) ile approxSimilarityJoin çalıştırır.
    """
    # Her tekil norm_ad için en sık ham_ad'ı temsilci olarak tut
    norm_df = (
        havuz.groupBy("norm_ad")
        .agg(
            F.sum("n_calisma").alias("norm_n_calisma"),
            F.max(F.struct(F.col("n_calisma"), F.col("ham_ad"))).alias("_rep"),
        )
        .select(
            F.monotonically_increasing_id().alias("norm_id"),
            F.col("norm_ad"),
            F.col("_rep.ham_ad").alias("temsilci_ham_ad"),
            F.col("norm_n_calisma"),
        )
        .withColumn(
            "uc_gramlar",
            F.expr(
                "array_distinct(transform(sequence(1, greatest(length(norm_ad) - 2, 1)), "
                "i -> substring(norm_ad, i, 3)))"
            ),
        )
    )

    # CountVectorizer(binary=True): çarpışmasız tam 3-gram sözlüğü -> kesin Jaccard kümesi
    cv = CountVectorizer(inputCol="uc_gramlar", outputCol="ozellikler", binary=True, minDF=1)
    cv_model = cv.fit(norm_df)
    vec_df = cv_model.transform(norm_df).cache()
    n_norm = vec_df.count()

    mh = MinHashLSH(
        inputCol="ozellikler",
        outputCol="hashler",
        numHashTables=10,
        seed=42,
    )
    mh_model = mh.fit(vec_df)

    ciftler = (
        mh_model.approxSimilarityJoin(vec_df, vec_df, maks_esik, distCol="jaccard_mesafe")
        .filter(F.col("datasetA.norm_id") < F.col("datasetB.norm_id"))
        .select(
            F.col("datasetA.norm_ad").alias("norm_a"),
            F.col("datasetB.norm_ad").alias("norm_b"),
            F.col("datasetA.temsilci_ham_ad").alias("ham_a"),
            F.col("datasetB.temsilci_ham_ad").alias("ham_b"),
            F.round(F.col("jaccard_mesafe"), 4).alias("jaccard_mesafe"),
        )
    )
    return norm_df, ciftler, n_norm, len(cv_model.vocabulary)


def orneklem_cikar(ciftler: DataFrame) -> int:
    """4 mesafe bandından tabakalı 200 aday çifti CSV olarak kaydeder."""
    ETIKET_DIZINI.mkdir(parents=True, exist_ok=True)
    bantlar = [
        ("0.00-0.30", (F.col("jaccard_mesafe") > 0.0) & (F.col("jaccard_mesafe") < 0.30), 50),
        ("0.30-0.40", (F.col("jaccard_mesafe") >= 0.30) & (F.col("jaccard_mesafe") < 0.40), 50),
        ("0.40-0.50", (F.col("jaccard_mesafe") >= 0.40) & (F.col("jaccard_mesafe") < 0.50), 50),
        ("0.50-0.60", (F.col("jaccard_mesafe") >= 0.50) & (F.col("jaccard_mesafe") <= 0.60), 50),
    ]
    secilenler = []
    for bant_adi, kosul, adet in bantlar:
        satirlar = (
            ciftler.filter(kosul)
            .orderBy(F.rand(42))
            .limit(adet)
            .collect()
        )
        print(f"  Bant {bant_adi}: {len(satirlar)} çift örneklendi")
        for r in satirlar:
            secilenler.append(
                {
                    "bant": bant_adi,
                    "jaccard_mesafe": r["jaccard_mesafe"],
                    "ham_a": r["ham_a"],
                    "ham_b": r["ham_b"],
                    "norm_a": r["norm_a"],
                    "norm_b": r["norm_b"],
                    "ayni_kurum": "",
                }
            )

    with TASLAK_CSV.open("w", encoding="utf-8", newline="") as f:
        yazici = csv.DictWriter(
            f,
            fieldnames=[
                "bant",
                "jaccard_mesafe",
                "ham_a",
                "ham_b",
                "norm_a",
                "norm_b",
                "ayni_kurum",
            ],
        )
        yazici.writeheader()
        yazici.writerows(secilenler)

    print(f"Toplam {len(secilenler)} aday çift kaydedildi -> {TASLAK_CSV}")
    return 0


class UnionFind:
    """Bağlı bileşenler için hızlı yol sıkıştırmalı Union-Find."""

    def __init__(self) -> None:
        self.ebeveyn: dict[str, str] = {}

    def bul(self, x: str) -> str:
        if x not in self.ebeveyn:
            self.ebeveyn[x] = x
            return x
        while self.ebeveyn[x] != x:
            self.ebeveyn[x] = self.ebeveyn[self.ebeveyn[x]]
            x = self.ebeveyn[x]
        return x

    def birlestir(self, a: str, b: str) -> None:
        ra, rb = self.bul(a), self.bul(b)
        if ra != rb:
            self.ebeveyn[rb] = ra


def kurum_turu_tekil(norm_ad: str, endustri_mi: bool) -> str:
    """Tek bir normalize kurum adından kurum türünü belirler (zincirlemeden etkilenmez)."""
    if endustri_mi:
        return "ENDUSTRI"
    if "city hospital" in norm_ad:
        return "SEHIR_HASTANESI"
    if "training and research" in norm_ad:
        return "EGITIM_ARASTIRMA"
    if "university" in norm_ad:
        return "UNIVERSITE"
    ozel_desen = (
        r"\b(private|acibadem|memorial|medical park|medicana|liv hospital|"
        r"florence nightingale|american hospital|amerikan|anadolu medical|"
        r"anadolu saglik|guven hospital|bayindir|hisar|kolan|dunyagoz|avrupa goz|"
        r"grup florence|vkf|vehbi koc)\b"
    )
    if re.search(ozel_desen, norm_ad):
        return "OZEL"
    return "DIGER"


def ad_meta_cikar(norm_ad: str) -> tuple[set[str], set[str], bool]:
    """Bir normalize addan şehirler, üniversite kökleri ve anonim/maskeli yer tutucu bilgisini çıkarır."""
    kelimeler = set(norm_ad.split())
    sehirler = kelimeler & TR_SEHIRLER
    uni_kokler = set()
    for m in re.finditer(r"\b([a-z]{3,})\s+university\b", norm_ad):
        w = m.group(1)
        if w not in {"the", "and", "for", "health", "sciences", "faculty", "medical", "hospital"}:
            uni_kokler.add(w)
    maskeli = bool(
        re.search(
            r"\b(local institution|investigational site|investigator site|"
            r"site reference|research site|clinical trial site|clinical study site|"
            r"site tr\d+)\b",
            norm_ad,
        )
    )
    return sehirler, uni_kokler, maskeli


def zincirleme_denetle(bilesen_uyeleri: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """
    30'dan fazla ham ad içeren bileşenlerde farklı şehir veya farklı 'university'
    kökü birleşmesi (zincirleme riski) olup olmadığını denetler.
    """
    riskliler = []
    for kok, uyeler in bilesen_uyeleri.items():
        if len(uyeler) <= 30:
            continue
        sehirler = set()
        uni_kokler = set()
        for u in uyeler:
            kelimeler = set(u["norm_ad"].split())
            sehirler.update(kelimeler & TR_SEHIRLER)
            # "X university" kalıbından önceki kelimeyi kök olarak al
            for m in re.finditer(r"\b([a-z]{3,})\s+university\b", u["norm_ad"]):
                w = m.group(1)
                if w not in {"the", "and", "for", "health", "sciences", "faculty", "medical", "hospital"}:
                    uni_kokler.add(w)
        riskliler.append(
            {
                "bilesen_koku": kok,
                "ham_ad_sayisi": len(uyeler),
                "farkli_sehirler": sorted(sehirler),
                "farkli_uni_kokleri": sorted(uni_kokler),
                "ornek_adlar": [u["ham_ad"] for u in sorted(uyeler, key=lambda x: -x["n_calisma"])[:8]],
            }
        )
    riskliler.sort(key=lambda x: -x["ham_ad_sayisi"])
    return riskliler


def tam_eslestirme(spark, havuz: DataFrame, ciftler: DataFrame, n_norm: int, vocab_size: int, baslangic: float) -> int:
    """Altın küme değerlendirmesi, bağlı bileşenler ve Delta yazımı."""
    if not ALTIN_KUME_CSV.exists():
        print(f"[HATA] Altın küme bulunamadı: {ALTIN_KUME_CSV}. Önce --orneklem çalıştırıp etiketleyin.")
        return 1

    # 1. Altın kümeyi yükle ve 0.3 / 0.4 / 0.5 / 0.6 eşiklerini değerlendir
    altin_kayitlar = []
    with ALTIN_KUME_CSV.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            altin_kayitlar.append(
                {
                    "jaccard_mesafe": float(row["jaccard_mesafe"]),
                    "ayni_kurum": int(row["ayni_kurum"]),
                }
            )

    esik_sonuclari = []
    en_iyi_esik = 0.4
    en_iyi_f1 = -1.0
    for esik in ESIKLER:
        tp = sum(1 for r in altin_kayitlar if r["jaccard_mesafe"] <= esik and r["ayni_kurum"] == 1)
        fp = sum(1 for r in altin_kayitlar if r["jaccard_mesafe"] <= esik and r["ayni_kurum"] == 0)
        fn = sum(1 for r in altin_kayitlar if r["jaccard_mesafe"] > esik and r["ayni_kurum"] == 1)
        tn = sum(1 for r in altin_kayitlar if r["jaccard_mesafe"] > esik and r["ayni_kurum"] == 0)
        kesinlik = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        duyarlilik = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = (2 * kesinlik * duyarlilik / (kesinlik + duyarlilik)) if (kesinlik + duyarlilik) > 0 else 0.0
        esik_sonuclari.append(
            {
                "esik": esik,
                "tp": tp,
                "fp": fp,
                "fn": fn,
                "tn": tn,
                "kesinlik": round(kesinlik, 4),
                "duyarlilik": round(duyarlilik, 4),
                "f1": round(f1, 4),
            }
        )
        print(
            f"  Eşik <= {esik:.1f} | TP={tp:3d} FP={fp:3d} FN={fn:3d} TN={tn:3d} | "
            f"Kesinlik={kesinlik:.4f} Duyarlılık={duyarlilik:.4f} F1={f1:.4f}"
        )
        if f1 > en_iyi_f1:
            en_iyi_f1 = f1
            en_iyi_esik = esik

    print(f"\nSeçilen en iyi eşik (F1={en_iyi_f1:.4f}): {en_iyi_esik}")

    # 2. Seçilen eşikteki kenarları driver'da Union-Find ile birleştir
    # Önce KORUMASIZ (ham) bağlı bileşenlerde zincirleme riskini ölç
    kenarlar = (
        ciftler.filter(F.col("jaccard_mesafe") <= F.lit(en_iyi_esik))
        .select("norm_a", "norm_b", "jaccard_mesafe")
        .collect()
    )
    print(f"Seçilen eşikteki (<= {en_iyi_esik}) LSH kenar sayısı: {len(kenarlar):,}")

    havuz_satirlari = havuz.collect()
    # Her norm_ad için tekil kurum_turu ve zincirleme koruma meta verisi
    norm_endustri: dict[str, bool] = defaultdict(bool)
    for r in havuz_satirlari:
        if int(r["endustri_sponsor_mi"]) == 1:
            norm_endustri[r["norm_ad"]] = True

    norm_tur: dict[str, str] = {}
    norm_meta: dict[str, tuple[set[str], set[str], bool]] = {}
    for r in havuz_satirlari:
        na = r["norm_ad"]
        if na not in norm_tur:
            norm_tur[na] = kurum_turu_tekil(na, norm_endustri[na])
            norm_meta[na] = ad_meta_cikar(na)

    # 2a) Korumasız (ham) Union-Find — zincirleme riski denetimi için
    uf_ham = UnionFind()
    for r in havuz_satirlari:
        uf_ham.bul(r["norm_ad"])
    for k in kenarlar:
        uf_ham.birlestir(k["norm_a"], k["norm_b"])

    bilesenler_ham: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in havuz_satirlari:
        kok = uf_ham.bul(r["norm_ad"])
        bilesenler_ham[kok].append(
            {
                "ham_ad": r["ham_ad"],
                "norm_ad": r["norm_ad"],
                "n_calisma": int(r["n_calisma"]),
            }
        )
    zincirleme_rapor_ham = zincirleme_denetle(bilesenler_ham)
    print(f"Korumasız LSH -> >30 ham ad içeren bileşen sayısı: {len(zincirleme_rapor_ham)} (en büyük: {zincirleme_rapor_ham[0]['ham_ad_sayisi'] if zincirleme_rapor_ham else 0:,})")

    # 2b) Zincirleme korumalı Union-Find (kurum türü, şehir, üniversite kökü çelişkisi ve maskeli yer tutucular engellenir;
    #     ayrıca yüksek kesinlik için koruma eşiği <= 0.35 uygulanır)
    uf = UnionFind()
    for r in havuz_satirlari:
        uf.bul(r["norm_ad"])
    kabul_edilen_kenar = 0
    for k in kenarlar:
        if float(k["jaccard_mesafe"]) > 0.35:
            continue
        na, nb = k["norm_a"], k["norm_b"]
        if norm_tur.get(na) != norm_tur.get(nb):
            continue
        seh_a, uni_a, mask_a = norm_meta[na]
        seh_b, uni_b, mask_b = norm_meta[nb]
        if mask_a or mask_b:
            continue
        # İkisinde de şehir varsa ve kesişimleri boşsa farklı şehirlerdir -> birleştirme
        if seh_a and seh_b and not (seh_a & seh_b):
            continue
        # İkisinde de üniversite kökü varsa ve kesişimleri boşsa farklı üniversitelerdir -> birleştirme
        if uni_a and uni_b and not (uni_a & uni_b):
            continue
        uf.birlestir(na, nb)
        kabul_edilen_kenar += 1

    print(f"Zincirleme korumalı kabul edilen kenar sayısı (<=0.35 + kural): {kabul_edilen_kenar:,}")

    # Korumalı bileşenlere göre grupla
    bilesenler: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in havuz_satirlari:
        kok = uf.bul(r["norm_ad"])
        bilesenler[kok].append(
            {
                "ham_ad": r["ham_ad"],
                "norm_ad": r["norm_ad"],
                "kaynak": r["kaynak"],
                "n_calisma": int(r["n_calisma"]),
                "endustri_sponsor_mi": int(r["endustri_sponsor_mi"]),
                "kurum_turu": norm_tur[r["norm_ad"]],
            }
        )

    zincirleme_rapor_korumali = zincirleme_denetle(bilesenler)
    print(f"Korumalı LSH -> >30 ham ad içeren bileşen sayısı: {len(zincirleme_rapor_korumali)}")

    # Her bileşene kurum_id, kanonik_ad ve kurum_turu (çoğunluk/tekil) ata
    sirali_bilesenler = sorted(
        bilesenler.items(),
        key=lambda kv: (-sum(u["n_calisma"] for u in kv[1]), -len(kv[1]), kv[0]),
    )

    eslesme_satirlari = []
    ornek_bilesenler = []
    tur_sayilari: Counter[str] = Counter()
    for idx, (kok, uyeler) in enumerate(sirali_bilesenler, 1):
        kurum_id = f"K{idx:05d}"
        en_sik = max(uyeler, key=lambda u: (u["n_calisma"], -len(u["ham_ad"])))
        kanonik_ad = en_sik["ham_ad"]
        # Korumalı bileşende tüm üyeler aynı kurum_turu'ndadır
        kurum_turu = en_sik["kurum_turu"]
        tur_sayilari[kurum_turu] += 1

        for u in uyeler:
            eslesme_satirlari.append(
                (
                    u["ham_ad"],
                    u["norm_ad"],
                    kurum_id,
                    kanonik_ad,
                    u["kurum_turu"],
                    u["kaynak"],
                    u["n_calisma"],
                )
            )

        if len(uyeler) >= 3 and len(ornek_bilesenler) < 15:
            ornek_bilesenler.append(
                {
                    "kurum_id": kurum_id,
                    "kanonik_ad": kanonik_ad,
                    "kurum_turu": kurum_turu,
                    "ham_ad_sayisi": len(uyeler),
                    "ornek_ham_adlar": [
                        u["ham_ad"] for u in sorted(uyeler, key=lambda x: -x["n_calisma"])[:6]
                    ],
                }
            )

    # 3. silver_tr_kurum_eslesme Delta tablosunu yaz
    silver_eslesme_df = spark.createDataFrame(
        eslesme_satirlari,
        ["ham_ad", "norm_ad", "kurum_id", "kanonik_ad", "kurum_turu", "kaynak", "n_calisma"],
    )
    (
        silver_eslesme_df.coalesce(4)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_yolu("silver_tr_kurum_eslesme"))
    )

    # 4. gold_tr_kurum (YALNIZ iç kullanım — raporda kurum adıyla sıralama yapılmaz!)
    gold = spark.read.format("delta").load(delta_yolu("gold_features"))
    studies = spark.read.format("delta").load(delta_yolu("silver_studies"))
    tr_gold = (
        gold.filter((F.col("has_tr_site") == F.lit(True)) & F.col("etiket").isNotNull())
        .select("nctId", "etiket")
        .join(
            studies.select("nctId", F.trim(F.col("lead_sponsor_name")).alias("ham_ad")),
            on="nctId",
            how="inner",
        )
        .join(
            silver_eslesme_df.select("ham_ad", "kurum_id", "kanonik_ad", "kurum_turu").distinct(),
            on="ham_ad",
            how="left",
        )
        .filter(F.col("kurum_id").isNotNull())
        .groupBy("kurum_id", "kanonik_ad", "kurum_turu")
        .agg(
            F.countDistinct("nctId").alias("n_calisma"),
            F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
        )
    )
    (
        tr_gold.coalesce(2)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_yolu("gold_tr_kurum"))
    )

    ham_tekil = len(havuz_satirlari)
    kanonik_tekil_ham = len(bilesenler_ham)
    kanonik_tekil = len(bilesenler)
    azalma_yuzde = round(100.0 * (ham_tekil - kanonik_tekil) / ham_tekil, 2)

    gecen_sn = round(time.monotonic() - baslangic, 2)
    ozet = {
        "ham_tekil_ad": ham_tekil,
        "norm_tekil_ad": n_norm,
        "kanonik_kurum_sayisi_ham_lsh": kanonik_tekil_ham,
        "kanonik_kurum_sayisi": kanonik_tekil,
        "azalma_orani_yuzde": azalma_yuzde,
        "uc_gram_sozluk_boyutu": vocab_size,
        "altin_kume_boyutu": len(altin_kayitlar),
        "altin_kume_pozitif": sum(1 for r in altin_kayitlar if r["ayni_kurum"] == 1),
        "esik_degerlendirme": esik_sonuclari,
        "secilen_esik": en_iyi_esik,
        "secilen_esik_f1": round(en_iyi_f1, 4),
        "secilen_esik_kenar_sayisi": len(kenarlar),
        "korumali_kenar_sayisi": kabul_edilen_kenar,
        "buyuk_bilesen_sayisi_30_ustu_ham": len(zincirleme_rapor_ham),
        "zincirleme_riski_detay_ham": zincirleme_rapor_ham[:7],
        "buyuk_bilesen_sayisi_30_ustu_korumali": len(zincirleme_rapor_korumali),
        "zincirleme_riski_detay_korumali": zincirleme_rapor_korumali[:7],
        "kurum_turu_bilesen_sayilari": dict(tur_sayilari),
        "ornek_bilesenler": ornek_bilesenler[:10],
        "sure_sn": gecen_sn,
    }
    with OZET_JSON.open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    print("\n" + "=" * 60)
    print("ADIM 5a — KURUM EŞLEŞTİRME TAMAMLANDI")
    print("=" * 60)
    print(f"  Ham tekil ad           : {ham_tekil:,}")
    print(f"  Normalize tekil ad     : {n_norm:,}")
    print(f"  Kanonik kurum sayısı   : {kanonik_tekil:,} (azalma: %{azalma_yuzde:.2f})")
    print(f"  Seçilen eşik / F1      : {en_iyi_esik} / {en_iyi_f1:.4f}")
    print(f"  Süre                   : {gecen_sn:.2f} sn")
    print("=" * 60)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="MinHash-LSH Türkiye kurum eşleştirme.")
    parser.add_argument(
        "--orneklem",
        action="store_true",
        help="Altın küme etiketlemesi için 200 tabakalı aday çifti üretir.",
    )
    args = parser.parse_args()

    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim05a_KurumEslestirme",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        havuz = ad_havuzu_olustur(spark).cache()
        print(f"Türkiye ad havuzu oluşturuldu: {havuz.count():,} tekil ham ad")

        if args.orneklem:
            _, ciftler, n_norm, vocab_size = lsh_aday_ciftleri_uret(havuz, maks_esik=0.6)
            print(f"Normalize tekil ad: {n_norm:,} | 3-gram sözlük: {vocab_size:,}")
            return orneklem_cikar(ciftler.cache())

        # Önce altın kümeden en iyi eşiği belirle, LSH'yi doğrudan o eşikle çalıştır
        if not ALTIN_KUME_CSV.exists():
            print(f"[HATA] Altın küme bulunamadı: {ALTIN_KUME_CSV}")
            return 1
        altin = []
        with ALTIN_KUME_CSV.open("r", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                altin.append((float(row["jaccard_mesafe"]), int(row["ayni_kurum"])))
        en_iyi_esik, en_iyi_f1 = 0.4, -1.0
        for e in ESIKLER:
            tp = sum(1 for d, y in altin if d <= e and y == 1)
            fp = sum(1 for d, y in altin if d <= e and y == 0)
            fn = sum(1 for d, y in altin if d > e and y == 1)
            p = tp / (tp + fp) if (tp + fp) else 0.0
            r = tp / (tp + fn) if (tp + fn) else 0.0
            f1 = 2 * p * r / (p + r) if (p + r) else 0.0
            if f1 > en_iyi_f1:
                en_iyi_f1, en_iyi_esik = f1, e

        _, ciftler, n_norm, vocab_size = lsh_aday_ciftleri_uret(havuz, maks_esik=en_iyi_esik)
        print(f"Normalize tekil ad: {n_norm:,} | 3-gram sözlük: {vocab_size:,} | LSH eşiği: {en_iyi_esik}")
        return tam_eslestirme(spark, havuz, ciftler, n_norm, vocab_size, baslangic)
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
