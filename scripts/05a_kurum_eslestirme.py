"""
ADIM 5a (Revizyon 1) — MinHash-LSH ile Türkiye kurum adlarının eşleştirilmesi.
Yenilikler (Revizyon 1):
  - A1: Kimliksiz yer tutucu adlar (Local Institution, Investigational Site, Research Site,
        Site Reference, yalnız rakam vb.) MASKELI olarak işaretlenir ve eşleştirmeye sokulmaz.
  - A2: Belge sıklığı >%2 olan jenerik kalıp kelimeler (şehir adları, 'city' ve kurum özel
        adları hariç), rakam dizileri, 'site'/'id' ve bölüm/uzmanlık adları shingle öncesi
        temizlenir (boş kalırsa orijinal norm_ad korunur).
  - A3: Aynı altın küme (data/etiket/kurum_altin_kume.csv) üzerinde {ham, temizlenmiş} ×
        {0.3, 0.4, 0.5, 0.6} kesinlik/duyarlılık/F1 karşılaştırması.
  - A4: Nihai korumalı pipeline'ın altın küme üzerinde (aynı kurum_id -> 1) değerlendirilmesi.
"""

from __future__ import annotations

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
OZET_JSON = DELTA_KOK / "_adim05a_eslestirme.json"

ESIKLER = [0.3, 0.4, 0.5, 0.6]

# Türkiye 81 il adı (ASCII normalize) — temizlemede KESİNLİKLE korunur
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

# A1: Maskeli / kimliksiz yer tutucu desenleri (normalize edilmiş metin üzerinde)
MASKELI_DESEN = (
    r"(^|\b)(local institution|investigational site|investigator site|"
    r"investigative site|site number|site reference|research site|"
    r"clinical research site|clinical trial site|clinical study site|"
    r"clinical site|study site|trial site|site tr\d+)(\b|$)|^\d[\d\s]*$"
)

# A2: >%2 belge sıklığından türetilen jenerik kalıp kelimeler (şehirler, 'city', özel adlar HARİÇ)
JENERIK_KELIMELER_DF2 = [
    "university", "hospital", "hospitals", "hastaneleri", "of", "and",
    "faculty", "research", "medicine", "site", "training", "department",
    "health", "sciences", "science", "medical", "center", "centre", "dr",
    "id", "investigational", "education", "educational", "state", "school",
    "diseases", "institution", "local", "clinic", "clinics", "application",
    "uygulama", "institute", "enstitusu", "ministry", "saglik", "bakanligi",
    "provincial", "directorate", "mudurlugu", "il", "turkiye", "turkey", "tr",
    "foundation", "vakfi", "the", "for", "in", "at", "unit", "unitesi",
    "division", "prof", "no", "number", "inc", "llc", "ltd", "corp", "co",
    "gmbh", "ag", "sa", "pharmaceuticals", "pharmaceutical", "therapeutics",
    "pharma", "biotech", "biosciences", "universty", "universtesi", "univeristesi",
    "univesity", "hospita", "hospit", "reseach", "reserch", "resarch", "traning",
]

# Bölüm ve uzmanlık adları (shingle öncesi temizlenir)
BOLUM_UZMANLIK_KELIMELERI = [
    "oncology", "onkoloji", "rehabilitation", "dentistry", "dental", "physical",
    "therapy", "physiotherapy", "dept", "bolumu", "bolum", "klinigi", "klinik",
    "anabilim", "dali", "bilim", "neurology", "noroloji", "cardiology", "kardiyoloji",
    "pediatrics", "pediatric", "ophthalmology", "urology", "hematology", "hematoloji",
    "nephrology", "nefroloji", "gastroenterology", "endocrinology", "rheumatology",
    "dermatology", "psychiatry", "radiology", "surgery", "internal", "ic",
    "hastaliklari", "cocuk", "sagligi", "orthopedics", "gynecology", "gynaecology",
    "obstetrics", "ob", "gyn", "anesthesiology", "anaesthesiology", "anestesia",
    "reanimation", "periodontology", "periodontics", "orthodontics", "prosthodontics",
    "endodontics", "restorative", "pedodontics", "oral", "implantology", "nursing",
    "midwifery", "pharmacy", "pulmonology", "chest", "gogus", "cerrahisi", "dahiliye",
    "medikal", "nuclear", "genetic", "metabolism", "perinatology", "sports", "sport",
    "stem", "cell", "transplantation", "nternal", "hematologi", "phisical", "therspy",
    "recruiting", "a", "b", "c", "mf", "t", "f",
]

TUM_TEMIZLENECEK_KELIMELER = sorted(set(JENERIK_KELIMELER_DF2 + BOLUM_UZMANLIK_KELIMELERI))


def kurum_adi_normalize_spark(sutun: Column) -> Column:
    """Yerel Spark SQL ifadeleriyle Türkçe kurum adı normalizasyonu."""
    c = F.translate(sutun, "İIıŞşĞğÜüÖöÇç", "iiissgguuoocc")
    c = F.lower(c)
    c = F.regexp_replace(c, r"[^a-z0-9]+", " ")
    c = F.trim(F.regexp_replace(c, r"\s+", " "))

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

    return F.trim(F.regexp_replace(c, r"\s+", " "))


def kurum_adi_temizle_spark(norm_sutun: Column) -> Column:
    """
    A2: Shingle üretmeden önce rakam dizilerini, 'site'/'id', >%2 DF jenerik kalıp
    kelimeleri ve bölüm/uzmanlık adlarını temizler. Şehir adları ve 'city' korunur.
    Temizlik sonrası metin <3 karakter kalırsa orijinal norm_ad döndürülür.
    """
    # Tüm rakam dizilerini sil
    t = F.regexp_replace(norm_sutun, r"\b\d+\b", " ")
    # Jenerik + bölüm kelimelerini tek regex ile kelime sınırlarında sil
    kelime_regex = r"\b(" + "|".join(re.escape(w) for w in TUM_TEMIZLENECEK_KELIMELER) + r")\b"
    t = F.regexp_replace(t, kelime_regex, " ")
    t = F.trim(F.regexp_replace(t, r"\s+", " "))
    return F.when(F.length(t) >= 3, t).otherwise(norm_sutun)


def kurum_adi_temizle_py(norm_ad: str) -> str:
    """Altın küme değerlendirmesi için Spark temizlemesinin birebir Python eşdeğeri."""
    t = re.sub(r"\b\d+\b", " ", norm_ad)
    kelime_regex = r"\b(" + "|".join(re.escape(w) for w in TUM_TEMIZLENECEK_KELIMELER) + r")\b"
    t = re.sub(kelime_regex, " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t if len(t) >= 3 else norm_ad


def maskeli_mi_py(norm_ad: str) -> bool:
    """Bir normalize adın maskeli/kimliksiz yer tutucu olup olmadığını kontrol eder."""
    return bool(re.search(MASKELI_DESEN, norm_ad))


def uc_gram_jaccard_mesafe(a: str, b: str) -> float:
    """İki metin arasındaki karakter 3-gram Jaccard mesafesini (1 - Jaccard) hesaplar."""
    sa = {a[i : i + 3] for i in range(max(1, len(a) - 2))}
    sb = {b[i : i + 3] for i in range(max(1, len(b) - 2))}
    birlesim = len(sa | sb)
    if birlesim == 0:
        return 1.0
    return 1.0 - (len(sa & sb) / birlesim)


def kurum_turu_tekil(norm_ad: str, endustri_mi: bool, maskeli_mi: bool) -> str:
    """Tek bir normalize kurum adından kurum türünü belirler (zincirlemeden bağımsız)."""
    if endustri_mi:
        return "ENDUSTRI"
    if maskeli_mi:
        return "DIGER"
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


def ad_meta_cikar(norm_ad: str) -> tuple[set[str], set[str]]:
    """Şehir adlarını ve üniversite köklerini çıkarır."""
    kelimeler = set(norm_ad.split())
    sehirler = kelimeler & TR_SEHIRLER
    uni_kokler = set()
    for m in re.finditer(r"\b([a-z]{3,})\s+university\b", norm_ad):
        w = m.group(1)
        if w not in {"the", "and", "for", "health", "sciences", "faculty", "medical", "hospital"}:
            uni_kokler.add(w)
    return sehirler, uni_kokler


class UnionFind:
    """Yol sıkıştırmalı Union-Find."""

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


def ad_havuzu_olustur(spark) -> DataFrame:
    """Türkiye facility + TR lead_sponsor_name ad havuzunu oluşturur."""
    sites = spark.read.format("delta").load(delta_yolu("silver_sites"))
    studies = spark.read.format("delta").load(delta_yolu("silver_studies"))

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

    havuz = (
        site_adlar.unionByName(sponsor_adlar)
        .groupBy("ham_ad")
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
        .withColumn("maskeli_mi", F.col("norm_ad").rlike(MASKELI_DESEN))
        .withColumn("temiz_ad", kurum_adi_temizle_spark(F.col("norm_ad")))
        .drop("_kaynaklar")
    )
    return havuz


def altin_kume_degerlendir(altin_kayitlar: list[dict[str, Any]]) -> dict[str, Any]:
    """
    A3: Aynı altın küme üzerinde {ham, temizlenmiş} × {0.3, 0.4, 0.5, 0.6}
    kesinlik / duyarlılık / F1 tablosunu üretir.
    Maskeli ad içeren çiftler temizlenmiş yöntemde kesinlikle 0 (farklı) tahmin edilir.
    """
    ham_tablo = []
    temiz_tablo = []

    # Her çift için temizlenmiş Jaccard mesafesini ve maskeli durumunu hesapla
    zengin = []
    for r in altin_kayitlar:
        na, nb = r["norm_a"], r["norm_b"]
        mask = maskeli_mi_py(na) or maskeli_mi_py(nb)
        ta, tb = kurum_adi_temizle_py(na), kurum_adi_temizle_py(nb)
        d_temiz = 1.0 if mask else uc_gram_jaccard_mesafe(ta, tb)
        zengin.append(
            {
                "y": int(r["ayni_kurum"]),
                "d_ham": float(r["jaccard_mesafe"]),
                "d_temiz": d_temiz,
                "maskeli": mask,
            }
        )

    for esik in ESIKLER:
        for mod, hedef_liste, anahtar in [
            ("ham", ham_tablo, "d_ham"),
            ("temizlenmis", temiz_tablo, "d_temiz"),
        ]:
            tp = fp = fn = tn = 0
            for z in zengin:
                tahmin = 1 if (z[anahtar] <= esik and (mod == "ham" or not z["maskeli"])) else 0
                if tahmin == 1 and z["y"] == 1:
                    tp += 1
                elif tahmin == 1 and z["y"] == 0:
                    fp += 1
                elif tahmin == 0 and z["y"] == 1:
                    fn += 1
                else:
                    tn += 1
            p = tp / (tp + fp) if (tp + fp) else 0.0
            r_val = tp / (tp + fn) if (tp + fn) else 0.0
            f1 = 2 * p * r_val / (p + r_val) if (p + r_val) else 0.0
            hedef_liste.append(
                {
                    "esik": esik,
                    "tp": tp,
                    "fp": fp,
                    "fn": fn,
                    "tn": tn,
                    "kesinlik": round(p, 4),
                    "duyarlilik": round(r_val, 4),
                    "f1": round(f1, 4),
                }
            )
    return {"ham": ham_tablo, "temizlenmis": temiz_tablo}


def zincirleme_denetle(bilesen_uyeleri: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """30'dan fazla ham ad içeren bileşenleri denetler."""
    riskliler = []
    for kok, uyeler in bilesen_uyeleri.items():
        if len(uyeler) <= 30:
            continue
        sehirler, uni_kokler = set(), set()
        for u in uyeler:
            s, uk = ad_meta_cikar(u["norm_ad"])
            sehirler.update(s)
            uni_kokler.update(uk)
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


def main() -> int:
    baslangic = time.monotonic()
    if not ALTIN_KUME_CSV.exists():
        print(f"[HATA] Altın küme bulunamadı: {ALTIN_KUME_CSV}")
        return 1

    with ALTIN_KUME_CSV.open("r", encoding="utf-8") as f:
        altin_kayitlar = list(csv.DictReader(f))

    # A3: Altın küme karşılaştırması ({ham, temizlenmiş} × {0.3, 0.4, 0.5, 0.6})
    print("=== A3: Altın Küme Karşılaştırması (Ham vs Temizlenmiş) ===")
    karsilastirma = altin_kume_degerlendir(altin_kayitlar)
    for mod in ["ham", "temizlenmis"]:
        print(f"  -- {mod.upper()} --")
        for r in karsilastirma[mod]:
            print(
                f"    Eşik <= {r['esik']:.1f} | TP={r['tp']:2d} FP={r['fp']:3d} FN={r['fn']:2d} TN={r['tn']:3d} | "
                f"P={r['kesinlik']:.4f} R={r['duyarlilik']:.4f} F1={r['f1']:.4f}"
            )

    en_iyi_satir = max(karsilastirma["temizlenmis"], key=lambda x: x["f1"])
    en_iyi_esik = en_iyi_satir["esik"]
    print(f"\nTemizlenmiş en iyi eşik: {en_iyi_esik} (F1={en_iyi_satir['f1']:.4f})")

    spark = spark_oturumu_olustur(
        uygulama_adi="Adim05a_Rev1_KurumEslestirme",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        havuz = ad_havuzu_olustur(spark).cache()
        havuz_satirlari = havuz.collect()
        ham_tekil = len(havuz_satirlari)
        maskeli_satirlar = [r for r in havuz_satirlari if bool(r["maskeli_mi"])]
        aktif_satirlar = [r for r in havuz_satirlari if not bool(r["maskeli_mi"])]
        print(
            f"Ham tekil ad: {ham_tekil:,} | MASKELI (dışlanan): {len(maskeli_satirlar):,} | "
            f"Aktif eşleştirme havuzu: {len(aktif_satirlar):,}"
        )

        # Yalnız MASKELI OLMAYAN adlar üzerinde temiz_ad ile MinHashLSH çalıştır
        temiz_df = (
            havuz.filter(~F.col("maskeli_mi"))
            .select("temiz_ad")
            .distinct()
            .withColumn("tid", F.monotonically_increasing_id())
            .withColumn(
                "uc_gramlar",
                F.expr(
                    "array_distinct(transform(sequence(1, greatest(length(temiz_ad) - 2, 1)), "
                    "i -> substring(temiz_ad, i, 3)))"
                ),
            )
            .repartition(64)
            .cache()
        )
        n_temiz_tekil = temiz_df.count()

        cv = CountVectorizer(inputCol="uc_gramlar", outputCol="ozellikler", binary=True, minDF=1)
        cv_model = cv.fit(temiz_df)
        vec_df = cv_model.transform(temiz_df).cache()
        vec_df.count()

        mh = MinHashLSH(inputCol="ozellikler", outputCol="hashler", numHashTables=10, seed=42)
        mh_model = mh.fit(vec_df)

        t_lsh0 = time.monotonic()
        kenarlar = (
            mh_model.approxSimilarityJoin(vec_df, vec_df, en_iyi_esik, distCol="jaccard_mesafe")
            .filter(F.col("datasetA.tid") < F.col("datasetB.tid"))
            .select(
                F.col("datasetA.temiz_ad").alias("ta"),
                F.col("datasetB.temiz_ad").alias("tb"),
                F.col("jaccard_mesafe"),
            )
            .collect()
        )
        lsh_sure_sn = round(time.monotonic() - t_lsh0, 2)
        print(
            f"Temiz tekil ad: {n_temiz_tekil:,} | 3-gram sözlük: {len(cv_model.vocabulary):,} | "
            f"LSH kenar (<= {en_iyi_esik}): {len(kenarlar):,} ({lsh_sure_sn:.2f} sn)"
        )

        # Her temiz_ad için baskın kurum_turu ve meta (şehir/uni kökü) hesapla
        temiz_endustri: dict[str, bool] = defaultdict(bool)
        temiz_turler: dict[str, Counter[str]] = defaultdict(Counter)
        temiz_sehir: dict[str, set[str]] = defaultdict(set)
        temiz_uni: dict[str, set[str]] = defaultdict(set)

        for r in aktif_satirlar:
            ta = r["temiz_ad"]
            na = r["norm_ad"]
            end = int(r["endustri_sponsor_mi"]) == 1
            if end:
                temiz_endustri[ta] = True
            kt = kurum_turu_tekil(na, end, False)
            temiz_turler[ta][kt] += int(r["n_calisma"])
            s, u = ad_meta_cikar(na)
            temiz_sehir[ta].update(s)
            temiz_uni[ta].update(u)

        temiz_baskin_tur = {
            ta: ("ENDUSTRI" if temiz_endustri[ta] else c.most_common(1)[0][0])
            for ta, c in temiz_turler.items()
        }

        # Korumalı Union-Find (temiz_ad düğümleri üzerinde)
        uf = UnionFind()
        for r in aktif_satirlar:
            uf.bul(r["temiz_ad"])

        kabul_kenar = 0
        for k in kenarlar:
            ta, tb = k["ta"], k["tb"]
            if temiz_baskin_tur.get(ta) != temiz_baskin_tur.get(tb):
                continue
            sa, sb = temiz_sehir[ta], temiz_sehir[tb]
            if sa and sb and not (sa & sb):
                continue
            ua, ub = temiz_uni[ta], temiz_uni[tb]
            if ua and ub and not (ua & ub):
                continue
            uf.birlestir(ta, tb)
            kabul_kenar += 1

        print(f"Korumalı kabul edilen kenar: {kabul_kenar:,} / {len(kenarlar):,}")

        # Bileşenleri oluştur (aktif adlar + her maskeli ad kendi tekil bileşeninde MASKELI olarak)
        bilesenler: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in aktif_satirlar:
            kok = uf.bul(r["temiz_ad"])
            end = int(r["endustri_sponsor_mi"]) == 1
            kt = kurum_turu_tekil(r["norm_ad"], end, False)
            bilesenler[kok].append(
                {
                    "ham_ad": r["ham_ad"],
                    "norm_ad": r["norm_ad"],
                    "temiz_ad": r["temiz_ad"],
                    "kaynak": r["kaynak"],
                    "n_calisma": int(r["n_calisma"]),
                    "kurum_turu": kt,
                    "maskeli_mi": False,
                }
            )

        zincirleme_rapor = zincirleme_denetle(bilesenler)
        print(f"Temizlenmiş korumalı LSH -> >30 ham ad içeren bileşen sayısı: {len(zincirleme_rapor)}")

        sirali_bilesenler = sorted(
            bilesenler.items(),
            key=lambda kv: (-sum(u["n_calisma"] for u in kv[1]), -len(kv[1]), kv[0]),
        )

        eslesme_satirlari = []
        ham_to_kurum: dict[str, str] = {}
        ornek_bilesenler = []
        tur_sayilari: Counter[str] = Counter()

        for idx, (kok, uyeler) in enumerate(sirali_bilesenler, 1):
            kurum_id = f"K{idx:05d}"
            en_sik = max(uyeler, key=lambda u: (u["n_calisma"], -len(u["ham_ad"])))
            kanonik_ad = en_sik["ham_ad"]
            baskin_tur = Counter(u["kurum_turu"] for u in uyeler).most_common(1)[0][0]
            tur_sayilari[baskin_tur] += 1

            for u in uyeler:
                ham_to_kurum[u["ham_ad"]] = kurum_id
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

            if len(uyeler) >= 4 and len(ornek_bilesenler) < 12:
                ornek_bilesenler.append(
                    {
                        "kurum_id": kurum_id,
                        "kanonik_ad": kanonik_ad,
                        "kurum_turu": baskin_tur,
                        "ham_ad_sayisi": len(uyeler),
                        "ornek_ham_adlar": [
                            u["ham_ad"] for u in sorted(uyeler, key=lambda x: -x["n_calisma"])[:6]
                        ],
                    }
                )

        # Maskeli adları eşleştirmeden kendi tekil MASKELI satırları olarak ekle
        for m_idx, r in enumerate(maskeli_satirlar, 1):
            kid = f"MASKELI_{m_idx:05d}"
            ham_to_kurum[r["ham_ad"]] = kid
            end = int(r["endustri_sponsor_mi"]) == 1
            kt = kurum_turu_tekil(r["norm_ad"], end, True)
            eslesme_satirlari.append(
                (
                    r["ham_ad"],
                    r["norm_ad"],
                    kid,
                    "MASKELI",
                    kt,
                    r["kaynak"],
                    int(r["n_calisma"]),
                )
            )

        # A4: Nihai korumalı pipeline'ı altın kümede değerlendir (aynı kurum_id -> 1)
        tp = fp = fn = tn = 0
        for r in altin_kayitlar:
            y = int(r["ayni_kurum"])
            ka = ham_to_kurum.get(r["ham_a"])
            kb = ham_to_kurum.get(r["ham_b"])
            tahmin = (
                1
                if (
                    ka is not None
                    and kb is not None
                    and ka == kb
                    and not ka.startswith("MASKELI_")
                )
                else 0
            )
            if tahmin == 1 and y == 1:
                tp += 1
            elif tahmin == 1 and y == 0:
                fp += 1
            elif tahmin == 0 and y == 1:
                fn += 1
            else:
                tn += 1
        p_nihai = tp / (tp + fp) if (tp + fp) else 0.0
        r_nihai = tp / (tp + fn) if (tp + fn) else 0.0
        f1_nihai = 2 * p_nihai * r_nihai / (p_nihai + r_nihai) if (p_nihai + r_nihai) else 0.0
        nihai_eval = {
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn,
            "kesinlik": round(p_nihai, 4),
            "duyarlilik": round(r_nihai, 4),
            "f1": round(f1_nihai, 4),
        }
        print(
            f"\n=== A4: Nihai Korumalı Pipeline Altın Küme Skoru ===\n"
            f"  TP={tp} FP={fp} FN={fn} TN={tn} | P={p_nihai:.4f} R={r_nihai:.4f} F1={f1_nihai:.4f}"
        )

        # Delta tablolarını yaz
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

        kanonik_aktif = len(bilesenler)
        aktif_ham_sayisi = len(aktif_satirlar)
        azalma_aktif = round(100.0 * (aktif_ham_sayisi - kanonik_aktif) / aktif_ham_sayisi, 2)
        gecen_sn = round(time.monotonic() - baslangic, 2)

        ozet = {
            "ham_tekil_ad": ham_tekil,
            "maskeli_ad_sayisi": len(maskeli_satirlar),
            "aktif_ham_ad_sayisi": aktif_ham_sayisi,
            "temiz_tekil_ad": n_temiz_tekil,
            "kanonik_kurum_sayisi": kanonik_aktif,
            "azalma_orani_aktif_yuzde": azalma_aktif,
            "uc_gram_sozluk_boyutu": len(cv_model.vocabulary),
            "temizlenen_jenerik_df2": JENERIK_KELIMELER_DF2,
            "temizlenen_bolum_uzmanlik": BOLUM_UZMANLIK_KELIMELERI,
            "esik_karsilastirma": karsilastirma,
            "secilen_esik": en_iyi_esik,
            "secilen_esik_f1": en_iyi_satir["f1"],
            "nihai_pipeline_altin_kume": nihai_eval,
            "lsh_kenar_sayisi": len(kenarlar),
            "korumali_kenar_sayisi": kabul_kenar,
            "lsh_sure_sn": lsh_sure_sn,
            "buyuk_bilesen_sayisi_30_ustu": len(zincirleme_rapor),
            "zincirleme_riski_detay": zincirleme_rapor[:10],
            "kurum_turu_bilesen_sayilari": dict(tur_sayilari),
            "ornek_bilesenler": ornek_bilesenler[:10],
            "sure_sn": gecen_sn,
        }
        with OZET_JSON.open("w", encoding="utf-8") as f:
            json.dump(ozet, f, ensure_ascii=False, indent=2)

        print(f"\nAdım 5a (Revizyon 1) tamamlandı ({gecen_sn:.2f} sn) -> {OZET_JSON}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
