"""
ADIM 5b — Türkiye kurum türü analizi, kompozisyon standardizasyonu,
MinHash-LSH ölçeklenebilirlik deneyi (10k / 50k / 100k dünya facility)
ve 3 grafik (07_kurum_turu_kayboldu.png, 08_lsh_esik_f1.png, 09_lsh_olceklenme.png).

Etik kural: Kurum adıyla kaybetme oranı sıralaması yapılmaz; yalnız kurum_turu
düzeyinde raporlama yapılır.
"""

from __future__ import annotations

import json
import math
import sys
import time
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.ml.feature import CountVectorizer, MinHashLSH
from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
ADIM05A_JSON = DELTA_KOK / "_adim05a_eslestirme.json"
ADIM05B_JSON = DELTA_KOK / "_adim05b_analiz.json"

plt.rcParams.update(
    {
        "figure.dpi": 150,
        "savefig.dpi": 150,
        "font.size": 10,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.labelsize": 10,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "axes.spines.top": False,
        "axes.spines.right": False,
    }
)


def wilson_ga(k: int, n: int, z: float = 1.959964) -> tuple[float, float]:
    """%95 Wilson güven aralığını yüzde (0-100) cinsinden döndürür."""
    if n <= 0:
        return (0.0, 0.0)
    p = k / n
    payda = 1.0 + (z**2) / n
    merkez = (p + (z**2) / (2.0 * n)) / payda
    yaricap = (z * math.sqrt((p * (1.0 - p) + (z**2) / (4.0 * n)) / n)) / payda
    return (
        round(100.0 * max(0.0, merkez - yaricap), 2),
        round(100.0 * min(1.0, merkez + yaricap), 2),
    )


def facility_temizle_global(sutun):
    """Dünya geneli facility adları için jenerik/maskeli temizleme (A5 ölçeklenme testi)."""
    c = F.lower(F.trim(sutun))
    c = F.regexp_replace(c, r"[^a-z0-9]+", " ")
    c = F.regexp_replace(c, r"\b\d+\b", " ")
    jenerik = (
        r"\b(hospital|hospitals|medical|center|centre|university|clinic|clinics|"
        r"research|institute|health|system|department|dept|of|and|the|for|in|at|"
        r"site|id|number|local|institution|investigational|investigator|study|"
        r"trial|clinical|school|medicine|faculty|cancer|oncology|cardiology|"
        r"neurology|pediatrics|surgery|care|regional|general|memorial|national|"
        r"community|children|childrens|veterans|affairs|va|inc|llc|ltd|corp|dr)\b"
    )
    t = F.regexp_replace(c, jenerik, " ")
    t = F.trim(F.regexp_replace(t, r"\s+", " "))
    return F.when(F.length(t) >= 3, t).otherwise(F.trim(F.regexp_replace(c, r"\s+", " ")))


def main() -> int:
    baslangic = time.monotonic()
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)

    if not ADIM05A_JSON.exists():
        print(f"[HATA] Önce scripts/05a_kurum_eslestirme.py çalıştırılmalıdır ({ADIM05A_JSON} yok).")
        return 1

    with ADIM05A_JSON.open("r", encoding="utf-8") as f:
        ozet_5a = json.load(f)

    spark = spark_oturumu_olustur(
        uygulama_adi="Adim05b_KurumAnalizi",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gold = spark.read.format("delta").load(delta_yolu("gold_features"))
        studies = spark.read.format("delta").load(delta_yolu("silver_studies"))
        eslesme = spark.read.format("delta").load(delta_yolu("silver_tr_kurum_eslesme"))
        sites = spark.read.format("delta").load(delta_yolu("silver_sites"))

        # ------------------------------------------------------------------
        # 1. Türkiye etiketli çalışmalarını lead sponsor'un kurum_turu ile eşleştir
        # ------------------------------------------------------------------
        print("1/4 Türkiye kurum türü analizleri hesaplanıyor...")
        tr_df = (
            gold.filter((F.col("has_tr_site") == F.lit(True)) & F.col("etiket").isNotNull())
            .select("nctId", "etiket", "etiket_uclu", "kayit_yili", "sz_n_locations")
            .join(
                studies.select("nctId", F.trim(F.col("lead_sponsor_name")).alias("ham_ad")),
                on="nctId",
                how="inner",
            )
            .join(
                eslesme.select("ham_ad", "kurum_turu").distinct(),
                on="ham_ad",
                how="left",
            )
            .withColumn("kurum_turu", F.coalesce(F.col("kurum_turu"), F.lit("DIGER")))
            .withColumn(
                "donem",
                F.when(F.col("kayit_yili") <= 2015, F.lit("2008-2015"))
                .when(F.col("kayit_yili") <= 2019, F.lit("2016-2019"))
                .otherwise(F.lit("2020-2023")),
            )
            .withColumn(
                "tek_merkezli",
                F.when(F.col("sz_n_locations") == 1, F.lit(1)).otherwise(F.lit(0)),
            )
            .cache()
        )
        n_tr_toplam = tr_df.count()
        print(f"    Türkiye etiketli çalışma: {n_tr_toplam:,}")

        # Genel kurum_turu özeti
        genel_rows = (
            tr_df.groupBy("kurum_turu")
            .agg(
                F.count("*").alias("toplam"),
                F.sum(F.when(F.col("etiket_uclu") == 0, 1).otherwise(0)).alias("bildirildi"),
                F.sum(F.when(F.col("etiket_uclu") == 1, 1).otherwise(0)).alias("erken_sonlanma"),
                F.sum(F.when(F.col("etiket_uclu") == 2, 1).otherwise(0)).alias("sonucsuz_tamamlanma"),
                F.sum("etiket").alias("kayboldu"),
                F.sum("tek_merkezli").alias("tek_merkezli_n"),
            )
            .orderBy(F.desc("toplam"))
            .collect()
        )
        kurum_turu_genel = []
        for r in genel_rows:
            n = int(r["toplam"])
            k = int(r["kayboldu"])
            ci_alt, ci_ust = wilson_ga(k, n)
            kurum_turu_genel.append(
                {
                    "kurum_turu": r["kurum_turu"],
                    "toplam": n,
                    "pay_yuzde": round(100.0 * n / n_tr_toplam, 2),
                    "bildirildi": int(r["bildirildi"]),
                    "erken_sonlanma": int(r["erken_sonlanma"]),
                    "sonucsuz_tamamlanma": int(r["sonucsuz_tamamlanma"]),
                    "kayboldu": k,
                    "kayboldu_orani": round(100.0 * k / n, 2),
                    "wilson_alt": ci_alt,
                    "wilson_ust": ci_ust,
                    "tek_merkezli_orani": round(100.0 * int(r["tek_merkezli_n"]) / n, 2),
                }
            )

        # Dönem × kurum_turu kırılımı
        donem_toplam_map = {
            r["donem"]: int(r["count"]) for r in tr_df.groupBy("donem").count().collect()
        }
        donem_tur_rows = (
            tr_df.groupBy("donem", "kurum_turu")
            .agg(
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.sum("tek_merkezli").alias("tek_merkezli_n"),
            )
            .orderBy("donem", F.desc("toplam"))
            .collect()
        )
        donem_kurum_turu = []
        for r in donem_tur_rows:
            n = int(r["toplam"])
            k = int(r["kayboldu"])
            ci_alt, ci_ust = wilson_ga(k, n)
            d_top = donem_toplam_map[r["donem"]]
            donem_kurum_turu.append(
                {
                    "donem": r["donem"],
                    "kurum_turu": r["kurum_turu"],
                    "toplam": n,
                    "donem_payi_yuzde": round(100.0 * n / d_top, 2),
                    "kayboldu": k,
                    "kayboldu_orani": round(100.0 * k / n, 2),
                    "wilson_alt": ci_alt,
                    "wilson_ust": ci_ust,
                    "tek_merkezli_orani": round(100.0 * int(r["tek_merkezli_n"]) / n, 2),
                }
            )

        # Dönem bazında genel özet (tek merkezli oranı ve ham kayboldu oranı)
        donem_genel_rows = (
            tr_df.groupBy("donem")
            .agg(
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.sum("tek_merkezli").alias("tek_merkezli_n"),
                F.sum(
                    F.when(
                        F.col("kurum_turu").isin(["UNIVERSITE", "EGITIM_ARASTIRMA"]), 1
                    ).otherwise(0)
                ).alias("uni_eah_n"),
                F.sum(
                    F.when(
                        F.col("kurum_turu").isin(["UNIVERSITE", "EGITIM_ARASTIRMA"])
                        & (F.col("tek_merkezli") == 1),
                        1,
                    ).otherwise(0)
                ).alias("uni_eah_tek_merkez_n"),
            )
            .orderBy("donem")
            .collect()
        )
        donem_genel = []
        for r in donem_genel_rows:
            n = int(r["toplam"])
            k = int(r["kayboldu"])
            donem_genel.append(
                {
                    "donem": r["donem"],
                    "toplam": n,
                    "kayboldu_orani": round(100.0 * k / n, 2),
                    "tek_merkezli_orani": round(100.0 * int(r["tek_merkezli_n"]) / n, 2),
                    "uni_eah_payi": round(100.0 * int(r["uni_eah_n"]) / n, 2),
                    "uni_eah_tek_merkez_payi": round(
                        100.0 * int(r["uni_eah_tek_merkez_n"]) / n, 2
                    ),
                }
            )

        # ------------------------------------------------------------------
        # 2. Doğrudan Standardizasyon (Kompozisyon vs Dönem İçi Değişim)
        # Referans: 2008-2015 kurum_turu ağırlıkları -> 2020-2023 oranlarına uygula
        # ------------------------------------------------------------------
        print("2/4 Doğrudan standardizasyon hesaplanıyor...")
        ref_agirlik = {
            r["kurum_turu"]: r["toplam"] / donem_toplam_map["2008-2015"]
            for r in donem_kurum_turu
            if r["donem"] == "2008-2015"
        }
        oran_20_23 = {
            r["kurum_turu"]: r["kayboldu"] / r["toplam"]
            for r in donem_kurum_turu
            if r["donem"] == "2020-2023"
        }
        mevcut_turler = [t for t in ref_agirlik if t in oran_20_23]
        w_toplam = sum(ref_agirlik[t] for t in mevcut_turler)
        std_20_23 = 100.0 * sum(
            (ref_agirlik[t] / w_toplam) * oran_20_23[t] for t in mevcut_turler
        )

        ham_08_15 = next(r["kayboldu_orani"] for r in donem_genel if r["donem"] == "2008-2015")
        ham_20_23 = next(r["kayboldu_orani"] for r in donem_genel if r["donem"] == "2020-2023")
        toplam_artis = round(ham_20_23 - ham_08_15, 2)
        kompozisyon_etkisi = round(ham_20_23 - std_20_23, 2)
        ici_artis_etkisi = round(std_20_23 - ham_08_15, 2)

        standardizasyon = {
            "ham_2008_2015_yuzde": ham_08_15,
            "ham_2020_2023_yuzde": ham_20_23,
            "standardize_2020_2023_yuzde": round(std_20_23, 2),
            "toplam_artis_puan": toplam_artis,
            "kompozisyon_etkisi_puan": kompozisyon_etkisi,
            "kompozisyon_payi_yuzde": round(100.0 * kompozisyon_etkisi / toplam_artis, 1)
            if toplam_artis != 0
            else 0.0,
            "kurum_ici_artis_puan": ici_artis_etkisi,
            "kurum_ici_payi_yuzde": round(100.0 * ici_artis_etkisi / toplam_artis, 1)
            if toplam_artis != 0
            else 0.0,
        }
        print(
            f"    Ham 2008-2015: %{ham_08_15:.2f} | Ham 2020-2023: %{ham_20_23:.2f} | "
            f"Standardize 2020-2023: %{std_20_23:.2f} "
            f"(kompozisyon: +{kompozisyon_etkisi:.2f} puan, kurum içi: +{ici_artis_etkisi:.2f} puan)"
        )

        # ------------------------------------------------------------------
        # 3. Grafikler 07 ve 08
        # ------------------------------------------------------------------
        print("3/4 Grafikler (07 ve 08) çiziliyor...")
        # Grafik 07: Kurum türü × dönem gruplu çubuk (Wilson %95 GA, lejant altta, 'veri yok' ve N etiketli)
        pdf_dt = pd.DataFrame(donem_kurum_turu)
        tur_sirasi = ["UNIVERSITE", "EGITIM_ARASTIRMA", "ENDUSTRI", "SEHIR_HASTANESI", "OZEL", "DIGER"]
        tur_etiket = {
            "UNIVERSITE": "Üniversite",
            "EGITIM_ARASTIRMA": "Eğitim ve Araş.",
            "ENDUSTRI": "Endüstri",
            "SEHIR_HASTANESI": "Şehir Hast.",
            "OZEL": "Özel Hast.",
            "DIGER": "Diğer",
        }
        donemler = ["2008-2015", "2016-2019", "2020-2023"]
        renk_d = {"2008-2015": "#2b6cb0", "2016-2019": "#e67e22", "2020-2023": "#c0392b"}

        fig, ax = plt.subplots(figsize=(12.2, 6.4))
        x = np.arange(len(tur_sirasi))
        w = 0.26
        for idx, d in enumerate(donemler):
            alt_vals, err_low, err_high, n_vals = [], [], [], []
            for t in tur_sirasi:
                sat = pdf_dt[(pdf_dt["donem"] == d) & (pdf_dt["kurum_turu"] == t)]
                if len(sat) == 1:
                    val = float(sat["kayboldu_orani"].iloc[0])
                    lo = max(0.0, val - float(sat["wilson_alt"].iloc[0]))
                    hi = max(0.0, float(sat["wilson_ust"].iloc[0]) - val)
                    nv = int(sat["toplam"].iloc[0])
                else:
                    val, lo, hi, nv = 0.0, 0.0, 0.0, 0
                alt_vals.append(val)
                err_low.append(lo)
                err_high.append(hi)
                n_vals.append(nv)

            pos = x + (idx - 1) * w
            bars = ax.bar(
                pos,
                alt_vals,
                width=w,
                color=renk_d[d],
                label=d,
                yerr=[err_low, err_high],
                capsize=3,
                error_kw={"elinewidth": 1.1, "ecolor": "#333333"},
            )
            for b, v, hi, nv in zip(bars, alt_vals, err_high, n_vals):
                cx = b.get_x() + b.get_width() / 2
                if nv > 0:
                    ax.text(
                        cx,
                        min(104, v + hi + 1.8),
                        f"%{v:.0f}",
                        ha="center",
                        va="bottom",
                        fontsize=7.8,
                        fontweight="bold",
                    )
                    ax.text(
                        cx,
                        -3.8,
                        f"n={nv}",
                        ha="center",
                        va="top",
                        fontsize=6.8,
                        color="#444444",
                        rotation=45,
                    )
                else:
                    ax.text(
                        cx,
                        4.0,
                        "veri yok",
                        ha="center",
                        va="bottom",
                        fontsize=7.2,
                        color="#777777",
                        rotation=90,
                        style="italic",
                    )

        ax.set_xticks(x)
        ax.set_xticklabels([tur_etiket[t] for t in tur_sirasi], fontsize=10)
        ax.tick_params(axis="x", pad=24)
        ax.set_ylim(0, 114)
        ax.set_ylabel("Kayboldu Oranı (%) — %95 Wilson GA")
        ax.set_title("Türkiye Çalışmalarında Kurum Türü ve Döneme Göre Kayboldu Oranı")
        ax.legend(
            title="Kayıt Dönemi",
            loc="upper center",
            bbox_to_anchor=(0.5, -0.17),
            ncol=3,
            frameon=True,
        )
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "07_kurum_turu_kayboldu.png", bbox_inches="tight")
        plt.close(fig)

        # Grafik 08: Ham vs Temizlenmiş LSH eşik taraması (Kesinlik / Duyarlılık / F1)
        pdf_ham = pd.DataFrame(ozet_5a["esik_karsilastirma"]["ham"])
        pdf_temiz = pd.DataFrame(ozet_5a["esik_karsilastirma"]["temizlenmis"])
        fig, ax = plt.subplots(figsize=(9.5, 5.2))
        ax.plot(pdf_ham["esik"], pdf_ham["f1"], "o--", linewidth=1.9, color="#c0392b", alpha=0.55, label="Ham — F1")
        ax.plot(pdf_ham["esik"], pdf_ham["kesinlik"], "s--", linewidth=1.4, color="#1f4e79", alpha=0.45, label="Ham — Kesinlik")
        ax.plot(pdf_temiz["esik"], pdf_temiz["f1"], "^-", linewidth=2.8, color="#c0392b", label="Temizlenmiş — F1")
        ax.plot(pdf_temiz["esik"], pdf_temiz["kesinlik"], "s-", linewidth=2.2, color="#1f4e79", label="Temizlenmiş — Kesinlik")
        ax.plot(pdf_temiz["esik"], pdf_temiz["duyarlilik"], "d-", linewidth=2.2, color="#2e8b57", label="Temizlenmiş — Duyarlılık")
        for _, row in pdf_temiz.iterrows():
            ax.annotate(f"{row['f1']:.2f}", (row["esik"], row["f1"]), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8.5, color="#c0392b", fontweight="bold")
        for _, row in pdf_ham.iterrows():
            ax.annotate(f"{row['f1']:.2f}", (row["esik"], row["f1"]), textcoords="offset points", xytext=(0, -13), ha="center", fontsize=8, color="#883333")
        ax.axvline(ozet_5a["secilen_esik"], color="#555555", linestyle=":", alpha=0.7, label=f"Seçilen eşik ({ozet_5a['secilen_esik']})")
        ax.set_xticks(pdf_temiz["esik"])
        ax.set_ylim(0, 1.12)
        ax.set_xlabel("Jaccard Mesafe Eşiği")
        ax.set_ylabel("Skor")
        ax.set_title("MinHash-LSH Eşik Taraması — Ham vs Temizlenmiş (Altın Küme N=200)")
        ax.legend(frameon=True, loc="lower left", ncol=2, fontsize=8.5)
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "08_lsh_esik_f1.png")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 4. A5: Temizlenmiş adlarla ölçeklenebilirlik (10k, 50k; 50k < 120sn ise 100k)
        # ------------------------------------------------------------------
        print("4/4 Temizlenmiş adlarla MinHash-LSH ölçeklenebilirlik deneyi çalışıyor...")
        mask_desen = (
            r"(^|\b)(local institution|investigational site|investigator site|"
            r"site number|site reference|research site|clinical trial site|"
            r"clinical study site|study site)(\b|$)|^\d[\d\s]*$"
        )
        dunya_fac = (
            sites.filter(F.col("facility").isNotNull() & (F.trim(F.col("facility")) != ""))
            .filter(~F.lower(F.col("facility")).rlike(mask_desen))
            .select(facility_temizle_global(F.col("facility")).alias("norm_ad"))
            .filter(F.length("norm_ad") >= 4)
            .distinct()
            .orderBy(F.rand(42))
            .limit(100_000)
            .withColumn("fid", F.monotonically_increasing_id())
            .withColumn(
                "uc_gramlar",
                F.expr(
                    "array_distinct(transform(sequence(1, greatest(length(norm_ad) - 2, 1)), "
                    "i -> substring(norm_ad, i, 3)))"
                ),
            )
            .cache()
        )
        toplam_dunya_havuz = dunya_fac.count()
        print(f"    Önbelleğe alınan temiz tekil dünya facility havuzu: {toplam_dunya_havuz:,}")

        olcek_sonuclari = []
        elli_bin_sure = 9999.0
        for boyut in [10_000, 50_000, 100_000]:
            if boyut == 100_000 and elli_bin_sure >= 120.0:
                print(f"    50k süresi {elli_bin_sure:.2f} sn >= 120 sn olduğundan 100k atlandı (A5 kuralı).")
                break
            alt_df = dunya_fac.limit(boyut).repartition(64).cache()
            n_gercek = alt_df.count()
            t0 = time.monotonic()
            cv = CountVectorizer(inputCol="uc_gramlar", outputCol="ozellikler", binary=True, minDF=1)
            vec = cv.fit(alt_df).transform(alt_df)
            mh = MinHashLSH(inputCol="ozellikler", outputCol="hashler", numHashTables=3, seed=42)
            model = mh.fit(vec)
            n_cift = (
                model.approxSimilarityJoin(vec, vec, 0.4, distCol="dist")
                .filter(F.col("datasetA.fid") < F.col("datasetB.fid"))
                .count()
            )
            sure = round(time.monotonic() - t0, 2)
            alt_df.unpersist()
            if boyut == 50_000:
                elli_bin_sure = sure
            olcek_sonuclari.append(
                {
                    "boyut": n_gercek,
                    "sure_sn": sure,
                    "aday_cift_sayisi": n_cift,
                    "num_hash_tables": 3,
                    "esik": 0.4,
                }
            )
            print(f"    Temiz N={n_gercek:>7,} -> süre={sure:>6.2f} sn | eşleşen çift={n_cift:,}")

        # Grafik 09: Ham (önceki ölçüm) vs Temizlenmiş ölçeklenme karşılaştırması
        ham_olcek = [
            {"boyut": 10000, "sure_sn": 19.31, "aday_cift_sayisi": 73244},
            {"boyut": 50000, "sure_sn": 308.97, "aday_cift_sayisi": 1939390},
            {"boyut": 100000, "sure_sn": 1053.61, "aday_cift_sayisi": 7573319},
        ]
        pdf_ham_o = pd.DataFrame(ham_olcek)
        pdf_temiz_o = pd.DataFrame(olcek_sonuclari)

        fig, ax = plt.subplots(figsize=(9.0, 5.0))
        ax.plot(
            pdf_ham_o["boyut"] / 1000.0,
            pdf_ham_o["sure_sn"],
            "o--",
            linewidth=2.0,
            color="#c0392b",
            alpha=0.75,
            label="Ham facility adları",
        )
        ax.plot(
            pdf_temiz_o["boyut"] / 1000.0,
            pdf_temiz_o["sure_sn"],
            "s-",
            linewidth=2.5,
            color="#1f4e79",
            label="Temizlenmiş facility adları",
        )
        for _, row in pdf_ham_o.iterrows():
            ax.annotate(f"{row['sure_sn']:.1f}s", (row["boyut"] / 1000.0, row["sure_sn"]), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8, color="#c0392b")
        for _, row in pdf_temiz_o.iterrows():
            ax.annotate(f"{row['sure_sn']:.1f}s", (row["boyut"] / 1000.0, row["sure_sn"]), textcoords="offset points", xytext=(0, -14), ha="center", fontsize=8.5, color="#1f4e79", fontweight="bold")
        ax.set_xticks([10, 50, 100])
        ax.set_xticklabels(["10k", "50k", "100k"])
        ax.set_ylim(0, max(pdf_ham_o["sure_sn"].max(), pdf_temiz_o["sure_sn"].max()) * 1.18)
        ax.set_xlabel("Tekil Dünya Merkezi (facility) Sayısı")
        ax.set_ylabel("MinHash-LSH Self-Join Süresi (sn)")
        ax.set_title("MinHash-LSH Ölçeklenebilirlik — Ham vs Temizlenmiş (numHashTables=3, ≤ 0,4)")
        ax.legend(frameon=True, loc="upper left")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "09_lsh_olceklenme.png")
        plt.close(fig)

        gecen_sn = round(time.monotonic() - baslangic, 2)
        sonuc = {
            "n_tr_etiketli": n_tr_toplam,
            "kurum_turu_genel": kurum_turu_genel,
            "donem_genel": donem_genel,
            "donem_kurum_turu": donem_kurum_turu,
            "standardizasyon": standardizasyon,
            "olceklenebilirlik": olcek_sonuclari,
            "sure_sn": gecen_sn,
        }
        with ADIM05B_JSON.open("w", encoding="utf-8") as f:
            json.dump(sonuc, f, ensure_ascii=False, indent=2)

        print(f"\nAdım 5b kurum analizi tamamlandı ({gecen_sn:.2f} sn) -> {ADIM05B_JSON}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
