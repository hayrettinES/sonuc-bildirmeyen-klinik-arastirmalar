"""
ADIM 4a — Betimsel analiz grafikleri ve Delta özet tabloları.
gold_features (etiketli satırlar) üzerinden 6 grafik (reports/figures/*.png, 150 dpi)
ve 7 Delta özet tablosu (data/delta/ozet_*) üretir.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
OZET_JSON = DELTA_KOK / "_adim04_betimsel.json"

# Görsel stil ayarları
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


def ozet_delta_yaz(df: DataFrame, ad: str) -> None:
    """Özet tabloyu data/delta/ozet_<ad> olarak kaydeder."""
    hedef = delta_yolu(f"ozet_{ad}")
    (
        df.coalesce(1)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(hedef)
    )


def main() -> int:
    baslangic = time.monotonic()
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)

    spark = spark_oturumu_olustur(
        uygulama_adi="Adim04a_Betimsel",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gold = spark.read.format("delta").load(delta_yolu("gold_features"))
        studies_sil = spark.read.format("delta").load(delta_yolu("silver_studies"))

        # Etiketli ana çalışma evreni (etiket IS NOT NULL)
        df = gold.filter(F.col("etiket").isNotNull()).cache()
        toplam_etiketli = df.count()
        print(f"Etiketli çalışma sayısı: {toplam_etiketli:,}")

        rapor: dict[str, Any] = {"toplam_etiketli": toplam_etiketli}

        # ------------------------------------------------------------------
        # 1. Kayıt yılına göre kayboldu oranı (Tüm Dünya, Türkiye, ABD)
        # ------------------------------------------------------------------
        print("1/7 Kayıt yılına göre kayboldu oranı hesaplanıyor...")
        yil_dunya = (
            df.groupBy("kayit_yili")
            .agg(
                F.lit("Tüm Dünya").alias("seri"),
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
        )
        yil_tr = (
            df.filter(F.col("has_tr_site") == F.lit(True))
            .groupBy("kayit_yili")
            .agg(
                F.lit("Türkiye Merkezli").alias("seri"),
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
        )
        yil_us = (
            df.filter(F.col("has_us_site") == F.lit(True))
            .groupBy("kayit_yili")
            .agg(
                F.lit("ABD Merkezli").alias("seri"),
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
        )
        df_yil = yil_dunya.unionByName(yil_tr).unionByName(yil_us).orderBy("seri", "kayit_yili")
        ozet_delta_yaz(df_yil, "kayit_yili")
        pdf_yil = df_yil.toPandas()
        rapor["kayit_yili"] = pdf_yil.to_dict(orient="records")

        fig, ax = plt.subplots(figsize=(10.5, 5.5))
        renkler = {
            "Tüm Dünya": "#1f4e79",
            "Türkiye Merkezli": "#c0392b",
            "ABD Merkezli": "#2e8b57",
        }
        isaretler = {"Tüm Dünya": "o", "Türkiye Merkezli": "s", "ABD Merkezli": "^"}

        def wilson_ga_yuzde(k: np.ndarray, n: np.ndarray, z: float = 1.959964) -> tuple[np.ndarray, np.ndarray]:
            p = k / n
            payda = 1.0 + (z**2) / n
            merkez = (p + (z**2) / (2.0 * n)) / payda
            yaricap = (z * np.sqrt((p * (1.0 - p) + (z**2) / (4.0 * n)) / n)) / payda
            return 100.0 * np.clip(merkez - yaricap, 0.0, 1.0), 100.0 * np.clip(merkez + yaricap, 0.0, 1.0)

        for seri in ["Tüm Dünya", "Türkiye Merkezli", "ABD Merkezli"]:
            alt = pdf_yil[pdf_yil["seri"] == seri].sort_values("kayit_yili")
            ax.plot(
                alt["kayit_yili"],
                alt["kayboldu_orani"],
                marker=isaretler[seri],
                linewidth=2.2,
                color=renkler[seri],
                label=f"{seri} (N={int(alt['toplam'].sum()):,})",
            )
            if seri == "Türkiye Merkezli":
                alt_ci, ust_ci = wilson_ga_yuzde(
                    alt["kayboldu"].to_numpy(dtype=float),
                    alt["toplam"].to_numpy(dtype=float),
                )
                ax.fill_between(
                    alt["kayit_yili"],
                    alt_ci,
                    ust_ci,
                    color=renkler[seri],
                    alpha=0.18,
                    label="Türkiye %95 Wilson GA",
                )
            # İlk, son ve her 3 yılda bir değer etiketi yaz
            for _, row in alt.iterrows():
                yil = int(row["kayit_yili"])
                if yil in (2008, 2011, 2014, 2017, 2020, 2023):
                    offset = 7 if seri != "ABD Merkezli" else -13
                    if seri == "Türkiye Merkezli" and yil <= 2014:
                        offset = -14
                    ax.annotate(
                        f"%{row['kayboldu_orani']:.1f}",
                        (yil, row["kayboldu_orani"]),
                        textcoords="offset points",
                        xytext=(0, offset),
                        ha="center",
                        fontsize=8,
                        color=renkler[seri],
                        fontweight="bold",
                    )
        ax.set_title("Kayıt Yılına Göre Sonuç Bildirmeme (Kayboldu) Oranı (2008–2023)")
        ax.set_xlabel("Kayıt Yılı")
        ax.set_ylabel("Kayboldu Oranı (%)")
        ax.set_xticks(range(2008, 2024))
        ax.set_ylim(20, 105)
        ax.legend(frameon=True, loc="lower right")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "01_kayit_yili_kayboldu.png")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 2. etiket_uclu yığılmış çubuk (100%): Türkiye / ABD merkezli / İkisi de değil
        # ------------------------------------------------------------------
        print("2/7 Bölge bazında üçlü etiket dağılımı hesaplanıyor...")
        ortak_tr_us = df.filter(
            (F.col("has_tr_site") == F.lit(True)) & (F.col("has_us_site") == F.lit(True))
        ).count()
        rapor["tr_ve_us_ortak_calisma"] = ortak_tr_us

        def bolge_ozet(filtre_df: DataFrame, ad: str) -> DataFrame:
            return filtre_df.agg(
                F.lit(ad).alias("bolge"),
                F.count("*").alias("toplam"),
                F.sum(F.when(F.col("etiket_uclu") == 0, 1).otherwise(0)).alias("bildirildi"),
                F.sum(F.when(F.col("etiket_uclu") == 1, 1).otherwise(0)).alias("erken_sonlanma"),
                F.sum(F.when(F.col("etiket_uclu") == 2, 1).otherwise(0)).alias(
                    "sonucsuz_tamamlanma"
                ),
            )

        df_bolge = (
            bolge_ozet(df.filter(F.col("has_tr_site") == F.lit(True)), "Türkiye Merkezli")
            .unionByName(
                bolge_ozet(df.filter(F.col("has_us_site") == F.lit(True)), "ABD Merkezli")
            )
            .unionByName(
                bolge_ozet(
                    df.filter(
                        (F.col("has_tr_site") == F.lit(False))
                        & (F.col("has_us_site") == F.lit(False))
                    ),
                    "İkisi de Değil",
                )
            )
            .withColumn("bildirildi_yuzde", F.round(100.0 * F.col("bildirildi") / F.col("toplam"), 2))
            .withColumn(
                "erken_sonlanma_yuzde",
                F.round(100.0 * F.col("erken_sonlanma") / F.col("toplam"), 2),
            )
            .withColumn(
                "sonucsuz_tamamlanma_yuzde",
                F.round(100.0 * F.col("sonucsuz_tamamlanma") / F.col("toplam"), 2),
            )
        )
        ozet_delta_yaz(df_bolge, "bolge_etiket_uclu")
        pdf_bolge = df_bolge.toPandas()
        rapor["bolge_etiket_uclu"] = pdf_bolge.to_dict(orient="records")

        fig, ax = plt.subplots(figsize=(9, 5.2))
        x = np.arange(len(pdf_bolge))
        b0 = pdf_bolge["bildirildi_yuzde"].to_numpy()
        b1 = pdf_bolge["erken_sonlanma_yuzde"].to_numpy()
        b2 = pdf_bolge["sonucsuz_tamamlanma_yuzde"].to_numpy()

        ax.bar(x, b0, width=0.52, label="Bildirildi (0)", color="#2e8b57")
        ax.bar(x, b1, width=0.52, bottom=b0, label="Erken Sonlanma (1)", color="#e67e22")
        ax.bar(
            x,
            b2,
            width=0.52,
            bottom=b0 + b1,
            label="Sonuçsuz Tamamlanma (2)",
            color="#c0392b",
        )
        for i in range(len(pdf_bolge)):
            if b0[i] >= 4:
                ax.text(i, b0[i] / 2, f"%{b0[i]:.1f}", ha="center", va="center", color="white", fontweight="bold")
            if b1[i] >= 3:
                ax.text(i, b0[i] + b1[i] / 2, f"%{b1[i]:.1f}", ha="center", va="center", color="white", fontweight="bold")
            if b2[i] >= 4:
                ax.text(i, b0[i] + b1[i] + b2[i] / 2, f"%{b2[i]:.1f}", ha="center", va="center", color="white", fontweight="bold")

        etiketler_x = [
            f"{r['bolge']}\n(N={int(r['toplam']):,})" for _, r in pdf_bolge.iterrows()
        ]
        ax.set_xticks(x)
        ax.set_xticklabels(etiketler_x)
        ax.set_ylabel("Oran (%)")
        ax.set_ylim(0, 108)
        ax.set_title(
            f"Bölgelere Göre Üçlü Sonuç Dağılımı (Not: TR∩ABD çok merkezli ortak N={ortak_tr_us:,})"
        )
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.14), ncol=3, frameon=False)
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "02_etiket_uclu_bolge.png", bbox_inches="tight")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 3. lead_sponsor_class bazında kayboldu oranı (N >= 1.000)
        # ------------------------------------------------------------------
        print("3/7 Sponsor sınıfı bazında kayboldu oranı hesaplanıyor...")
        df_sponsor = (
            df.groupBy("lead_sponsor_class")
            .agg(
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
            .filter(F.col("toplam") >= 1000)
            .orderBy(F.desc("kayboldu_orani"))
        )
        ozet_delta_yaz(df_sponsor, "sponsor_sinifi")
        pdf_sp = df_sponsor.toPandas()
        rapor["sponsor_sinifi"] = pdf_sp.to_dict(orient="records")

        fig, ax = plt.subplots(figsize=(9.5, 5))
        bars = ax.barh(
            pdf_sp["lead_sponsor_class"][::-1],
            pdf_sp["kayboldu_orani"][::-1],
            color="#3465a4",
            height=0.6,
        )
        for bar, (_, row) in zip(bars, pdf_sp[::-1].iterrows()):
            ax.text(
                bar.get_width() + 1.0,
                bar.get_y() + bar.get_height() / 2,
                f"%{row['kayboldu_orani']:.1f}  (N={int(row['toplam']):,})",
                va="center",
                fontsize=9,
            )
        ax.set_xlim(0, 115)
        ax.set_xlabel("Kayboldu Oranı (%)")
        ax.set_title("Destekleyici Sınıfına (lead_sponsor_class) Göre Kayboldu Oranı (N ≥ 1.000)")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "03_sponsor_sinifi_kayboldu.png")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 4. Faz bazında kayboldu oranı
        # ------------------------------------------------------------------
        print("4/7 Faz bazında kayboldu oranı hesaplanıyor...")
        faz_etiket = (
            F.when(F.col("faz_yok") == 1, F.lit("YOK"))
            .when(F.col("faz_erken1") == 1, F.lit("ERKEN1"))
            .when((F.col("faz_1") == 1) & (F.col("faz_2") == 1), F.lit("1/2"))
            .when((F.col("faz_2") == 1) & (F.col("faz_3") == 1), F.lit("2/3"))
            .when(F.col("faz_1") == 1, F.lit("1"))
            .when(F.col("faz_2") == 1, F.lit("2"))
            .when(F.col("faz_3") == 1, F.lit("3"))
            .when(F.col("faz_4") == 1, F.lit("4"))
            .otherwise(F.lit("DIGER"))
        )
        df_faz = (
            df.withColumn("faz", faz_etiket)
            .groupBy("faz")
            .agg(
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
        )
        ozet_delta_yaz(df_faz, "faz")
        pdf_faz = df_faz.toPandas()
        sira = ["ERKEN1", "1", "1/2", "2", "2/3", "3", "4", "YOK"]
        pdf_faz["sira"] = pdf_faz["faz"].apply(lambda v: sira.index(v) if v in sira else 99)
        pdf_faz = pdf_faz.sort_values("sira").drop(columns=["sira"])
        rapor["faz"] = pdf_faz.to_dict(orient="records")

        fig, ax = plt.subplots(figsize=(9.5, 5))
        bars = ax.bar(pdf_faz["faz"], pdf_faz["kayboldu_orani"], color="#2b6cb0", width=0.6)
        for bar, (_, row) in zip(bars, pdf_faz.iterrows()):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height() + 1.5,
                f"%{row['kayboldu_orani']:.1f}\n(N={int(row['toplam']):,})",
                ha="center",
                va="bottom",
                fontsize=8,
            )
        ax.set_ylim(0, 105)
        ax.set_xlabel("Klinik Araştırma Fazı")
        ax.set_ylabel("Kayboldu Oranı (%)")
        ax.set_title("Faz Bazında Sonuç Bildirmeme (Kayboldu) Oranı")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "04_faz_kayboldu.png")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 5. ana_alan bazında kayboldu oranı (en büyük 12 tıbbi alan, yatay çubuk, sıralı)
        # ------------------------------------------------------------------
        print("5/7 ana_alan bazında kayboldu oranı hesaplanıyor...")
        df_alan = (
            df.groupBy("ana_alan")
            .agg(
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
            .orderBy(F.desc("toplam"))
        )
        ozet_delta_yaz(df_alan, "ana_alan")
        pdf_alan_tum = df_alan.toPandas()
        pdf_alan12 = (
            pdf_alan_tum[pdf_alan_tum["ana_alan"] != "BILINMIYOR"]
            .head(12)
            .sort_values("kayboldu_orani", ascending=True)
        )
        rapor["ana_alan_ilk12"] = pdf_alan12.sort_values("kayboldu_orani", ascending=False).to_dict(
            orient="records"
        )

        fig, ax = plt.subplots(figsize=(10.5, 6.2))
        bars = ax.barh(
            pdf_alan12["ana_alan"],
            pdf_alan12["kayboldu_orani"],
            color="#5b8fb9",
            height=0.65,
        )
        for bar, (_, row) in zip(bars, pdf_alan12.iterrows()):
            ax.text(
                bar.get_width() + 0.8,
                bar.get_y() + bar.get_height() / 2,
                f"%{row['kayboldu_orani']:.1f}  (N={int(row['toplam']):,})",
                va="center",
                fontsize=8.5,
            )
        ax.set_xlim(0, 108)
        ax.set_xlabel("Kayboldu Oranı (%)")
        ax.set_title("En Sık 12 Hastalık Alanında (ana_alan) Kayboldu Oranı (BILINMIYOR Hariç)")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "05_ana_alan_kayboldu.png")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 6. Erken sonlanma nedenleri (whyStopped — Dünya vs Türkiye)
        # ------------------------------------------------------------------
        print("6/7 Erken sonlanma nedenleri (whyStopped) kategorize ediliyor...")
        erken_df = (
            df.filter(F.col("etiket_uclu") == 1)
            .select("nctId", "has_tr_site")
            .join(studies_sil.select("nctId", "whyStopped"), on="nctId", how="left")
        )
        ws = F.lower(F.trim(F.col("whyStopped")))
        neden_col = (
            F.when(ws.isNull() | (ws == ""), F.lit("BOS"))
            .when(ws.rlike(r"covid|pandemic|sars-cov-2|coronavirus"), F.lit("COVID"))
            .when(ws.rlike(r"accrual|enroll|recruit"), F.lit("KATILIMCI_YETERSIZ"))
            .when(ws.rlike(r"funding|budget|financial|lack of fund"), F.lit("FINANSMAN"))
            .when(ws.rlike(r"sponsor decision|business|strategic"), F.lit("SPONSOR_KARARI"))
            .when(ws.rlike(r"efficacy|futility|safety|adverse|toxic"), F.lit("ETKINLIK_GUVENLIK"))
            .when(ws.rlike(r"pi left|investigator"), F.lit("PI_AYRILDI"))
            .otherwise(F.lit("DIGER"))
        )

        erken_kat = erken_df.withColumn("neden", neden_col)
        n_dunya_erken = erken_kat.count()
        n_tr_erken = erken_kat.filter(F.col("has_tr_site") == F.lit(True)).count()

        neden_dunya = (
            erken_kat.groupBy("neden")
            .agg(F.count("*").alias("sayi"))
            .withColumn("kapsam", F.lit("Dünya"))
            .withColumn("oran_yuzde", F.round(100.0 * F.col("sayi") / F.lit(n_dunya_erken), 2))
        )
        neden_tr = (
            erken_kat.filter(F.col("has_tr_site") == F.lit(True))
            .groupBy("neden")
            .agg(F.count("*").alias("sayi"))
            .withColumn("kapsam", F.lit("Türkiye"))
            .withColumn(
                "oran_yuzde",
                F.round(100.0 * F.col("sayi") / F.lit(max(n_tr_erken, 1)), 2),
            )
        )
        df_neden = neden_dunya.unionByName(neden_tr)
        ozet_delta_yaz(df_neden, "erken_sonlanma_nedenleri")

        pdf_neden = df_neden.toPandas()
        piv = (
            pdf_neden.pivot(index="neden", columns="kapsam", values="oran_yuzde")
            .fillna(0.0)
            .reindex(
                [
                    "KATILIMCI_YETERSIZ",
                    "DIGER",
                    "ETKINLIK_GUVENLIK",
                    "FINANSMAN",
                    "SPONSOR_KARARI",
                    "BOS",
                    "PI_AYRILDI",
                    "COVID",
                ]
            )
        )
        rapor["erken_sonlanma_nedenleri"] = {
            "n_dunya": n_dunya_erken,
            "n_turkiye": n_tr_erken,
            "tablo": pdf_neden.to_dict(orient="records"),
        }

        fig, ax = plt.subplots(figsize=(10.5, 5.8))
        y = np.arange(len(piv))
        h = 0.36
        d_vals = piv["Dünya"].to_numpy()[::-1]
        t_vals = piv["Türkiye"].to_numpy()[::-1]
        etiketler_y = list(piv.index)[::-1]

        b_d = ax.barh(y + h / 2, d_vals, height=h, label=f"Dünya (N={n_dunya_erken:,})", color="#1f4e79")
        b_t = ax.barh(y - h / 2, t_vals, height=h, label=f"Türkiye (N={n_tr_erken:,})", color="#c0392b")

        for bar in b_d:
            ax.text(bar.get_width() + 0.6, bar.get_y() + bar.get_height() / 2, f"%{bar.get_width():.1f}", va="center", fontsize=8)
        for bar in b_t:
            ax.text(bar.get_width() + 0.6, bar.get_y() + bar.get_height() / 2, f"%{bar.get_width():.1f}", va="center", fontsize=8)

        ax.set_yticks(y)
        ax.set_yticklabels(etiketler_y)
        ax.set_xlim(0, max(d_vals.max(), t_vals.max()) + 10)
        ax.set_xlabel("Erken Sonlanan Çalışmalar İçindeki Pay (%)")
        ax.set_title("Erken Sonlanma Nedenleri (whyStopped) — Dünya vs Türkiye")
        ax.legend(loc="lower right")
        fig.tight_layout()
        fig.savefig(GRAFIK_DIZINI / "06_erken_sonlanma_nedenleri.png")
        plt.close(fig)

        # ------------------------------------------------------------------
        # 7. Türkiye içinde lead_sponsor_class dağılımı ve kayboldu oranı (tablo)
        # ------------------------------------------------------------------
        print("7/7 Türkiye içinde sponsor sınıfı dağılımı hesaplanıyor...")
        df_tr_sp = (
            df.filter(F.col("has_tr_site") == F.lit(True))
            .groupBy("lead_sponsor_class")
            .agg(
                F.count("*").alias("toplam"),
                F.sum("etiket").alias("kayboldu"),
                F.round(100.0 * F.avg("etiket"), 2).alias("kayboldu_orani"),
            )
            .orderBy(F.desc("toplam"))
        )
        ozet_delta_yaz(df_tr_sp, "tr_sponsor_sinifi")
        pdf_tr_sp = df_tr_sp.toPandas()
        tr_toplam = int(pdf_tr_sp["toplam"].sum())
        pdf_tr_sp["pay_yuzde"] = (100.0 * pdf_tr_sp["toplam"] / tr_toplam).round(2)
        rapor["tr_sponsor_sinifi"] = pdf_tr_sp.to_dict(orient="records")

        gecen_sn = round(time.monotonic() - baslangic, 2)
        rapor["sure_sn"] = gecen_sn
        with OZET_JSON.open("w", encoding="utf-8") as f:
            json.dump(rapor, f, ensure_ascii=False, indent=2)

        print(f"\nAdım 4a betimsel analiz tamamlandı ({gecen_sn:.2f} sn) -> {GRAFIK_DIZINI}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
