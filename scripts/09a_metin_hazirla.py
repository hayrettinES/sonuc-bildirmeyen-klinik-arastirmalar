"""
ADIM 9a — Metin Hazırlama, Metin Sızıntısı Denetimi ve Tabakalı Örneklem (Spark).

Yapılanlar:
  1. gold_features (etiket IS NOT NULL, 213.739 satır) + silver_studies (briefTitle,
     brief_summary, eligibility_criteria) birleştirilip metin oluşturulur:
     metin = briefTitle + " [SEP] " + brief_summary + " [SEP] " + eligibility_criteria
  2. Metin sızıntısı denetimi: 11 şüpheli kalıbın kayboldu=1 vs kayboldu=0 görülme
     oranları tüm 213.739 çalışmada ölçülür ve 21_metin_sizinti_kaliplari.png üretilir.
  3. metin_maskeli sütunu üretilir (durum/erken durdurma ve gerçekleşen katılımcı
     sayısı ifadeleri "[MASK]" ile değiştirilir).
  4. Tüm 213.739 satır data/delta/gold_metin olarak yazılır (09b TF-IDF tüm ~125k
     eğitim verisini buradan okur).
  5. PubMedBERT için etiket-tabakalı örneklem (seed=42):
       - data/metin/egitim.parquet    (40.000)
       - data/metin/dogrulama.parquet (6.000)
       - data/metin/test.parquet      (56.306 — test bölümünün tamamı)
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
METIN_DIZINI = PROJE_KOKU / "data" / "metin"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
OZET_JSON = DELTA_KOK / "_adim09a_metin.json"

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

SIZINTI_KALIPLARI: list[tuple[str, str]] = [
    ("terminated", r"(?i)\bterminated\b"),
    ("withdrawn", r"(?i)\bwithdrawn\b"),
    ("suspended", r"(?i)\bsuspended\b"),
    ("was stopped", r"(?i)\bwas\s+stopped\b"),
    ("stopped early", r"(?i)\bstopped\s+early\b"),
    ("study was halted", r"(?i)\bstudy\s+was\s+halted\b"),
    ("results", r"(?i)\bresults?\b"),
    ("were enrolled", r"(?i)\bwere\s+enrolled\b"),
    ("completed", r"(?i)\bcompleted\b"),
    ("enrolled patients", r"(?i)\benrolled\s+patients?\b"),
    ("participants were", r"(?i)\bparticipants?\s+were\b"),
]

# Maskeleme düzenli ifadeleri (erken sonlanma + gerçekleşen kayıt/sonuç izleri)
MASKE_DURUM_REGEX = (
    r"(?i)\b("
    r"prematurely\s+terminated|prematurely\s+stopped|stopped\s+early|"
    r"study\s+was\s+halted|was\s+halted|halted\s+early|was\s+stopped|"
    r"discontinued\s+early|terminated|withdrawn|suspended"
    r")\b"
)
MASKE_KATILIM_REGEX = (
    r"(?i)\b("
    r"\d[\d,\.]*\s+(?:patients?|participants?|subjects?)\s+(?:were|have\s+been)\s+"
    r"(?:enrolled|randomized|recruited|treated|included|completed)|"
    r"(?:were|have\s+been)\s+enrolled|enrolled\s+patients?|participants?\s+were"
    r")\b"
)


def tabakali_orneklem_al(pdf: pd.DataFrame, hedef_n: int, seed: int = 42) -> pd.DataFrame:
    """etiket sütununa göre tam hedef_n satırlık deterministik tabakalı örneklem alır."""
    if len(pdf) <= hedef_n:
        return pdf.sort_values("nctId").reset_index(drop=True)
    pdf = pdf.sort_values("nctId").reset_index(drop=True)
    n0_top = int((pdf["etiket"] == 0).sum())
    n1_top = int((pdf["etiket"] == 1).sum())
    p0 = n0_top / len(pdf)
    hedef_0 = min(n0_top, int(round(hedef_n * p0)))
    hedef_1 = min(n1_top, hedef_n - hedef_0)

    s0 = pdf[pdf["etiket"] == 0].sample(n=hedef_0, random_state=seed)
    s1 = pdf[pdf["etiket"] == 1].sample(n=hedef_1, random_state=seed)
    birlesik = pd.concat([s0, s1], ignore_index=True).sort_values("nctId").reset_index(drop=True)
    return birlesik


def main() -> int:
    baslangic = time.monotonic()
    METIN_DIZINI.mkdir(parents=True, exist_ok=True)
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)

    spark = spark_oturumu_olustur(
        uygulama_adi="Adim09a_MetinHazirla",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        gold = (
            spark.read.format("delta")
            .load(delta_yolu("gold_features"))
            .filter(F.col("etiket").isNotNull())
            .select("nctId", "bolum", "etiket", "etiket_uclu", "has_tr_site")
        )
        silver = (
            spark.read.format("delta")
            .load(delta_yolu("silver_studies"))
            .select("nctId", "briefTitle", "brief_summary", "eligibility_criteria")
        )

        df = (
            gold.join(silver, on="nctId", how="left")
            .withColumn(
                "metin",
                F.concat_ws(
                    " [SEP] ",
                    F.coalesce(F.trim(F.col("briefTitle")), F.lit("")),
                    F.coalesce(F.trim(F.col("brief_summary")), F.lit("")),
                    F.coalesce(F.trim(F.col("eligibility_criteria")), F.lit("")),
                ),
            )
            .withColumn(
                "metin_maskeli",
                F.regexp_replace(
                    F.regexp_replace(F.col("metin"), MASKE_DURUM_REGEX, "[MASK]"),
                    MASKE_KATILIM_REGEX,
                    "[MASK]",
                ),
            )
            .select("nctId", "bolum", "etiket", "etiket_uclu", "has_tr_site", "metin", "metin_maskeli")
            .cache()
        )

        n_toplam = df.count()
        print(f"Etiketli metin tablosu hazırlandı: {n_toplam:,} satır", flush=True)

        # 1. Metin sızıntısı denetimi (tüm 213.739 çalışma)
        agg_ifadeleri = [F.count("*").alias("n")]
        for ad, pat in SIZINTI_KALIPLARI:
            safe_k = ad.replace(" ", "_")
            agg_ifadeleri.append(
                F.sum(F.when(F.col("metin").rlike(pat), F.lit(1)).otherwise(F.lit(0))).alias(f"c_{safe_k}")
            )
        agg_ifadeleri.append(
            F.sum(F.when(F.col("metin") != F.col("metin_maskeli"), F.lit(1)).otherwise(F.lit(0))).alias("c_maskelenen")
        )

        grup_satirlar = {int(r["etiket"]): r.asDict() for r in df.groupBy("etiket").agg(*agg_ifadeleri).collect()}
        n0 = int(grup_satirlar[0]["n"])
        n1 = int(grup_satirlar[1]["n"])

        kalip_tablosu = []
        print("\n=== Metin Sızıntısı Denetimi (kayboldu=1 vs kayboldu=0) ===", flush=True)
        for ad, _ in SIZINTI_KALIPLARI:
            safe_k = ad.replace(" ", "_")
            c0 = int(grup_satirlar[0][f"c_{safe_k}"])
            c1 = int(grup_satirlar[1][f"c_{safe_k}"])
            o0 = round(100.0 * c0 / n0, 3)
            o1 = round(100.0 * c1 / n1, 3)
            fark = round(o1 - o0, 3)
            oran = round((o1 / o0), 2) if o0 > 0 else float("inf")
            kalip_tablosu.append(
                {
                    "kalip": ad,
                    "kayboldu_1_n": c1,
                    "kayboldu_1_pct": o1,
                    "kayboldu_0_n": c0,
                    "kayboldu_0_pct": o0,
                    "fark_yp": fark,
                    "oran_1_bolu_0": oran,
                }
            )
            print(f"  {ad:<18} | kayboldu=1: %{o1:6.3f} | kayboldu=0: %{o0:6.3f} | fark={fark:+6.3f} yp ({oran:.2f}x)", flush=True)

        mask_0 = int(grup_satirlar[0]["c_maskelenen"])
        mask_1 = int(grup_satirlar[1]["c_maskelenen"])
        maskeleme_ozet = {
            "maskelenen_toplam": mask_0 + mask_1,
            "maskelenen_toplam_pct": round(100.0 * (mask_0 + mask_1) / (n0 + n1), 2),
            "maskelenen_kayboldu_1_pct": round(100.0 * mask_1 / n1, 2),
            "maskelenen_kayboldu_0_pct": round(100.0 * mask_0 / n0, 2),
        }
        print(
            f"  Maskelenen kayıt: toplam={maskeleme_ozet['maskelenen_toplam']:,} (%{maskeleme_ozet['maskelenen_toplam_pct']}) | "
            f"kayboldu=1: %{maskeleme_ozet['maskelenen_kayboldu_1_pct']} | kayboldu=0: %{maskeleme_ozet['maskelenen_kayboldu_0_pct']}",
            flush=True,
        )

        # 2. Tüm 213.739 satırı Delta'ya yaz (09b TF-IDF buradan okuyacak)
        (
            df.coalesce(16)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(delta_yolu("gold_metin"))
        )
        print("data/delta/gold_metin yazıldı.", flush=True)

        # 3. PubMedBERT için tabakalı parquet dosyaları (egitim 40k, dogrulama 6k, test 56.306)
        eg_pdf = df.filter(F.col("bolum") == "egitim").toPandas()
        dog_pdf = df.filter(F.col("bolum") == "dogrulama").toPandas()
        test_pdf = df.filter(F.col("bolum") == "test").toPandas().sort_values("nctId").reset_index(drop=True)
        df.unpersist()
    finally:
        spark.stop()

    eg_orn = tabakali_orneklem_al(eg_pdf, 40_000, seed=42)
    dog_orn = tabakali_orneklem_al(dog_pdf, 6_000, seed=42)

    eg_orn.to_parquet(METIN_DIZINI / "egitim.parquet", index=False)
    dog_orn.to_parquet(METIN_DIZINI / "dogrulama.parquet", index=False)
    test_pdf.to_parquet(METIN_DIZINI / "test.parquet", index=False)

    print(
        f"Parquet örneklemleri yazıldı: egitim={len(eg_orn):,} (p1=%{100*eg_orn['etiket'].mean():.2f}), "
        f"dogrulama={len(dog_orn):,} (p1=%{100*dog_orn['etiket'].mean():.2f}), "
        f"test={len(test_pdf):,} (p1=%{100*test_pdf['etiket'].mean():.2f})",
        flush=True,
    )

    # 4. Grafik 21: Metin Sızıntı Kalıpları (21_metin_sizinti_kaliplari.png)
    pdf_k = pd.DataFrame(kalip_tablosu).sort_values("kayboldu_1_pct", ascending=True)
    fig, ax = plt.subplots(figsize=(10.5, 6.2))
    y = np.arange(len(pdf_k))
    h = 0.36
    b1 = ax.barh(y + h / 2, pdf_k["kayboldu_1_pct"], height=h, color="#c0392b", label=f"Kayboldu = 1 (N={n1:,})")
    b0 = ax.barh(y - h / 2, pdf_k["kayboldu_0_pct"], height=h, color="#1f4e79", label=f"Bildirildi = 0 (N={n0:,})")
    for b in b1:
        ax.text(b.get_width() + 0.35, b.get_y() + b.get_height() / 2, f"%{b.get_width():.2f}", va="center", fontsize=8, color="#8e2217")
    for b in b0:
        ax.text(b.get_width() + 0.35, b.get_y() + b.get_height() / 2, f"%{b.get_width():.2f}", va="center", fontsize=8, color="#143757")
    ax.set_yticks(y)
    ax.set_yticklabels(pdf_k["kalip"], fontsize=9.5)
    ax.set_xlim(0, max(pdf_k["kayboldu_1_pct"].max(), pdf_k["kayboldu_0_pct"].max()) * 1.18)
    ax.set_xlabel("Çalışma Metinlerinde Görülme Oranı (%)")
    ax.set_title("Metin Sızıntısı Denetimi: Şüpheli Kalıpların Sınıflara Göre Görülme Oranı")
    ax.legend(loc="lower right", frameon=True)
    fig.tight_layout()
    fig.savefig(GRAFIK_DIZINI / "21_metin_sizinti_kaliplari.png")
    plt.close(fig)

    gecen = round(time.monotonic() - baslangic, 2)
    ozet = {
        "toplam_etiketli": n_toplam,
        "kayboldu_0_n": n0,
        "kayboldu_1_n": n1,
        "orneklem_boyutlari": {
            "egitim_tam": int(len(eg_pdf)),
            "egitim_orneklem": int(len(eg_orn)),
            "egitim_orneklem_kayboldu_pct": round(100.0 * float(eg_orn["etiket"].mean()), 2),
            "dogrulama_tam": int(len(dog_pdf)),
            "dogrulama_orneklem": int(len(dog_orn)),
            "dogrulama_orneklem_kayboldu_pct": round(100.0 * float(dog_orn["etiket"].mean()), 2),
            "test_tam": int(len(test_pdf)),
            "test_kayboldu_pct": round(100.0 * float(test_pdf["etiket"].mean()), 2),
        },
        "sizinti_kaliplari": kalip_tablosu,
        "maskeleme_ozet": maskeleme_ozet,
        "sure_sn": gecen,
    }
    with OZET_JSON.open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    print(f"Adım 9a tamamlandı ({gecen:.2f} sn) -> {OZET_JSON}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
