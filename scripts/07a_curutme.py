"""
ADIM 7 — Çürütme Denemesi:
"Endüstri destekli çalışmalar sonucu daha çok saklar" iddiasının sınanması.

Veri: data/delta/gold_features (INDUSTRY vs OTHER karşılaştırması).
Bileşenler:
  1. Ham oranlar (kayboldu, erken_sonlanma, sonucsuz_tamamlanma) + %95 Wilson GA.
  2. Tabakalı analiz (faz × ana_alan, her iki grupta n >= 30):
     Mantel-Haenszel birleşik OR + %95 GA + Breslow-Day homojenlik testi + Simpson kontrolü.
  3. Artan kontrol setli lojistik regresyon (M0–M5, statsmodels Logit).
  4. Sonuç tanımı duyarlılığı (M4: kayboldu, erken_sonlanma, sonucsuz_tamamlanma, UNKNOWN dahil).
  5. Türkiye alt kümesi (has_tr_site == True): M0 ve M2.
  6. Karar kuralı uygulaması ve grafikler (15_curutme_forest.png, 16_tabaka_farki.png).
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
import statsmodels.formula.api as smf
from scipy.stats import norm
from statsmodels.stats.contingency_tables import StratifiedTable

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
SONUC_JSON = DELTA_KOK / "_adim07_curutme.json"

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


def wilson_ga(k: int, n: int, z: float = 1.959963984540054) -> tuple[float, float, float]:
    """Oran ve %95 Wilson güven aralığını (yüzde olarak) döndürür."""
    if n <= 0:
        return 0.0, 0.0, 0.0
    p = k / n
    denom = 1.0 + (z * z) / n
    merkez = (p + (z * z) / (2.0 * n)) / denom
    yari = (z * math.sqrt((p * (1.0 - p) + (z * z) / (4.0 * n)) / n)) / denom
    return round(100.0 * p, 2), round(100.0 * max(0.0, merkez - yari), 2), round(100.0 * min(1.0, merkez + yari), 2)


def karar_ver(or_val: float, ci_alt: float, ci_ust: float) -> str:
    """Önceden tanımlı karar kuralı."""
    if or_val < 1.0 and ci_ust < 1.0:
        return "iddia bu veriyle ÇÜRÜTÜLDÜ"
    if or_val > 1.0 and ci_alt > 1.0:
        return "DESTEKLENDİ"
    return "kararsız"


def tek_faz_etiketi(df: pd.DataFrame) -> pd.Series:
    """Faz ikili bayraklarından tek faz etiketi üretir: ERKEN1, 1, 1/2, 2, 2/3, 3, 4, YOK."""
    f_e1 = df["faz_erken1"].fillna(0).astype(int) == 1
    f_1 = df["faz_1"].fillna(0).astype(int) == 1
    f_2 = df["faz_2"].fillna(0).astype(int) == 1
    f_3 = df["faz_3"].fillna(0).astype(int) == 1
    f_4 = df["faz_4"].fillna(0).astype(int) == 1

    kosullar = [
        f_1 & f_2,
        f_2 & f_3,
        f_e1,
        f_1,
        f_2,
        f_3,
        f_4,
    ]
    secimler = ["1/2", "2/3", "ERKEN1", "1", "2", "3", "4"]
    return pd.Series(np.select(kosullar, secimler, default="YOK"), index=df.index)


def kayit_donemi_ata(yil: pd.Series) -> pd.Series:
    """Kayıt yılını 4 döneme ayırır."""
    return pd.cut(
        yil,
        bins=[2007, 2011, 2015, 2019, 2023],
        labels=["2008-2011", "2012-2015", "2016-2019", "2020-2023"],
    ).astype(str)


def logit_uydur(formul: str, veri: pd.DataFrame, hedef_terim: str = "industry") -> tuple[Any, dict[str, Any]]:
    """Statsmodels Logit modelini uydurur ve industry OR + GA + p + N + pseudo-R2 döndürür."""
    mdl = smf.logit(formul, data=veri)
    try:
        res = mdl.fit(disp=False, maxiter=100)
    except Exception:
        res = mdl.fit(method="bfgs", disp=False, maxiter=200)

    b = float(res.params[hedef_terim])
    se = float(res.bse[hedef_terim])
    p_val = float(res.pvalues[hedef_terim])
    or_val = math.exp(b)
    ci_alt = math.exp(b - 1.959963984540054 * se)
    ci_ust = math.exp(b + 1.959963984540054 * se)

    ozet = {
        "formul": formul,
        "n": int(res.nobs),
        "beta": round(b, 4),
        "se": round(se, 4),
        "or": round(or_val, 4),
        "ci_alt": round(ci_alt, 4),
        "ci_ust": round(ci_ust, 4),
        "p_degeri": float(f"{p_val:.3e}") if p_val < 1e-4 else round(p_val, 6),
        "pseudo_r2": round(float(res.prsquared), 4),
        "yakinsadi": bool(res.mle_retvals.get("converged", True)),
        "karar": karar_ver(or_val, ci_alt, ci_ust),
    }
    return res, ozet


def main() -> int:
    baslangic = time.monotonic()
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)

    # 1. Spark'tan yalnızca gerekli sütunları çek ve oturumu hemen kapat
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim07_Curutme",
        driver_memory="4g",
        shuffle_partitions=32,
    )
    try:
        gerekli = [
            "nctId",
            "etiket",
            "etiket_uclu",
            "etiket_unknown_dahil",
            "lead_sponsor_class",
            "faz_erken1",
            "faz_1",
            "faz_2",
            "faz_3",
            "faz_4",
            "faz_yok",
            "ana_alan",
            "kayit_yili",
            "has_us_site",
            "has_tr_site",
            "is_fda_regulated_drug",
            "is_fda_regulated_device",
        ]
        df_tum = spark.read.format("delta").load(delta_yolu("gold_features")).select(gerekli).toPandas()
    finally:
        spark.stop()

    print(f"gold_features yüklendi: {len(df_tum):,} satır", flush=True)

    # Ortak türetilmiş sütunlar
    df_tum["faz"] = tek_faz_etiketi(df_tum)
    df_tum["kayit_donemi"] = kayit_donemi_ata(df_tum["kayit_yili"])
    df_tum["has_us_site_i"] = df_tum["has_us_site"].astype(int)
    df_tum["has_tr_site_i"] = df_tum["has_tr_site"].astype(int)
    df_tum["is_fda_regulated_drug"] = df_tum["is_fda_regulated_drug"].fillna("BILINMIYOR").astype(str)
    df_tum["is_fda_regulated_device"] = df_tum["is_fda_regulated_device"].fillna("BILINMIYOR").astype(str)
    df_tum["ana_alan"] = df_tum["ana_alan"].fillna("BILINMIYOR").astype(str)

    # Etiketli evren (etiket IS NOT NULL)
    df_etiketli = df_tum[df_tum["etiket"].notna()].copy()
    sponsor_dagilim_etiketli = df_etiketli["lead_sponsor_class"].value_counts().to_dict()
    dislanan_siniflar = {
        k: int(v) for k, v in sponsor_dagilim_etiketli.items() if k not in {"INDUSTRY", "OTHER"}
    }
    dislanan_toplam = int(sum(dislanan_siniflar.values()))

    df = df_etiketli[df_etiketli["lead_sponsor_class"].isin(["INDUSTRY", "OTHER"])].copy()
    df["industry"] = (df["lead_sponsor_class"] == "INDUSTRY").astype(int)
    df["kayboldu"] = df["etiket"].astype(int)
    df["erken_sonlanma"] = (df["etiket_uclu"] == 1).astype(int)
    df["sonucsuz_tamamlanma"] = (df["etiket_uclu"] == 2).astype(int)

    print(
        f"Etiketli evren={len(df_etiketli):,} | INDUSTRY={int((df['industry']==1).sum()):,} | "
        f"OTHER={int((df['industry']==0).sum()):,} | Dışlanan={dislanan_toplam:,}",
        flush=True,
    )

    # ------------------------------------------------------------------
    # 1. Ham oranlar + %95 Wilson GA
    # ------------------------------------------------------------------
    ham_oranlar: dict[str, Any] = {}
    for grup_ad, ind_val in [("INDUSTRY", 1), ("OTHER", 0)]:
        sub = df[df["industry"] == ind_val]
        n = int(len(sub))
        k_kayb = int(sub["kayboldu"].sum())
        k_erk = int(sub["erken_sonlanma"].sum())
        k_son = int(sub["sonucsuz_tamamlanma"].sum())
        p_k, a_k, u_k = wilson_ga(k_kayb, n)
        p_e, a_e, u_e = wilson_ga(k_erk, n)
        p_s, a_s, u_s = wilson_ga(k_son, n)
        ham_oranlar[grup_ad] = {
            "n": n,
            "kayboldu": {"k": k_kayb, "oran": p_k, "ga_alt": a_k, "ga_ust": u_k},
            "erken_sonlanma": {"k": k_erk, "oran": p_e, "ga_alt": a_e, "ga_ust": u_e},
            "sonucsuz_tamamlanma": {"k": k_son, "oran": p_s, "ga_alt": a_s, "ga_ust": u_s},
        }
        print(
            f"  {grup_ad:<8} (N={n:,}): kayboldu=%{p_k} [{a_k}, {u_k}] | "
            f"erken=%{p_e} [{a_e}, {u_e}] | sonucsuz=%{p_s} [{a_s}, {u_s}]",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 2. Tabakalı analiz: faz × ana_alan (her iki grupta n >= 30)
    # ------------------------------------------------------------------
    print("\n=== 2. Tabakalı Analiz (faz × ana_alan, min n >= 30) ===", flush=True)
    tabaka_satirlari: list[dict[str, Any]] = []
    mh_tablolar: list[np.ndarray] = []

    for (fz, al), grp in df.groupby(["faz", "ana_alan"]):
        ind_g = grp[grp["industry"] == 1]
        oth_g = grp[grp["industry"] == 0]
        n_ind, n_oth = int(len(ind_g)), int(len(oth_g))
        if n_ind < 30 or n_oth < 30:
            continue

        a = int(ind_g["kayboldu"].sum())
        b = n_ind - a
        c = int(oth_g["kayboldu"].sum())
        d = n_oth - c

        ind_oran = round(100.0 * a / n_ind, 2)
        oth_oran = round(100.0 * c / n_oth, 2)
        fark_yp = round(ind_oran - oth_oran, 2)

        # Tabaka OR (0 hücreye karşı 0.5 düzeltmesi yalnız gösterim için)
        or_tab = ((a + 0.5) * (d + 0.5)) / ((b + 0.5) * (c + 0.5)) if (b == 0 or c == 0 or a == 0 or d == 0) else (a * d) / (b * c)

        tabaka_satirlari.append(
            {
                "faz": str(fz),
                "ana_alan": str(al),
                "n_industry": n_ind,
                "n_other": n_oth,
                "industry_kayboldu_pct": ind_oran,
                "other_kayboldu_pct": oth_oran,
                "fark_yp": fark_yp,
                "tabaka_or": round(float(or_tab), 4),
            }
        )
        # Mantel-Haenszel & Breslow-Day için sıfır sütun toplamı olmayan tabloları ekle
        if (a + c) > 0 and (b + d) > 0:
            mh_tablolar.append(np.array([[a, b], [c, d]], dtype=float))

    st = StratifiedTable(mh_tablolar)
    mh_or = float(st.oddsratio_pooled)
    mh_ci_alt, mh_ci_ust = st.oddsratio_pooled_confint()
    mh_p = float(st.test_null_odds().pvalue)
    bd_test = st.test_equal_odds()
    bd_stat = float(bd_test.statistic)
    bd_p = float(bd_test.pvalue)

    endustri_daha_kotu = [t for t in tabaka_satirlari if t["fark_yp"] > 0]
    endustri_daha_kotu.sort(key=lambda x: -x["fark_yp"])

    tabakali_ozet = {
        "gecerli_tabaka_sayisi": len(tabaka_satirlari),
        "mh_kullanilan_tabaka": len(mh_tablolar),
        "mh_or": round(mh_or, 4),
        "mh_ci_alt": round(float(mh_ci_alt), 4),
        "mh_ci_ust": round(float(mh_ci_ust), 4),
        "mh_p": float(f"{mh_p:.3e}") if mh_p < 1e-4 else round(mh_p, 6),
        "breslow_day_stat": round(bd_stat, 2),
        "breslow_day_p": float(f"{bd_p:.3e}") if bd_p < 1e-4 else round(bd_p, 6),
        "endustri_daha_kotu_sayisi": len(endustri_daha_kotu),
        "endustri_daha_kotu_tabakalar": endustri_daha_kotu,
    }
    print(
        f"  Geçerli tabaka={len(tabaka_satirlari)} | MH OR={mh_or:.4f} [{mh_ci_alt:.4f}, {mh_ci_ust:.4f}] (p={mh_p:.2e}) | "
        f"Breslow-Day={bd_stat:.2f} (p={bd_p:.2e}) | Endüstri daha kötü tabaka={len(endustri_daha_kotu)}",
        flush=True,
    )

    # ------------------------------------------------------------------
    # 3. Artan kontrol setli lojistik regresyon (M0–M5)
    # ------------------------------------------------------------------
    print("\n=== 3. Lojistik Regresyon Modelleri (M0–M5) ===", flush=True)
    formuller = {
        "M0": "kayboldu ~ industry",
        "M1": "kayboldu ~ industry + C(faz)",
        "M2": "kayboldu ~ industry + C(faz) + C(ana_alan)",
        "M3": "kayboldu ~ industry + C(faz) + C(ana_alan) + C(kayit_donemi)",
        "M4": "kayboldu ~ industry + C(faz) + C(ana_alan) + C(kayit_donemi) + has_us_site_i + C(is_fda_regulated_drug) + C(is_fda_regulated_device)",
        "M5": "kayboldu ~ industry * has_us_site_i + C(faz) + C(ana_alan) + C(kayit_donemi) + C(is_fda_regulated_drug) + C(is_fda_regulated_device)",
    }

    modeller_ozet: dict[str, Any] = {}
    m5_res = None
    for m_ad, form in formuller.items():
        res, oz = logit_uydur(form, df, hedef_terim="industry")
        modeller_ozet[m_ad] = oz
        if m_ad == "M5":
            m5_res = res
        print(
            f"  {m_ad}: OR={oz['or']:.4f} [{oz['ci_alt']:.4f}, {oz['ci_ust']:.4f}], "
            f"p={oz['p_degeri']}, N={oz['n']:,}, R2={oz['pseudo_r2']:.4f} -> {oz['karar']}",
            flush=True,
        )

    # M5: ABD dışı (has_us_site_i=0) ve ABD içi (has_us_site_i=1) ayrı industry OR
    assert m5_res is not None
    cov_m5 = m5_res.cov_params()
    b_ind = float(m5_res.params["industry"])
    se_ind = float(m5_res.bse["industry"])
    b_int = float(m5_res.params["industry:has_us_site_i"])
    se_int = float(m5_res.bse["industry:has_us_site_i"])
    p_int = float(m5_res.pvalues["industry:has_us_site_i"])

    b_us = b_ind + b_int
    var_us = float(
        cov_m5.loc["industry", "industry"]
        + cov_m5.loc["industry:has_us_site_i", "industry:has_us_site_i"]
        + 2.0 * cov_m5.loc["industry", "industry:has_us_site_i"]
    )
    se_us = math.sqrt(max(var_us, 1e-18))
    z_us = b_us / se_us
    p_us = float(2.0 * (1.0 - norm.cdf(abs(z_us))))

    or_abd_disi = math.exp(b_ind)
    ci_abd_disi = (math.exp(b_ind - 1.959963984540054 * se_ind), math.exp(b_ind + 1.959963984540054 * se_ind))
    or_abd_ici = math.exp(b_us)
    ci_abd_ici = (math.exp(b_us - 1.959963984540054 * se_us), math.exp(b_us + 1.959963984540054 * se_us))

    m5_etkilesim = {
        "etkilesim_beta": round(b_int, 4),
        "etkilesim_se": round(se_int, 4),
        "etkilesim_or": round(math.exp(b_int), 4),
        "etkilesim_p": float(f"{p_int:.3e}") if p_int < 1e-4 else round(p_int, 6),
        "abd_disi": {
            "or": round(or_abd_disi, 4),
            "ci_alt": round(ci_abd_disi[0], 4),
            "ci_ust": round(ci_abd_disi[1], 4),
            "p_degeri": modeller_ozet["M5"]["p_degeri"],
            "karar": karar_ver(or_abd_disi, ci_abd_disi[0], ci_abd_disi[1]),
        },
        "abd_ici": {
            "or": round(or_abd_ici, 4),
            "ci_alt": round(ci_abd_ici[0], 4),
            "ci_ust": round(ci_abd_ici[1], 4),
            "p_degeri": float(f"{p_us:.3e}") if p_us < 1e-4 else round(p_us, 6),
            "karar": karar_ver(or_abd_ici, ci_abd_ici[0], ci_abd_ici[1]),
        },
    }
    print(
        f"  M5 ABD dışı: OR={or_abd_disi:.4f} [{ci_abd_disi[0]:.4f}, {ci_abd_disi[1]:.4f}] | "
        f"M5 ABD içi: OR={or_abd_ici:.4f} [{ci_abd_ici[0]:.4f}, {ci_abd_ici[1]:.4f}] | "
        f"etkileşim p={p_int:.2e}",
        flush=True,
    )

    # ------------------------------------------------------------------
    # 4. Sonuç tanımı duyarlılığı (M4)
    # ------------------------------------------------------------------
    print("\n=== 4. Sonuç Tanımı Duyarlılığı (M4) ===", flush=True)
    m4_sag = "industry + C(faz) + C(ana_alan) + C(kayit_donemi) + has_us_site_i + C(is_fda_regulated_drug) + C(is_fda_regulated_device)"

    df_completed = df[df["etiket_uclu"].isin([0, 2])].copy()
    df_unk = df_tum[df_tum["lead_sponsor_class"].isin(["INDUSTRY", "OTHER"])].copy()
    df_unk["industry"] = (df_unk["lead_sponsor_class"] == "INDUSTRY").astype(int)
    df_unk["kayboldu_unk"] = df_unk["etiket_unknown_dahil"].astype(int)

    duyarlilik: dict[str, Any] = {
        "a_kayboldu": modeller_ozet["M4"],
    }
    _, duyarlilik["b_erken_sonlanma"] = logit_uydur(f"erken_sonlanma ~ {m4_sag}", df)
    _, duyarlilik["c_sonucsuz_tamamlanma_completed"] = logit_uydur(f"sonucsuz_tamamlanma ~ {m4_sag}", df_completed)
    _, duyarlilik["d_unknown_dahil"] = logit_uydur(f"kayboldu_unk ~ {m4_sag}", df_unk)

    for k_ad, oz in duyarlilik.items():
        print(
            f"  {k_ad:<34}: OR={oz['or']:.4f} [{oz['ci_alt']:.4f}, {oz['ci_ust']:.4f}], "
            f"p={oz['p_degeri']}, N={oz['n']:,} -> {oz['karar']}",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 5. Türkiye alt kümesi (has_tr_site == True)
    # ------------------------------------------------------------------
    print("\n=== 5. Türkiye Alt Kümesi (has_tr_site == True) ===", flush=True)
    df_tr = df[df["has_tr_site_i"] == 1].copy()
    tr_ind_n = int((df_tr["industry"] == 1).sum())
    tr_oth_n = int((df_tr["industry"] == 0).sum())
    tr_ind_k = int(df_tr.loc[df_tr["industry"] == 1, "kayboldu"].sum())
    tr_oth_k = int(df_tr.loc[df_tr["industry"] == 0, "kayboldu"].sum())

    # Türkiye'de nadir faz ve ana_alan kategorilerinde tam ayrışma (quasi-separation) riskini önle:
    # hem tam M2 hem de nadir (< 50 çalışma) kategorileri DIGER'de toplayan sade M2'yi kontrol et
    alan_say_tr = df_tr["ana_alan"].value_counts()
    sik_alan_tr = set(alan_say_tr[alan_say_tr >= 100].index)
    df_tr["ana_alan_tr"] = df_tr["ana_alan"].where(df_tr["ana_alan"].isin(sik_alan_tr), "DIGER")

    faz_say_tr = df_tr["faz"].value_counts()
    sik_faz_tr = set(faz_say_tr[faz_say_tr >= 50].index)
    df_tr["faz_tr"] = df_tr["faz"].where(df_tr["faz"].isin(sik_faz_tr), "DIGER_FAZ")

    _, tr_m0 = logit_uydur("kayboldu ~ industry", df_tr)
    _, tr_m2 = logit_uydur("kayboldu ~ industry + C(faz_tr) + C(ana_alan_tr)", df_tr)
    _, tr_m4 = logit_uydur(
        "kayboldu ~ industry + C(faz_tr) + C(ana_alan_tr) + C(kayit_donemi) + has_us_site_i",
        df_tr,
    )

    turkiye_ozet = {
        "n_toplam": int(len(df_tr)),
        "n_industry": tr_ind_n,
        "n_other": tr_oth_n,
        "industry_kayboldu": dict(zip(["oran", "ga_alt", "ga_ust"], wilson_ga(tr_ind_k, tr_ind_n))),
        "other_kayboldu": dict(zip(["oran", "ga_alt", "ga_ust"], wilson_ga(tr_oth_k, tr_oth_n))),
        "gruplama_notu": (
            f"Türkiye alt kümesinde (N={len(df_tr):,}) tam ayrışmayı önlemek için "
            f"n < 50 olan fazlar 'DIGER_FAZ' ({len(sik_faz_tr)} ana faz kaldı), "
            f"n < 100 olan hastalık alanları 'DIGER' ({len(sik_alan_tr)} ana alan kaldı) grubunda birleştirildi."
        ),
        "M0_tr": tr_m0,
        "M2_tr": tr_m2,
        "M4_tr_us": tr_m4,
    }
    print(
        f"  TR (N={len(df_tr):,}, IND={tr_ind_n:,}, OTH={tr_oth_n:,}) | "
        f"M0 OR={tr_m0['or']:.4f} [{tr_m0['ci_alt']:.4f}, {tr_m0['ci_ust']:.4f}] | "
        f"M2 OR={tr_m2['or']:.4f} [{tr_m2['ci_alt']:.4f}, {tr_m2['ci_ust']:.4f}] | "
        f"M4(US) OR={tr_m4['or']:.4f} [{tr_m4['ci_alt']:.4f}, {tr_m4['ci_ust']:.4f}]",
        flush=True,
    )

    # ------------------------------------------------------------------
    # 6. Grafik 15: Forest Grafiği (15_curutme_forest.png)
    # ------------------------------------------------------------------
    print("\n=== 6. Grafikler Üretiliyor (15 & 16) ===", flush=True)
    forest_satirlar = [
        ("M0: Ham (yalnız industry)", modeller_ozet["M0"]["or"], modeller_ozet["M0"]["ci_alt"], modeller_ozet["M0"]["ci_ust"], "#1f4e79"),
        ("M1: + Faz", modeller_ozet["M1"]["or"], modeller_ozet["M1"]["ci_alt"], modeller_ozet["M1"]["ci_ust"], "#1f4e79"),
        ("M2: + Faz + Hastalık Alanı", modeller_ozet["M2"]["or"], modeller_ozet["M2"]["ci_alt"], modeller_ozet["M2"]["ci_ust"], "#1f4e79"),
        ("M3: + Kayıt Dönemi", modeller_ozet["M3"]["or"], modeller_ozet["M3"]["ci_alt"], modeller_ozet["M3"]["ci_ust"], "#1f4e79"),
        ("M4 (Ana): + ABD + FDA Yükümlülüğü", modeller_ozet["M4"]["or"], modeller_ozet["M4"]["ci_alt"], modeller_ozet["M4"]["ci_ust"], "#0b3c5d"),
        ("M5: ABD Dışı (has_us_site=0)", m5_etkilesim["abd_disi"]["or"], m5_etkilesim["abd_disi"]["ci_alt"], m5_etkilesim["abd_disi"]["ci_ust"], "#2e86ab"),
        ("M5: ABD İçi (has_us_site=1)", m5_etkilesim["abd_ici"]["or"], m5_etkilesim["abd_ici"]["ci_alt"], m5_etkilesim["abd_ici"]["ci_ust"], "#2e86ab"),
        ("MH Birleşik (Faz × Alan Tabakalı)", tabakali_ozet["mh_or"], tabakali_ozet["mh_ci_alt"], tabakali_ozet["mh_ci_ust"], "#3c7a89"),
        ("Duyarlılık (b): Yalnız Erken Sonlanma", duyarlilik["b_erken_sonlanma"]["or"], duyarlilik["b_erken_sonlanma"]["ci_alt"], duyarlilik["b_erken_sonlanma"]["ci_ust"], "#c0392b"),
        ("Duyarlılık (c): Sonuçsuz Tamamlanma (COMPLETED)", duyarlilik["c_sonucsuz_tamamlanma_completed"]["or"], duyarlilik["c_sonucsuz_tamamlanma_completed"]["ci_alt"], duyarlilik["c_sonucsuz_tamamlanma_completed"]["ci_ust"], "#8e44ad"),
        ("Duyarlılık (d): UNKNOWN Dahil", duyarlilik["d_unknown_dahil"]["or"], duyarlilik["d_unknown_dahil"]["ci_alt"], duyarlilik["d_unknown_dahil"]["ci_ust"], "#8e44ad"),
        ("Türkiye Alt Kümesi — M2 (Faz + Alan)", tr_m2["or"], tr_m2["ci_alt"], tr_m2["ci_ust"], "#d35400"),
    ]

    fig, ax = plt.subplots(figsize=(11.5, 6.8))
    y_pos = np.arange(len(forest_satirlar))[::-1]
    for y, (etiket, or_v, alt_v, ust_v, renk) in zip(y_pos, forest_satirlar):
        ax.errorbar(
            or_v,
            y,
            xerr=[[or_v - alt_v], [ust_v - or_v]],
            fmt="o",
            color=renk,
            ecolor=renk,
            elinewidth=2.0,
            capsize=4,
            markersize=6.5,
        )
        ax.text(
            ust_v * 1.05,
            y,
            f"OR={or_v:.2f} [{alt_v:.2f}, {ust_v:.2f}]",
            va="center",
            fontsize=8.5,
            color="#222222",
        )

    ax.axvline(1.0, color="#c0392b", linestyle="--", linewidth=1.4, label="Etkisizlik çizgisi (OR = 1,0)")
    ax.set_xscale("log")
    ax.set_yticks(y_pos)
    ax.set_yticklabels([r[0] for r in forest_satirlar], fontsize=9.2)
    min_x = min(r[2] for r in forest_satirlar) * 0.75
    max_x = max(r[3] for r in forest_satirlar) * 2.4
    ax.set_xlim(min_x, max_x)
    ax.set_xlabel("Endüstri Odds Oranı (INDUSTRY vs OTHER, Log Ölçek)\n← Endüstri Daha Az Kaybeder (OR < 1)  |  Endüstri Daha Çok Kaybeder (OR > 1) →")
    ax.set_title("Çürütme Denemesi: Endüstri Sponsorluğunun Kaybolma Etkisi (OR ve %95 GA)", fontsize=11)
    ax.legend(loc="lower right", frameon=True)
    fig.tight_layout()
    fig.savefig(GRAFIK_DIZINI / "15_curutme_forest.png")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 7. Grafik 16: Faz × Hastalık Alanı Fark Isı Haritası (16_tabaka_farki.png)
    # ------------------------------------------------------------------
    faz_sirasi = ["ERKEN1", "1", "1/2", "2", "2/3", "3", "4", "YOK"]
    pdf_tab = pd.DataFrame(tabaka_satirlari)
    # En çok geçerli tabakaya / toplam çalışmaya sahip hastalık alanlarını sırala
    alan_sirasi = (
        df[df["ana_alan"] != "BILINMIYOR"]["ana_alan"]
        .value_counts()
        .head(14)
        .index.tolist()
    )
    mat_fark = pd.DataFrame(np.nan, index=alan_sirasi, columns=faz_sirasi)
    mat_not = pd.DataFrame("", index=alan_sirasi, columns=faz_sirasi)

    for r in tabaka_satirlari:
        if r["ana_alan"] in mat_fark.index and r["faz"] in mat_fark.columns:
            mat_fark.loc[r["ana_alan"], r["faz"]] = r["fark_yp"]
            mat_not.loc[r["ana_alan"], r["faz"]] = f"{r['fark_yp']:+.1f}"

    fig, ax = plt.subplots(figsize=(12.2, 7.6))
    vals = mat_fark.to_numpy(dtype=float)
    vmax = max(35.0, float(np.nanmax(np.abs(vals))) if not np.all(np.isnan(vals)) else 35.0)

    cmap = plt.cm.RdBu_r.copy()
    cmap.set_bad(color="#d9d9d9")
    im = ax.imshow(np.ma.masked_invalid(vals), cmap=cmap, vmin=-vmax, vmax=vmax, aspect="auto")

    ax.set_xticks(np.arange(len(faz_sirasi)))
    ax.set_xticklabels(faz_sirasi, fontsize=9.5)
    ax.set_yticks(np.arange(len(alan_sirasi)))
    ax.set_yticklabels(alan_sirasi, fontsize=8.8)

    for i in range(len(alan_sirasi)):
        for j in range(len(faz_sirasi)):
            v = vals[i, j]
            if np.isnan(v):
                ax.text(j, i, "n<30", ha="center", va="center", fontsize=7.2, color="#666666")
            else:
                txt_col = "white" if abs(v) > vmax * 0.52 else "#111111"
                ax.text(j, i, mat_not.iloc[i, j], ha="center", va="center", fontsize=8.0, fontweight="bold", color=txt_col)

    cbar = fig.colorbar(im, ax=ax, shrink=0.82, pad=0.02)
    cbar.set_label("INDUSTRY − OTHER Kayboldu Farkı (Yüzde Puan)\n(Negatif / Mavi: Endüstri Daha Az Kaybeder)")
    ax.set_xlabel("Çalışma Fazı")
    ax.set_ylabel("Ana Hastalık Alanı (İlk 14 MeSH Üst Kategorisi)")
    ax.set_title("Faz × Hastalık Alanı Tabakalarında Endüstri − Akademi Kaybolma Farkı (Yüzde Puan)")
    fig.tight_layout()
    fig.savefig(GRAFIK_DIZINI / "16_tabaka_farki.png")
    plt.close(fig)

    gecen_sn = round(time.monotonic() - baslangic, 2)
    cikti = {
        "evren": {
            "gold_toplam": int(len(df_tum)),
            "etiketli_toplam": int(len(df_etiketli)),
            "analiz_toplam_ind_oth": int(len(df)),
            "dislanan_toplam": dislanan_toplam,
            "dislanan_siniflar": dislanan_siniflar,
        },
        "ham_oranlar": ham_oranlar,
        "tabakali_analiz": tabakali_ozet,
        "tabaka_detay": tabaka_satirlari,
        "modeller": modeller_ozet,
        "m5_etkilesim": m5_etkilesim,
        "sonuc_tanimi_duyarlilik": duyarlilik,
        "turkiye_alt_kumesi": turkiye_ozet,
        "sure_sn": gecen_sn,
    }
    with SONUC_JSON.open("w", encoding="utf-8") as f:
        json.dump(cikti, f, ensure_ascii=False, indent=2)

    print(f"\nAdım 7 çürütme analizi tamamlandı ({gecen_sn:.2f} sn) -> {SONUC_JSON}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
