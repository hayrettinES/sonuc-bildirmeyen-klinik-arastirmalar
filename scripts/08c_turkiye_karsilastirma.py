"""
ADIM 8c — Türkiye Köprüsü: Türkiye'de Oran Gerçekten Farklı mı?

Veri: data/delta/gold_yayin (259.009 çalışma, 08a'da üretildi).
Analizler:
  1. Ham karşılaştırma (TR vs Dünya): kayboldu, etiket_uclu, 4'lü yayın sınıfı + Wilson GA.
  2. Dolaylı standardizasyon (sponsor_grup × has_us_site × kayit_donemi × faz):
     Genel ve dönem bazında (2008-2015, 2016-2019, 2020-2023) O/E + 1.000 bootstrap %95 GA.
  3. Kontrollü lojistik regresyon (statsmodels Logit): kayboldu ~ has_tr_site + kontroller
     ve has_tr_site × C(kayit_donemi) etkileşimi.
  4. Yayın hedefiyle lojistik regresyon: TAM_KAYIP (yalnız COMPLETED) ~ has_tr_site + kontroller
     ve dönem etkileşimi.
  5. Erken sonlanma gizlemesi kanıtı (betimleme): UNKNOWN oranı ve
     (last_update_post_date - study_first_post_date < 30 gün) oranı (TR vs Dünya).
  6. Grafikler: 17_tr_dunya_yayin_siniflari.png, 18_tr_oe_donem.png, 19_tr_or_donem.png.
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

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

DELTA_KOK = PROJE_KOKU / "data" / "delta"
GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"
SONUC_JSON = DELTA_KOK / "_adim08c_turkiye.json"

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


def wilson_ga(k: int, n: int, z: float = 1.959963984540054) -> dict[str, Any]:
    if n <= 0:
        return {"k": 0, "n": 0, "oran": 0.0, "ga_alt": 0.0, "ga_ust": 0.0}
    p = k / n
    denom = 1.0 + (z * z) / n
    merkez = (p + (z * z) / (2.0 * n)) / denom
    yari = (z * math.sqrt((p * (1.0 - p) + (z * z) / (4.0 * n)) / n)) / denom
    return {
        "k": int(k),
        "n": int(n),
        "oran": round(100.0 * p, 2),
        "ga_alt": round(100.0 * max(0.0, merkez - yari), 2),
        "ga_ust": round(100.0 * min(1.0, merkez + yari), 2),
    }


def tek_faz_etiketi(df: pd.DataFrame) -> pd.Series:
    f_e1 = df["faz_erken1"].fillna(0).astype(int) == 1
    f_1 = df["faz_1"].fillna(0).astype(int) == 1
    f_2 = df["faz_2"].fillna(0).astype(int) == 1
    f_3 = df["faz_3"].fillna(0).astype(int) == 1
    f_4 = df["faz_4"].fillna(0).astype(int) == 1
    kosullar = [f_1 & f_2, f_2 & f_3, f_e1, f_1, f_2, f_3, f_4]
    secimler = ["1/2", "2/3", "ERKEN1", "1", "2", "3", "4"]
    return pd.Series(np.select(kosullar, secimler, default="YOK"), index=df.index)


def kayit_donemi_ata(yil: pd.Series) -> pd.Series:
    return pd.cut(
        yil,
        bins=[2007, 2011, 2015, 2019, 2023],
        labels=["2008-2011", "2012-2015", "2016-2019", "2020-2023"],
    ).astype(str)


def oe_donemi_ata(yil: pd.Series) -> pd.Series:
    return pd.cut(
        yil,
        bins=[2007, 2015, 2019, 2023],
        labels=["2008-2015", "2016-2019", "2020-2023"],
    ).astype(str)


def dolayli_standardizasyon(
    df_tr: pd.DataFrame,
    df_dunya: pd.DataFrame,
    tabaka_cols: list[str],
    n_boot: int = 1000,
    seed: int = 42,
) -> dict[str, Any]:
    """Dünya tabaka oranlarını Türkiye tabaka bileşimine uygulayıp O/E + bootstrap %95 GA hesaplar."""
    dunya_oran = df_dunya.groupby(tabaka_cols)["kayboldu"].mean()
    dunya_genel = float(df_dunya["kayboldu"].mean())

    tr_kopya = df_tr[tabaka_cols + ["kayboldu"]].copy()
    tr_kopya["beklenen_p"] = (
        tr_kopya.set_index(tabaka_cols).index.map(dunya_oran).fillna(dunya_genel).to_numpy(dtype=float)
    )

    y_arr = tr_kopya["kayboldu"].to_numpy(dtype=float)
    e_arr = tr_kopya["beklenen_p"].to_numpy(dtype=float)
    n = len(y_arr)
    gozlenen_top = float(y_arr.sum())
    beklenen_top = float(e_arr.sum())
    oe = gozlenen_top / beklenen_top if beklenen_top > 0 else float("nan")

    rng = np.random.default_rng(seed)
    idx_mat = rng.integers(0, n, size=(n_boot, n))
    boot_o = y_arr[idx_mat].sum(axis=1)
    boot_e = e_arr[idx_mat].sum(axis=1)
    boot_oe = boot_o / np.maximum(boot_e, 1e-12)
    ga_alt, ga_ust = np.percentile(boot_oe, [2.5, 97.5])

    return {
        "n": int(n),
        "gozlenen_oran_pct": round(100.0 * gozlenen_top / n, 2),
        "beklenen_oran_pct": round(100.0 * beklenen_top / n, 2),
        "fark_yp": round(100.0 * (gozlenen_top - beklenen_top) / n, 2),
        "oe": round(float(oe), 4),
        "oe_ga_alt": round(float(ga_alt), 4),
        "oe_ga_ust": round(float(ga_ust), 4),
    }


def logit_tr_etkilesim(
    formul_ana: str,
    formul_etk: str,
    veri: pd.DataFrame,
    donemler: list[str],
) -> dict[str, Any]:
    """Ana modelde has_tr_site_i OR ve etkileşim modelinde dönem bazlı Türkiye OR'leri."""
    m_ana = smf.logit(formul_ana, data=veri).fit(disp=False, maxiter=100)
    b = float(m_ana.params["has_tr_site_i"])
    se = float(m_ana.bse["has_tr_site_i"])
    p = float(m_ana.pvalues["has_tr_site_i"])
    ana_ozet = {
        "n": int(m_ana.nobs),
        "or": round(math.exp(b), 4),
        "ci_alt": round(math.exp(b - 1.959963984540054 * se), 4),
        "ci_ust": round(math.exp(b + 1.959963984540054 * se), 4),
        "p_degeri": float(f"{p:.3e}") if p < 1e-4 else round(p, 6),
        "pseudo_r2": round(float(m_ana.prsquared), 4),
        "yakinsadi": bool(m_ana.mle_retvals.get("converged", True)),
    }

    m_etk = smf.logit(formul_etk, data=veri).fit(disp=False, maxiter=100)
    cov = m_etk.cov_params()
    b0 = float(m_etk.params["has_tr_site_i"])
    v0 = float(cov.loc["has_tr_site_i", "has_tr_site_i"])

    donem_or: dict[str, Any] = {}
    ref_donem = donemler[0]  # "2008-2011" alfabetik olarak referans
    for d in donemler:
        if d == ref_donem:
            bd = b0
            sed = math.sqrt(v0)
        else:
            terim = f"has_tr_site_i:C(kayit_donemi)[T.{d}]"
            bd = b0 + float(m_etk.params[terim])
            vd = v0 + float(cov.loc[terim, terim]) + 2.0 * float(cov.loc["has_tr_site_i", terim])
            sed = math.sqrt(max(vd, 1e-18))
        zd = bd / sed
        pd_val = float(2.0 * (1.0 - norm.cdf(abs(zd))))
        donem_or[d] = {
            "or": round(math.exp(bd), 4),
            "ci_alt": round(math.exp(bd - 1.959963984540054 * sed), 4),
            "ci_ust": round(math.exp(bd + 1.959963984540054 * sed), 4),
            "p_degeri": float(f"{pd_val:.3e}") if pd_val < 1e-4 else round(pd_val, 6),
        }

    return {
        "ana_model": ana_ozet,
        "etkilesim_pseudo_r2": round(float(m_etk.prsquared), 4),
        "etkilesim_yakinsadi": bool(m_etk.mle_retvals.get("converged", True)),
        "donem_bazli_or": donem_or,
    }


def main() -> int:
    baslangic = time.monotonic()
    GRAFIK_DIZINI.mkdir(parents=True, exist_ok=True)

    # Spark'tan tek seferde gerekli sütunları çek ve oturumu kapat
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim08c_TurkiyeKarsilastirma",
        driver_memory="4g",
        shuffle_partitions=32,
    )
    try:
        sutunlar = [
            "nctId",
            "etiket",
            "etiket_uclu",
            "overallStatus",
            "hasResults",
            "yayin_derived",
            "yayin_result",
            "yayin_var",
            "yayin_sinifi",
            "erken_sonlanma_mi",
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
            "study_first_post_date",
            "last_update_post_date",
        ]
        df_tum = spark.read.format("delta").load(delta_yolu("gold_yayin")).select(sutunlar).toPandas()
    finally:
        spark.stop()

    print(f"gold_yayin yüklendi: {len(df_tum):,} satır", flush=True)

    df_tum["faz"] = tek_faz_etiketi(df_tum)
    df_tum["kayit_donemi"] = kayit_donemi_ata(df_tum["kayit_yili"])
    df_tum["oe_donemi"] = oe_donemi_ata(df_tum["kayit_yili"])
    df_tum["has_us_site_i"] = df_tum["has_us_site"].astype(int)
    df_tum["has_tr_site_i"] = df_tum["has_tr_site"].astype(int)
    df_tum["industry"] = (df_tum["lead_sponsor_class"] == "INDUSTRY").astype(int)
    df_tum["sponsor_grup"] = np.where(
        df_tum["lead_sponsor_class"] == "INDUSTRY",
        "INDUSTRY",
        np.where(df_tum["lead_sponsor_class"] == "OTHER", "OTHER", "DIGER"),
    )
    df_tum["is_fda_regulated_drug"] = df_tum["is_fda_regulated_drug"].fillna("BILINMIYOR").astype(str)
    df_tum["is_fda_regulated_device"] = df_tum["is_fda_regulated_device"].fillna("BILINMIYOR").astype(str)
    df_tum["ana_alan"] = df_tum["ana_alan"].fillna("BILINMIYOR").astype(str)

    # Güncelleme farkı (gün)
    d_ilk = pd.to_datetime(df_tum["study_first_post_date"], errors="coerce")
    d_son = pd.to_datetime(df_tum["last_update_post_date"], errors="coerce")
    df_tum["guncelleme_gun"] = (d_son - d_ilk).dt.days
    df_tum["hic_guncellenmemis"] = (df_tum["guncelleme_gun"] < 30).fillna(False)

    df_etk = df_tum[df_tum["etiket"].notna()].copy()
    df_etk["kayboldu"] = df_etk["etiket"].astype(int)
    df_comp = df_tum[df_tum["overallStatus"] == "COMPLETED"].copy()
    df_comp["tam_kayip"] = (df_comp["yayin_sinifi"] == "TAM_KAYIP").astype(int)

    # ------------------------------------------------------------------
    # 1. Ham karşılaştırma (TR vs Dünya)
    # ------------------------------------------------------------------
    print("\n=== 1. Ham Karşılaştırma (Türkiye vs Dünya) ===", flush=True)
    ham: dict[str, Any] = {}
    siniflar_4 = ["TAM_BILDIRIM", "YALNIZ_REGISTRY", "YALNIZ_YAYIN", "TAM_KAYIP"]

    for ad, flag in [("TR", 1), ("DUNYA", 0)]:
        s_etk = df_etk[df_etk["has_tr_site_i"] == flag]
        s_comp = df_comp[df_comp["has_tr_site_i"] == flag]
        n_e = len(s_etk)
        n_c = len(s_comp)
        ham[ad] = {
            "etiketli_n": int(n_e),
            "kayboldu": wilson_ga(int(s_etk["kayboldu"].sum()), n_e),
            "etiket_uclu": {
                "bildirildi_0": wilson_ga(int((s_etk["etiket_uclu"] == 0).sum()), n_e),
                "erken_sonlanma_1": wilson_ga(int((s_etk["etiket_uclu"] == 1).sum()), n_e),
                "sonucsuz_tamamlanma_2": wilson_ga(int((s_etk["etiket_uclu"] == 2).sum()), n_e),
            },
            "yayin_sinifi_etiketli": {
                c: wilson_ga(int((s_etk["yayin_sinifi"] == c).sum()), n_e) for c in siniflar_4
            },
            "completed_n": int(n_c),
            "yayin_sinifi_completed": {
                c: wilson_ga(int((s_comp["yayin_sinifi"] == c).sum()), n_c) for c in siniflar_4
            },
        }
        print(
            f"  {ad:<5} (etiketli N={n_e:,}): kayboldu=%{ham[ad]['kayboldu']['oran']} | "
            f"COMPLETED TAM_KAYIP=%{ham[ad]['yayin_sinifi_completed']['TAM_KAYIP']['oran']} | "
            f"YALNIZ_YAYIN=%{ham[ad]['yayin_sinifi_completed']['YALNIZ_YAYIN']['oran']}",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 2. Dolaylı standardizasyon (Genel + Dönem bazlı)
    # ------------------------------------------------------------------
    print("\n=== 2. Dolaylı Standardizasyon (O/E + 1.000 Bootstrap GA) ===", flush=True)
    tabaka_cols = ["sponsor_grup", "has_us_site_i", "kayit_donemi", "faz"]
    tr_etk = df_etk[df_etk["has_tr_site_i"] == 1]
    du_etk = df_etk[df_etk["has_tr_site_i"] == 0]

    oe_sonuclar: dict[str, Any] = {
        "genel": dolayli_standardizasyon(tr_etk, du_etk, tabaka_cols, n_boot=1000, seed=42),
    }
    for donem in ["2008-2015", "2016-2019", "2020-2023"]:
        oe_sonuclar[donem] = dolayli_standardizasyon(
            tr_etk[tr_etk["oe_donemi"] == donem],
            du_etk[du_etk["oe_donemi"] == donem],
            tabaka_cols,
            n_boot=1000,
            seed=42,
        )

    for k, v in oe_sonuclar.items():
        print(
            f"  {k:<10} (N={v['n']:,}): Gözlenen=%{v['gozlenen_oran_pct']} vs Beklenen=%{v['beklenen_oran_pct']} | "
            f"O/E={v['oe']:.4f} [{v['oe_ga_alt']:.4f}, {v['oe_ga_ust']:.4f}]",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 3 & 4. Kontrollü lojistik regresyonlar (kayboldu & TAM_KAYIP)
    # ------------------------------------------------------------------
    print("\n=== 3. Kontrollü Lojistik Regresyon: kayboldu (Etiketli) ===", flush=True)
    donemler_4 = ["2008-2011", "2012-2015", "2016-2019", "2020-2023"]
    sag_ana = "has_tr_site_i + industry + C(faz) + C(ana_alan) + C(kayit_donemi) + has_us_site_i + C(is_fda_regulated_drug) + C(is_fda_regulated_device)"
    sag_etk = "has_tr_site_i * C(kayit_donemi) + industry + C(faz) + C(ana_alan) + has_us_site_i + C(is_fda_regulated_drug) + C(is_fda_regulated_device)"

    logit_kayboldu = logit_tr_etkilesim(
        f"kayboldu ~ {sag_ana}",
        f"kayboldu ~ {sag_etk}",
        df_etk,
        donemler_4,
    )
    print(
        f"  kayboldu ana OR={logit_kayboldu['ana_model']['or']} "
        f"[{logit_kayboldu['ana_model']['ci_alt']}, {logit_kayboldu['ana_model']['ci_ust']}] "
        f"(p={logit_kayboldu['ana_model']['p_degeri']}, R2={logit_kayboldu['ana_model']['pseudo_r2']})",
        flush=True,
    )
    for d, v in logit_kayboldu["donem_bazli_or"].items():
        print(f"    {d}: OR={v['or']} [{v['ci_alt']}, {v['ci_ust']}] (p={v['p_degeri']})", flush=True)

    print("\n=== 4. Kontrollü Lojistik Regresyon: TAM_KAYIP (Yalnız COMPLETED) ===", flush=True)
    logit_tam_kayip = logit_tr_etkilesim(
        f"tam_kayip ~ {sag_ana}",
        f"tam_kayip ~ {sag_etk}",
        df_comp,
        donemler_4,
    )
    print(
        f"  TAM_KAYIP ana OR={logit_tam_kayip['ana_model']['or']} "
        f"[{logit_tam_kayip['ana_model']['ci_alt']}, {logit_tam_kayip['ana_model']['ci_ust']}] "
        f"(p={logit_tam_kayip['ana_model']['p_degeri']}, R2={logit_tam_kayip['ana_model']['pseudo_r2']})",
        flush=True,
    )
    for d, v in logit_tam_kayip["donem_bazli_or"].items():
        print(f"    {d}: OR={v['or']} [{v['ci_alt']}, {v['ci_ust']}] (p={v['p_degeri']})", flush=True)

    # ------------------------------------------------------------------
    # 5. Erken sonlanma gizlemesi kanıtı (UNKNOWN ve <30 gün güncelleme)
    # ------------------------------------------------------------------
    print("\n=== 5. Erken Sonlanma Gizlemesi Kanıtları (Betimleme) ===", flush=True)
    gizleme: dict[str, Any] = {}
    for ad, flag in [("TR", 1), ("DUNYA", 0)]:
        sub_tum = df_tum[df_tum["has_tr_site_i"] == flag]
        sub_comp = sub_tum[sub_tum["overallStatus"] == "COMPLETED"]
        sub_unk = sub_tum[sub_tum["overallStatus"] == "UNKNOWN"]
        gizleme[ad] = {
            "toplam_n": int(len(sub_tum)),
            "unknown_orani": wilson_ga(int((sub_tum["overallStatus"] == "UNKNOWN").sum()), len(sub_tum)),
            "hic_guncellenmemis_tum": wilson_ga(int(sub_tum["hic_guncellenmemis"].sum()), len(sub_tum)),
            "hic_guncellenmemis_completed": wilson_ga(int(sub_comp["hic_guncellenmemis"].sum()), len(sub_comp)),
            "hic_guncellenmemis_unknown": wilson_ga(int(sub_unk["hic_guncellenmemis"].sum()), len(sub_unk)),
        }
        print(
            f"  {ad:<5} (N={len(sub_tum):,}): UNKNOWN=%{gizleme[ad]['unknown_orani']['oran']} | "
            f"Hiç güncellenmemiş (<30g) tüm=%{gizleme[ad]['hic_guncellenmemis_tum']['oran']} | "
            f"COMPLETED=%{gizleme[ad]['hic_guncellenmemis_completed']['oran']}",
            flush=True,
        )

    # ------------------------------------------------------------------
    # 6. Grafikler (17, 18, 19)
    # ------------------------------------------------------------------
    print("\n=== 6. Grafikler Üretiliyor (17, 18, 19) ===", flush=True)

    # Grafik 17: 4'lü yayın sınıfı yığılmış çubuk (TR vs Dünya — Etiketli & COMPLETED)
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 5.4), sharey=True)
    renkler_4 = {
        "TAM_BILDIRIM": "#1b7837",
        "YALNIZ_REGISTRY": "#5aae61",
        "YALNIZ_YAYIN": "#fdae61",
        "TAM_KAYIP": "#b2182b",
    }
    etiketler_4 = {
        "TAM_BILDIRIM": "Tam Bildirim (Registry + Yayın)",
        "YALNIZ_REGISTRY": "Yalnız Registry (CT.gov)",
        "YALNIZ_YAYIN": "Yalnız Yayın (PubMed/DERIVED)",
        "TAM_KAYIP": "Tam Kayıp (İkisi de Yok)",
    }

    for ax, anahtar, baslik in [
        (ax1, "yayin_sinifi_etiketli", "Tüm Etiketli Çalışmalar"),
        (ax2, "yayin_sinifi_completed", "Yalnız COMPLETED Çalışmalar"),
    ]:
        gruplar = ["Türkiye\n(has_tr_site=True)", "Dünya\n(Türkiye Hariç)"]
        kodlar = ["TR", "DUNYA"]
        alt = np.zeros(2)
        for c in siniflar_4:
            degerler = np.array([ham[k][anahtar][c]["oran"] for k in kodlar])
            bars = ax.bar(gruplar, degerler, bottom=alt, width=0.52, color=renkler_4[c], label=etiketler_4[c])
            for idx_b, (b_bar, val) in enumerate(zip(bars, degerler)):
                if val >= 5.0:
                    txt_col = "white" if c in {"TAM_BILDIRIM", "TAM_KAYIP"} else "#111111"
                    ax.text(
                        b_bar.get_x() + b_bar.get_width() / 2,
                        alt[idx_b] + val / 2,
                        f"%{val:.1f}",
                        ha="center",
                        va="center",
                        fontsize=9,
                        fontweight="bold",
                        color=txt_col,
                    )
            alt += degerler
        ax.set_title(baslik)
        ax.set_ylim(0, 105)
    ax1.set_ylabel("Pay (%)")
    handles, labels = ax1.get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=2, frameon=True, bbox_to_anchor=(0.5, -0.02))
    fig.suptitle("Türkiye vs Dünya: 4'lü Bildirim ve Yayın Sınıflandırması", fontsize=13, fontweight="bold")
    fig.tight_layout(rect=[0, 0.09, 1, 0.95])
    fig.savefig(GRAFIK_DIZINI / "17_tr_dunya_yayin_siniflari.png")
    plt.close(fig)

    # Grafik 18: Dönem bazında O/E + bootstrap %95 GA
    oe_sira = ["genel", "2008-2015", "2016-2019", "2020-2023"]
    oe_etk = ["Genel\n(2008–2023)", "2008–2015", "2016–2019", "2020–2023"]
    oe_vals = [oe_sonuclar[k]["oe"] for k in oe_sira]
    oe_err_alt = [oe_sonuclar[k]["oe"] - oe_sonuclar[k]["oe_ga_alt"] for k in oe_sira]
    oe_err_ust = [oe_sonuclar[k]["oe_ga_ust"] - oe_sonuclar[k]["oe"] for k in oe_sira]

    fig, ax = plt.subplots(figsize=(8.8, 5.2))
    x = np.arange(len(oe_sira))
    renk_oe = ["#0b3c5d", "#2e86ab", "#d35400", "#c0392b"]
    for i in range(len(oe_sira)):
        ax.errorbar(
            x[i],
            oe_vals[i],
            yerr=[[oe_err_alt[i]], [oe_err_ust[i]]],
            fmt="o",
            color=renk_oe[i],
            ecolor=renk_oe[i],
            elinewidth=2.2,
            capsize=6,
            markersize=8,
        )
        ax.text(
            x[i],
            oe_sonuclar[oe_sira[i]]["oe_ga_ust"] + 0.025,
            f"O/E={oe_vals[i]:.3f}\n[{oe_sonuclar[oe_sira[i]]['oe_ga_alt']:.3f}, {oe_sonuclar[oe_sira[i]]['oe_ga_ust']:.3f}]",
            ha="center",
            va="bottom",
            fontsize=8.5,
            fontweight="bold",
        )
    ax.axhline(1.0, color="#333333", linestyle="--", linewidth=1.3, label="Dünya Beklentisi (O/E = 1,00)")
    ax.set_xticks(x)
    ax.set_xticklabels(oe_etk, fontsize=9.8)
    ymin = min(0.75, min(oe_sonuclar[k]["oe_ga_alt"] for k in oe_sira) - 0.08)
    ymax = max(1.22, max(oe_sonuclar[k]["oe_ga_ust"] for k in oe_sira) + 0.14)
    ax.set_ylim(ymin, ymax)
    ax.set_ylabel("Gözlenen / Beklenen Kaybolma Oranı (O/E)")
    ax.set_title("Dolaylı Standardizasyon: Türkiye Gözlenen / Beklenen Oranı (O/E, %95 GA)", fontsize=11)
    ax.legend(loc="lower right", frameon=True)
    fig.tight_layout()
    fig.savefig(GRAFIK_DIZINI / "18_tr_oe_donem.png")
    plt.close(fig)

    # Grafik 19: Dönem bazında kontrollü Türkiye OR'si (log ölçek, kayboldu & TAM_KAYIP)
    fig, ax = plt.subplots(figsize=(9.5, 5.4))
    x = np.arange(len(donemler_4))
    offset = 0.14

    for seri_ad, veri_dict, dx, renk, marker in [
        ("Kayboldu (Tüm Etiketli)", logit_kayboldu["donem_bazli_or"], -offset, "#1f4e79", "o"),
        ("Tam Kayıp (Yalnız COMPLETED)", logit_tam_kayip["donem_bazli_or"], +offset, "#c0392b", "s"),
    ]:
        ors = [veri_dict[d]["or"] for d in donemler_4]
        e_alt = [veri_dict[d]["or"] - veri_dict[d]["ci_alt"] for d in donemler_4]
        e_ust = [veri_dict[d]["ci_ust"] - veri_dict[d]["or"] for d in donemler_4]
        ax.errorbar(
            x + dx,
            ors,
            yerr=[e_alt, e_ust],
            fmt=marker + "-",
            color=renk,
            ecolor=renk,
            elinewidth=2.0,
            capsize=5,
            markersize=7,
            linewidth=1.5,
            label=seri_ad,
        )
        for i, d in enumerate(donemler_4):
            y_lbl = veri_dict[d]["ci_ust"] * 1.12 if dx < 0 else veri_dict[d]["ci_alt"] * 0.80
            ax.text(
                x[i] + dx,
                y_lbl,
                f"{ors[i]:.2f}",
                ha="center",
                va="bottom" if dx < 0 else "top",
                fontsize=8.5,
                fontweight="bold",
                color=renk,
            )

    ax.axhline(1.0, color="#333333", linestyle="--", linewidth=1.3, label="Etkisizlik (OR = 1,0)")
    ax.set_yscale("log")
    ax.set_ylim(0.32, 5.2)
    ax.set_xticks(x)
    ax.set_xticklabels(
        [
            "2008–2011\n(2008–15 O/E=0,811)",
            "2012–2015\n(2008–15 O/E=0,811)",
            "2016–2019\n(O/E=0,996)",
            "2020–2023\n(O/E=1,015; %97,5 vs %96,1)",
        ],
        fontsize=8.8,
    )
    ax.set_ylabel("Kontrollü Türkiye Odds Oranı (Log Ölçek)\n(Not: OR odds oranıdır, olasılık oranı değildir)")
    ax.set_title("Dönem Bazında Kontrollü Türkiye Odds Oranı ve Standardize O/E Değerleri", fontsize=11)
    ax.legend(loc="upper left", frameon=True)
    fig.text(
        0.5,
        0.01,
        "Tavan etkisi notu: 2020–2023'te beklenen dünya kaybolma oranı %96,1 olduğundan OR=2,89 yalnızca +1,43 yp olasılık farkına (O/E=1,015) karşılık gelir.",
        ha="center",
        fontsize=8.2,
        color="#444444",
    )
    fig.tight_layout(rect=[0, 0.04, 1, 1])
    fig.savefig(GRAFIK_DIZINI / "19_tr_or_donem.png")
    plt.close(fig)

    # Europe PMC özetini varsa ekle (düzeltilmiş gerçek tam kayıp hesabı)
    europepmc_duzeltme = None
    epmc_json = DELTA_KOK / "_adim08b_europepmc.json"
    if epmc_json.exists():
        with epmc_json.open("r", encoding="utf-8") as f:
            ep = json.load(f)
        tr_tk = ham["TR"]["yayin_sinifi_completed"]["TAM_KAYIP"]["oran"] / 100.0
        du_tk = ham["DUNYA"]["yayin_sinifi_completed"]["TAM_KAYIP"]["oran"] / 100.0
        tr_ep = ep["orneklem"]["TR"]["filtreli_bulunan"]["oran_pct"] / 100.0
        du_ep = ep["orneklem"]["DUNYA"]["filtreli_bulunan"]["oran_pct"] / 100.0
        duyarlilik = ep["pilot_derived_20"]["filtreli_duyarlilik_pct"] / 100.0
        # Elle 30 isabet incelemesi: TR 10/15=0.6667, DUNYA 8/15=0.5333, toplam 18/30=0.6000
        kesinlik_tr, kesinlik_du, kesinlik_top = 10 / 15, 8 / 15, 18 / 30
        tr_gercek_yayin = tr_ep * kesinlik_tr / duyarlilik
        du_gercek_yayin = du_ep * kesinlik_du / duyarlilik
        europepmc_duzeltme = {
            "duyarlilik_pilot20": round(duyarlilik, 4),
            "kesinlik_tr_15": round(kesinlik_tr, 4),
            "kesinlik_dunya_15": round(kesinlik_du, 4),
            "kesinlik_toplam_30": round(kesinlik_top, 4),
            "tr_ham_tam_kayip_pct": round(100.0 * tr_tk, 2),
            "tr_epmc_filtreli_pct": ep["orneklem"]["TR"]["filtreli_bulunan"]["oran_pct"],
            "tr_duzeltilmis_yayin_payi_pct": round(100.0 * tr_gercek_yayin, 2),
            "tr_duzeltilmis_tam_kayip_pct": round(100.0 * tr_tk * (1.0 - tr_gercek_yayin), 2),
            "dunya_ham_tam_kayip_pct": round(100.0 * du_tk, 2),
            "dunya_epmc_filtreli_pct": ep["orneklem"]["DUNYA"]["filtreli_bulunan"]["oran_pct"],
            "dunya_duzeltilmis_yayin_payi_pct": round(100.0 * du_gercek_yayin, 2),
            "dunya_duzeltilmis_tam_kayip_pct": round(100.0 * du_tk * (1.0 - du_gercek_yayin), 2),
        }

    gecen = round(time.monotonic() - baslangic, 2)
    cikti = {
        "ham_karsilastirma": ham,
        "dolayli_standardizasyon": oe_sonuclar,
        "logit_kayboldu": logit_kayboldu,
        "logit_tam_kayip_completed": logit_tam_kayip,
        "erken_sonlanma_gizleme": gizleme,
        "europepmc_duzeltme": europepmc_duzeltme,
        "sure_sn": gecen,
    }
    with SONUC_JSON.open("w", encoding="utf-8") as f:
        json.dump(cikti, f, ensure_ascii=False, indent=2)

    print(f"\nAdım 8c Türkiye karşılaştırması tamamlandı ({gecen:.2f} sn) -> {SONUC_JSON}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
