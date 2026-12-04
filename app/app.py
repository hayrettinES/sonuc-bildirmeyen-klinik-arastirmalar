"""
ADIM 10 — Sonuç Bildirmeyen Klinik Araştırmalar · Etkileşimli Streamlit Demosu.

Çalıştırma:
  .venv\\Scripts\\streamlit.exe run app/app.py

Kurallar:
  - Spark oturumu ve S2 GBT PipelineModel YALNIZCA kullanıcı ilk kez "Hesapla"
    düğmesine bastığında açılır (sayfa açılışında Spark başlamaz).
  - Etik kuralı: kurum/sponsor adı, araştırmacı adı ve kurum sıralaması gösterilmez.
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
import streamlit as st

PROJE_KOKU = Path(__file__).resolve().parent.parent
# "app.tahmin_motoru" yazılmaz: Streamlit app/ klasörünü yola eklediği için "app" adı app.py ile çakışır.
UYGULAMA_DIZINI = str(Path(__file__).resolve().parent)
if UYGULAMA_DIZINI not in sys.path:
    sys.path.insert(0, UYGULAMA_DIZINI)

from tahmin_motoru import (
    DEMO_VERI,
    duyarlilik_hesapla,
    olasilik_hesapla,
    spark_ve_model_yukle,
    varsayilan_kayit_olustur,
    varsayilanlari_oku,
)

GRAFIK_DIZINI = PROJE_KOKU / "reports" / "figures"

st.set_page_config(
    page_title="Sonuç Bildirmeyen Klinik Araştırmalar — Proje 049",
    page_icon="🧬",
    layout="wide",
)


@st.cache_data
def ozet_yukle() -> dict[str, Any]:
    with (DEMO_VERI / "ozet_veriler.json").open("r", encoding="utf-8") as f:
        return json.load(f)


@st.cache_data
def varsayilanlar_yukle() -> dict[str, Any]:
    return varsayilanlari_oku()


@st.cache_data
def test_verisi_yukle() -> pd.DataFrame:
    return pd.read_parquet(DEMO_VERI / "test_ozellik.parquet")


@st.cache_data
def csv_yukle(dosya_adi: str) -> pd.DataFrame:
    return pd.read_csv(DEMO_VERI / dosya_adi)


@st.cache_resource
def spark_model_getir():
    """SparkSession (2g) ve models/s2_gbt_pipeline modelini yalnız ilk Hesapla'da yükler."""
    return spark_ve_model_yukle()


def gorsel_goster(dosya_adi: str, baslik: str) -> None:
    yol = GRAFIK_DIZINI / dosya_adi
    if yol.exists():
        st.image(str(yol), caption=baslik, width="stretch")
    else:
        st.info(f"Grafik bulunamadı: {dosya_adi}")


def risk_sinifi_etiketi(p: float, esik: float) -> str:
    if p >= esik:
        return "Yüksek Risk (Kaybolma Eğilimi)"
    if p >= 0.50:
        return "Orta Risk"
    return "Düşük Risk (Bildirme Eğilimi)"


def faz_etiketini_coz(kayit: dict[str, Any]) -> str:
    if float(kayit.get("faz_1") or 0) == 1 and float(kayit.get("faz_2") or 0) == 1:
        return "Faz 1/2"
    if float(kayit.get("faz_2") or 0) == 1 and float(kayit.get("faz_3") or 0) == 1:
        return "Faz 2/3"
    if float(kayit.get("faz_erken1") or 0) == 1:
        return "Erken Faz 1"
    if float(kayit.get("faz_1") or 0) == 1:
        return "Faz 1"
    if float(kayit.get("faz_2") or 0) == 1:
        return "Faz 2"
    if float(kayit.get("faz_3") or 0) == 1:
        return "Faz 3"
    if float(kayit.get("faz_4") or 0) == 1:
        return "Faz 4"
    return "Faz Yok / NA"


def faz_bayraklarini_uygula(kayit: dict[str, Any], faz_secimi: str) -> None:
    for c in ["faz_erken1", "faz_1", "faz_2", "faz_3", "faz_4", "faz_yok"]:
        kayit[c] = 0.0
    esleme = {
        "Erken Faz 1": ["faz_erken1"],
        "Faz 1": ["faz_1"],
        "Faz 1/2": ["faz_1", "faz_2"],
        "Faz 2": ["faz_2"],
        "Faz 2/3": ["faz_2", "faz_3"],
        "Faz 3": ["faz_3"],
        "Faz 4": ["faz_4"],
        "Faz Yok / NA": ["faz_yok"],
    }
    for c in esleme.get(faz_secimi, ["faz_yok"]):
        kayit[c] = 1.0


# ------------------------------------------------------------------
# SAYFA A: GENEL BAKIŞ
# ------------------------------------------------------------------
def sayfa_genel_bakis(ozet: dict[str, Any]) -> None:
    st.title("Sonuç Bildirmeyen Klinik Araştırmalar")
    st.caption("ClinicalTrials.gov API v2 · PySpark + Delta Lake + MLlib + PubMedBERT (Dönem Projesi 049)")

    s = ozet["ana_sayilar"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Ham Çalışma (API v2)", f"{s['toplam_ham_calisma']:,}".replace(",", "."))
    c2.metric("Olgun Girişimsel Evren", f"{s['olgun_evren']:,}".replace(",", "."))
    c3.metric("Ana Model (Etiketli)", f"{s['etiketli_calisma']:,}".replace(",", "."))
    c4.metric("En İyi Sızıntısız ROC-AUC", f"{s['s2_gbt_test_roc']:.4f}")

    st.markdown(
        """
        ### Hedef Değişken ve Olgunluk Tanımı
        - **`kayboldu = 1` (%76,9):** `TERMINATED`, `WITHDRAWN`, `SUSPENDED` (erken sonlanma) **veya** `COMPLETED` olup ClinicalTrials.gov'a yapısal sonuç (`hasResults = false`) girmeyen çalışmalar.
        - **`kayboldu = 0` (%23,1):** `COMPLETED` ve `hasResults = true` (sonuç bildirildi).
        - **Olgunluk filtresi:** Yalnız `INTERVENTIONAL` çalışmalar; `2008-01-01 ≤ kayıt ≤ 2023-11-27` ve `birincil tamamlanma ≤ 2023-11-27` (sağ sansür önlemi olarak en az 3 yıl bekleme süresi). `UNKNOWN` (`45.270` çalışma) ana modelde dışarıda bırakılmış, duyarlılık analizinde ayrıca sınanmıştır.
        """
    )

    col_sol, col_sag = st.columns([1.2, 1.0])
    with col_sol:
        gorsel_goster("01_kayit_yili_kayboldu.png", "Kayıt Yılına Göre Kaybolma Oranı: Dünya vs Türkiye (%95 Wilson GA)")
    with col_sag:
        st.subheader("Bölge × Üçlü Etiket Dağılımı")
        et_df = csv_yukle("etiket_dagilimi.csv")
        st.dataframe(et_df, width="stretch", hide_index=True)

        st.subheader("Kayıt Yılı Trend Özeti (Son Yıllar)")
        yil_df = csv_yukle("yil_trendi.csv")
        st.dataframe(yil_df.tail(10), width="stretch", hide_index=True)


# ------------------------------------------------------------------
# SAYFA B: RİSK TAHMİNİ (ANA DEMO)
# ------------------------------------------------------------------
def sayfa_risk_tahmini(ozet: dict[str, Any]) -> None:
    st.title("Kayıt Anı Risk Tahmini (S2 GBT · Spark MLlib)")
    st.warning(
        "Bu bir risk tahminidir, çalışma veya kurum hakkında yargı değildir; "
        "ABD dışı ve OTHER_GOV çalışmalarında yanlış pozitif oranı yüksektir."
    )

    esik = float(ozet["ana_sayilar"]["s2_gbt_esik"])
    varsayilanlar = varsayilanlar_yukle()
    test_df = test_verisi_yukle()

    mod = st.radio(
        "Çalışma Modu",
        ["Test Setinden NCT Seç (2019–2023, N=56.306)", "Yeni Kayıt (Varsayılanlarla)"],
        horizontal=True,
        key="risk_mod",
    )

    secili_satir: dict[str, Any] | None = None
    kayitli_p: float | None = None

    if mod.startswith("Test Setinden"):
        f_col1, f_col2 = st.columns([1, 2])
        with f_col1:
            alt_filtre = st.selectbox(
                "Hızlı Filtre",
                ["Tümü", "Türkiye Merkezli (has_tr_site=True)", "Sonuç Bildirildi (etiket=0)", "Kayboldu (etiket=1)"],
                key="nct_filtre",
            )
        alt_df = test_df
        if alt_filtre.startswith("Türkiye"):
            alt_df = test_df[test_df["has_tr_site"] == True]
        elif alt_filtre.startswith("Sonuç Bildirildi"):
            alt_df = test_df[test_df["etiket"] == 0]
        elif alt_filtre.startswith("Kayboldu"):
            alt_df = test_df[test_df["etiket"] == 1]

        with f_col2:
            elle_nct = st.text_input("Doğrudan NCT Kimliği Ara (ör. NCT03800004)", value="", key="elle_nct").strip().upper()

        if elle_nct and elle_nct in set(test_df["nctId"]):
            secilen_nct = elle_nct
        else:
            if elle_nct:
                st.info(f"`{elle_nct}` test setinde (2019–2023, etiketli) bulunamadı; listeden seçebilirsiniz.")
            ornek_nctler = alt_df["nctId"].head(300).tolist()
            secilen_nct = st.selectbox("Test Setinden Çalışma Seç (NCT ID)", ornek_nctler, key="secilen_nct")

        sat = test_df[test_df["nctId"] == secilen_nct].iloc[0]
        secili_satir = sat.to_dict()
        kayitli_p = float(sat["p_mllib_s2"]) if pd.notna(sat["p_mllib_s2"]) else None

        uclu_ad = {0: "Bildirildi (0)", 1: "Erken Sonlanma (1)", 2: "Sonuçsuz Tamamlanma (2)"}.get(
            int(sat["etiket_uclu"]), str(sat["etiket_uclu"])
        )
        st.markdown(f"**Çalışma Başlığı:** {sat['briefTitle']}")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Kayıtlı S2 GBT Olasılığı", f"%{100.0 * kayitli_p:.2f}" if kayitli_p is not None else "—")
        m2.metric("Gerçek Sonuç", uclu_ad)
        m3.metric("Karar Eşiği (τ)", f"%{100.0 * esik:.0f}")
        m4.metric("Risk Düzeyi", risk_sinifi_etiketi(kayitli_p, esik) if kayitli_p is not None else "—")
        if "p_fuzyon" in sat and pd.notna(sat["p_fuzyon"]):
            st.caption(
                f"Adım 9 karşılaştırması (yalnız eğitim dönemi): GBT(eg)=%{100*float(sat['p_gbt_eg']):.1f} · "
                f"PubMedBERT=%{100*float(sat['p_metin']):.1f} · GBT+PubMedBERT Füzyon=%{100*float(sat['p_fuzyon']):.1f}"
            )
        temel_kayit = dict(secili_satir)
    else:
        st.info("Yeni kayıt modu: seçilmemiş tüm alanlar eğitim seti medyan/mod değerleriyle doldurulur.")
        temel_kayit = varsayilan_kayit_olustur(varsayilanlar)

    st.subheader('"Ne Olurdu?" Senaryo Düzenleme')
    st.caption(
        "Not: Merkez/ülke sayıları (`sz_n_locations`, `sz_n_countries`) kayıt sonrasında güncellendiği ve sızıntı ürettiği için "
        "S2 güvenli modelinde yer almaz; bunun yerine kayıt anında bilinen işbirlikçi/kol/sonlanım sayıları ve ülke bayrakları kullanılır."
    )

    kat_v = varsayilanlar["kategorik"]
    faz_secenekleri = ["Erken Faz 1", "Faz 1", "Faz 1/2", "Faz 2", "Faz 2/3", "Faz 3", "Faz 4", "Faz Yok / NA"]
    mevcut_faz = faz_etiketini_coz(temel_kayit)

    c1, c2, c3 = st.columns(3)
    with c1:
        yeni_faz = st.selectbox("Çalışma Fazı", faz_secenekleri, index=faz_secenekleri.index(mevcut_faz), key="w_faz")
        sp_opts = kat_v["lead_sponsor_class"]["izinli_degerler"]
        sp_cur = str(temel_kayit.get("lead_sponsor_class") or "OTHER")
        yeni_sponsor = st.selectbox(
            "Sponsor Sınıfı", sp_opts, index=sp_opts.index(sp_cur) if sp_cur in sp_opts else 0, key="w_sponsor"
        )
        al_opts = kat_v["allocation"]["izinli_degerler"]
        al_cur = str(temel_kayit.get("allocation") or "BILINMIYOR")
        yeni_alloc = st.selectbox(
            "Randomizasyon (Allocation)", al_opts, index=al_opts.index(al_cur) if al_cur in al_opts else 0, key="w_alloc"
        )
        mk_opts = kat_v["masking"]["izinli_degerler"]
        mk_cur = str(temel_kayit.get("masking") or "BILINMIYOR")
        yeni_mask = st.selectbox(
            "Maskeleme (Masking)", mk_opts, index=mk_opts.index(mk_cur) if mk_cur in mk_opts else 0, key="w_mask"
        )
        pp_opts = kat_v["primaryPurpose"]["izinli_degerler"]
        pp_cur = str(temel_kayit.get("primaryPurpose") or "BILINMIYOR")
        yeni_purpose = st.selectbox(
            "Birincil Amaç", pp_opts, index=pp_opts.index(pp_cur) if pp_cur in pp_opts else 0, key="w_purpose"
        )

    with c2:
        yeni_us = st.checkbox("ABD Merkezi Var (has_us_site)", value=bool(float(temel_kayit.get("has_us_site_d") or 0) == 1), key="w_us")
        yeni_tr = st.checkbox("Türkiye Merkezi Var (has_tr_site)", value=bool(float(temel_kayit.get("has_tr_site_d") or 0) == 1), key="w_tr")
        yeni_tr_tek = st.checkbox("Yalnız Türkiye Tek Ülke (tr_tek_ulke)", value=bool(float(temel_kayit.get("tr_tek_ulke_d") or 0) == 1), key="w_tr_tek")
        yeni_geriye = st.checkbox("Geriye Dönük Kayıt (kayıt > başlangıç)", value=bool(float(temel_kayit.get("geriye_donuk_kayit") or 0) == 1), key="w_geriye")
        dmc_opts = kat_v["oversight_has_dmc"]["izinli_degerler"]
        dmc_cur = str(temel_kayit.get("oversight_has_dmc") or "BILINMIYOR")
        yeni_dmc = st.selectbox("Veri İzleme Kurulu (DMC)", dmc_opts, index=dmc_opts.index(dmc_cur) if dmc_cur in dmc_opts else 0, key="w_dmc")
        fd_opts = kat_v["is_fda_regulated_drug"]["izinli_degerler"]
        fd_cur = str(temel_kayit.get("is_fda_regulated_drug") or "BILINMIYOR")
        yeni_fda_drug = st.selectbox("FDA İlaç Düzenlemesi", fd_opts, index=fd_opts.index(fd_cur) if fd_cur in fd_opts else 0, key="w_fdad")
        fv_opts = kat_v["is_fda_regulated_device"]["izinli_degerler"]
        fv_cur = str(temel_kayit.get("is_fda_regulated_device") or "BILINMIYOR")
        yeni_fda_dev = st.selectbox("FDA Cihaz Düzenlemesi", fv_opts, index=fv_opts.index(fv_cur) if fv_cur in fv_opts else 0, key="w_fdav")

    with c3:
        yeni_yil = st.slider("Kayıt Yılı", 2008, 2023, int(temel_kayit.get("kayit_yili") or 2020), key="w_yil")
        yeni_collab = st.number_input("İşbirlikçi Sayısı (n_collaborators)", min_value=0, max_value=100, value=int(temel_kayit.get("n_collaborators") or 0), key="w_collab")
        yeni_prim_out = st.number_input("Birincil Sonlanım Sayısı", min_value=0, max_value=50, value=int(temel_kayit.get("n_primary_outcomes") or 1), key="w_pout")
        yeni_sec_out = st.number_input("İkincil Sonlanım Sayısı", min_value=0, max_value=100, value=int(temel_kayit.get("n_secondary_outcomes") or 0), key="w_sout")
        yeni_sp_yok = st.checkbox("Sponsorun Önceki Geçmişi Yok", value=bool(float(temel_kayit.get("sponsor_gecmis_yok") or 0) == 1), key="w_spyok")
        yeni_sp_cal = st.number_input("Sponsor Önceki Çalışma Sayısı", min_value=0, max_value=5000, value=int(temel_kayit.get("sponsor_onceki_calisma") or 0), key="w_spcal")
        sbo_ham = temel_kayit.get("sponsor_onceki_bildirme_orani")
        sbo_val = 0.0 if (sbo_ham is None or (isinstance(sbo_ham, float) and np.isnan(sbo_ham))) else float(sbo_ham)
        yeni_sp_oran = st.slider("Sponsor Önceki Bildirme Oranı", 0.0, 1.0, float(np.clip(sbo_val, 0.0, 1.0)), step=0.05, key="w_sporan")

    if st.button("Hesapla (Spark S2 GBT)", type="primary", key="hesapla_btn"):
        duzenli = dict(temel_kayit)
        faz_bayraklarini_uygula(duzenli, yeni_faz)
        duzenli.update(
            {
                "lead_sponsor_class": yeni_sponsor,
                "allocation": yeni_alloc,
                "masking": yeni_mask,
                "primaryPurpose": yeni_purpose,
                "has_us_site_d": 1.0 if yeni_us else 0.0,
                "has_tr_site_d": 1.0 if yeni_tr else 0.0,
                "tr_tek_ulke_d": 1.0 if yeni_tr_tek else 0.0,
                "geriye_donuk_kayit": 1.0 if yeni_geriye else 0.0,
                "oversight_has_dmc": yeni_dmc,
                "is_fda_regulated_drug": yeni_fda_drug,
                "is_fda_regulated_device": yeni_fda_dev,
                "kayit_yili": float(yeni_yil),
                "n_collaborators": float(yeni_collab),
                "n_primary_outcomes": float(yeni_prim_out),
                "n_secondary_outcomes": float(yeni_sec_out),
                "sponsor_gecmis_yok": 1.0 if yeni_sp_yok else 0.0,
                "sponsor_onceki_calisma": 0.0 if yeni_sp_yok else float(yeni_sp_cal),
                "sponsor_onceki_bildirme_orani": None if yeni_sp_yok else float(yeni_sp_oran),
            }
        )

        t0 = time.monotonic()
        with st.spinner("Spark S2 GBT modeli çalışıyor (ilk çağrıda oturum açılır)..."):
            spark, model = spark_model_getir()
            p_yeni = olasilik_hesapla(spark, model, [duzenli], varsayilanlar)[0]
            duy_df = duyarlilik_hesapla(spark, model, duzenli, varsayilanlar, p_yeni)
        sure = time.monotonic() - t0

        r1, r2, r3 = st.columns(3)
        delta_str = f"{100.0 * (p_yeni - kayitli_p):+.2f} yp" if kayitli_p is not None else None
        r1.metric("Hesaplanan Kaybolma Olasılığı", f"%{100.0 * p_yeni:.2f}", delta=delta_str)
        r2.metric("Karar Sınıfı (τ = %80)", risk_sinifi_etiketi(p_yeni, esik))
        r3.metric("Hesaplama Süresi", f"{sure:.2f} sn")

        st.subheader("Tek Değişken Duyarlılık Analizi (Bu Çalışma İçin)")
        fig, ax = plt.subplots(figsize=(9.5, 4.4))
        renkler = ["#c0392b" if v > 0 else "#1f4e79" for v in duy_df["Etki (yp)"]]
        ax.barh(duy_df["Degisiklik"], duy_df["Etki (yp)"], color=renkler, height=0.62)
        ax.axvline(0.0, color="#333333", linewidth=1.0)
        for i, v in enumerate(duy_df["Etki (yp)"]):
            ax.text(v + (0.35 if v >= 0 else -0.35), i, f"{v:+.2f} yp", va="center", ha="left" if v >= 0 else "right", fontsize=8.5)
        lim = max(5.0, float(duy_df["Etki (yp)"].abs().max()) * 1.28)
        ax.set_xlim(-lim, lim)
        ax.set_xlabel("Kaybolma Olasılığındaki Değişim (Yüzde Puan)")
        ax.set_title("Her Alanın Tek Başına Değiştirilmesinin Olasılığa Etkisi")
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        fig.tight_layout()
        st.pyplot(fig)
        plt.close(fig)


# ------------------------------------------------------------------
# SAYFA C: ENDÜSTRİ İDDİASI
# ------------------------------------------------------------------
def sayfa_endustri(ozet: dict[str, Any]) -> None:
    st.title('Çürütme Denemesi: "Endüstri Destekli Çalışmalar Sonucu Daha Çok Saklar"')
    a7 = ozet["adim07"]

    st.success(
        "**Sonuç:** ClinicalTrials.gov kayıt sisteminde sonuç bildirme açısından bu iddia **ÇÜRÜTÜLDÜ**. "
        f"Faz, hastalık alanı, kayıt dönemi, ABD merkezi ve FDA düzenlemesi kontrol edildiğinde bile (M4) "
        f"endüstri çalışmaları anlamlı biçimde daha az kaybolmaktadır (OR = {a7['modeller']['M4']['or']:.3f}, "
        f"%95 GA [{a7['modeller']['M4']['ci_alt']:.3f}; {a7['modeller']['M4']['ci_ust']:.3f}])."
    )

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Ham: INDUSTRY Kayboldu", f"%{a7['ham_oranlar']['INDUSTRY']['kayboldu']['oran']:.2f}")
    k2.metric("Ham: OTHER (Akademi)", f"%{a7['ham_oranlar']['OTHER']['kayboldu']['oran']:.2f}")
    k3.metric("Mantel–Haenszel OR (116 tabaka)", f"{a7['tabakali_analiz']['mh_or']:.3f}")
    k4.metric("M5: ABD İçi / ABD Dışı OR", f"{a7['m5_etkilesim']['abd_ici']['or']:.2f} / {a7['m5_etkilesim']['abd_disi']['or']:.2f}")

    st.subheader("Artan Kontrol Setli Lojistik Regresyon (M0–M5)")
    m_satirlar = []
    for ad in ["M0", "M1", "M2", "M3", "M4", "M5"]:
        m = a7["modeller"][ad]
        m_satirlar.append(
            {
                "Model": ad,
                "N": m["n"],
                "Industry OR": m["or"],
                "%95 GA": f"[{m['ci_alt']:.4f}; {m['ci_ust']:.4f}]",
                "Pseudo-R²": m["pseudo_r2"],
                "Karar": m["karar"],
            }
        )
    st.dataframe(pd.DataFrame(m_satirlar), width="stretch", hide_index=True)

    col1, col2 = st.columns(2)
    with col1:
        gorsel_goster("15_curutme_forest.png", "M0–M5, Duyarlılık Tanımları ve Türkiye İçin Industry OR Forest Grafiği")
    with col2:
        gorsel_goster("16_tabaka_farki.png", "Faz × Hastalık Alanı Tabakalarında INDUSTRY − OTHER Farkı (Yüzde Puan)")

    st.info(
        "**Kapsam uyarısı:** `hasResults` yalnızca ClinicalTrials.gov'a sonuç girişini ölçer; "
        "endüstrinin olumsuz sonuçları dergide yayımlamama (yayın yanlılığı) davranışını bu veri ölçemez."
    )


# ------------------------------------------------------------------
# SAYFA D: TÜRKİYE
# ------------------------------------------------------------------
def sayfa_turkiye(ozet: dict[str, Any]) -> None:
    st.title("Türkiye Köprüsü: Türkiye'de Oran Gerçekten Farklı mı?")
    a8 = ozet["adim08"]
    oe = a8["dolayli_standardizasyon"]
    ep = a8.get("europepmc_duzeltme") or {}

    st.markdown(
        "**Kısa yanıt:** Ham fark (`%83,70` vs `%76,65`) genel olarak **bileşimden** kaynaklanmaktadır (`O/E = 0,986`, kontrollü `OR = 1,06`, `p = 0,19`). "
        "2016 öncesi Türkiye aynı özellikli dünya çalışmalarından daha iyi performans göstermiş (`O/E = 0,811`), "
        "2020 sonrası ise **olasılık ölçeğinde dünyayla neredeyse aynı (`%97,5` vs `%96,1`, `O/E = 1,015`)**, "
        "tavan etkisi nedeniyle **odds ölçeğinde yüksek (`OR = 2,89`)** konuma gelmiştir."
    )

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Genel O/E (2008–2023)", f"{oe['genel']['oe']:.3f}")
    c2.metric("2008–2015 O/E", f"{oe['2008-2015']['oe']:.3f}")
    c3.metric("2020–2023 O/E", f"{oe['2020-2023']['oe']:.3f}")
    c4.metric(
        "Gerçek Tam Kayıp (Europe PMC)",
        f"TR %{ep.get('tr_duzeltilmis_tam_kayip_pct', 52.43):.1f} / D %{ep.get('dunya_duzeltilmis_tam_kayip_pct', 38.48):.1f}",
    )

    st.info(
        "**Odds Oranı ve Tavan Etkisi:** 2020–2023'te beklenen dünya kaybolma oranı zaten `%96,1` (tavana yakın) olduğundan, "
        "`OR = 2,89` bir olasılık oranı değil odds oranıdır ve olasılık ölçeğinde yalnızca `+1,43` yüzde puanlık (`O/E = 1,015`) farka karşılık gelir."
    )

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Dönem Bazında Dolaylı Standardizasyon (O/E)")
        oe_df = pd.DataFrame(
            [
                {
                    "Dönem": k,
                    "Türkiye N": v["n"],
                    "Gözlenen (%)": v["gozlenen_oran_pct"],
                    "Beklenen (%)": v["beklenen_oran_pct"],
                    "O/E": v["oe"],
                    "%95 Bootstrap GA": f"[{v['oe_ga_alt']:.3f}; {v['oe_ga_ust']:.3f}]",
                }
                for k, v in oe.items()
            ]
        )
        st.dataframe(oe_df, width="stretch", hide_index=True)

    with col_b:
        st.subheader("TİTCK Başvuruları vs ClinicalTrials.gov Türkiye (2019–2025)")
        titck_df = pd.DataFrame(a8["titck_karsilastirma"]).rename(
            columns={
                "yil": "Yıl",
                "titck_toplam_basvuru": "TİTCK Toplam İlk Başvuru",
                "titck_girisimsel": "TİTCK Girişimsel",
                "titck_faz3": "TİTCK Faz III",
                "ctgov_toplam": "CT.gov TR Toplam",
                "ctgov_yalniz_tr": "CT.gov Yalnız TR",
                "ctgov_cok_uluslu": "CT.gov Çok Uluslu",
            }
        )
        st.dataframe(titck_df, width="stretch", hide_index=True)

    g1, g2, g3 = st.columns(3)
    with g1:
        gorsel_goster("17_tr_dunya_yayin_siniflari.png", "4'lü Bildirim ve Yayın Sınıflandırması")
    with g2:
        gorsel_goster("18_tr_oe_donem.png", "Dönem Bazında O/E Oranları")
    with g3:
        gorsel_goster("19_tr_or_donem.png", "Dönem Bazında Kontrollü Türkiye OR ve O/E")


# ------------------------------------------------------------------
# SAYFA E: MODEL VE METİN
# ------------------------------------------------------------------
def sayfa_model_ve_metin(ozet: dict[str, Any]) -> None:
    st.title("Spark MLlib, Sızıntı Ablasyonu ve PubMedBERT Metin Füzyonu")
    a6 = ozet["adim06"]
    a9 = ozet["adim09"]

    st.subheader("1. Özellik Seti ve Sızıntı Ablasyonu (S1–S4 En İyi Modeller, Test N=56.306)")
    s_sat = []
    for s_ad in ["S1", "S2", "S3", "S4"]:
        m = a6["set_en_iyileri"][s_ad]
        s_sat.append(
            {
                "Özellik Seti": s_ad,
                "En İyi Model": m["model"],
                "Doğrulama ROC-AUC": m["dogrulama_roc_auc"],
                "Test ROC-AUC": m["roc_auc"],
                "PR-AUC (bildirildi)": m["pr_auc_bildirildi"],
                "Dengeli Doğruluk": m["dengeli_dogruluk"],
                "Brier": m["brier"],
            }
        )
    st.dataframe(pd.DataFrame(s_sat), width="stretch", hide_index=True)
    st.caption(
        "Sızıntı tuzağı: S2 (güvenli + sponsor geçmişi) ROC-AUC 0,8812 verirken kayıt sonrası güncellenen `sz_*` alanları "
        "eklendiğinde (S3) skor yapay olarak 0,9173'e sıçrar; yalnız `sz_*` (S4) tek başına 0,7398 üretir."
    )

    col1, col2 = st.columns(2)
    with col1:
        gorsel_goster("12_sizinti_ablasyonu.png", "S1–S4 Özellik Seti ve Sızıntı Ablasyonu")
    with col2:
        gorsel_goster("20_metin_ablasyonu.png", "Yapısal (GBT), Metin (TF-IDF / PubMedBERT) ve Füzyon Ablasyonu")

    st.subheader("2. Metin ve Geç Füzyon Ablasyonu (Adım 9, Test N=56.306)")
    st.dataframe(pd.DataFrame(a9["ablasyon_tablosu"]), width="stretch", hide_index=True)

    c_onem, c_adalet = st.columns(2)
    with c_onem:
        st.subheader("3. S2 GBT Özellik Önemi (Ana Sütunda Toplanmış İlk 20)")
        onem_df = csv_yukle("gbt_onem_ilk20.csv")
        st.bar_chart(onem_df.set_index("ozellik")["toplam_onem"])
        st.dataframe(onem_df, width="stretch", hide_index=True)

    with c_adalet:
        st.subheader("4. Alt Grup Adalet Denetimi (S2 GBT, τ = 0,80)")
        ag_df = pd.DataFrame(a6["alt_grup_performans"]).rename(
            columns={
                "boyut": "Boyut",
                "grup": "Alt Grup",
                "n": "N",
                "gercek_kayboldu_orani": "Gerçek Kayboldu (%)",
                "roc_auc": "ROC-AUC",
                "pr_auc_bildirildi": "PR-AUC (bild.)",
                "fpr": "Yanlış Pozitif Oranı (FPR)",
            }
        )
        st.dataframe(ag_df, width="stretch", hide_index=True)


# ------------------------------------------------------------------
# SAYFA F: ETİK VE SINIRLILIKLAR
# ------------------------------------------------------------------
def sayfa_etik(ozet: dict[str, Any]) -> None:
    st.title("Etik İlkeler, Adalet Denetimi ve Sınırlılıklar")

    st.markdown(
        """
        ### 1. İsim Gizleme ve Kurum Sıralamama Kararı
        - Ham verideki kişi adları (`overallOfficials`, `centralContacts`, `investigatorFullName`) Silver katmanından itibaren **tamamen dışlanmıştır**.
        - Türkiye kurum eşleştirme analizi (Adım 5) ve bu demo, **bireysel kurum veya sponsor adlarını kaybetme oranına göre sıralamaz**; bulgular yalnızca **kurum türü** (üniversite hastanesi, eğitim araştırma hastanesi, endüstri vb.) düzeyinde raporlanır.

        ### 2. Model Adaleti ve Yanlış Pozitif Eşitsizliği
        - Tek bir küresel eşik (`τ = 0,80`) kullanıldığında, gerçekte sonuç bildirecek çalışmaların yanlışlıkla "kaybolur" diye damgalanma oranı (FPR) alt gruplar arasında keskin biçimde açılmaktadır:
          - **ABD merkezli:** `FPR = 0,102` vs **ABD dışı:** `FPR = 0,469` (`4,6×` yüksek).
          - **`OTHER_GOV` (kamu):** `FPR = 0,941` (`ROC-AUC = 0,645`).
        - Bu nedenle model yaptırım, fon kesme veya kurum puanlama için değil, yalnızca **erken hatırlatma ve idari destek önceliklendirmesi** için kullanılmalıdır.

        ### 3. Sürdürülebilir Kalkınma Amaçları (SDG) Bağlantısı
        - **SDG 3.b (Sağlık Ar-Ge ve İlaç/Aşı Erişimi):** Sonuçları bildirilmeyen klinik araştırmalar, kanıta dayalı tıp kararlarını bozar ve tekrarlanan gereksiz çalışmalara yol açar.
        - **SDG 9.5 (Bilimsel Araştırmayı Güçlendirme):** Kayıt şeffaflığının ve sonuç bildirme altyapısının izlenmesi, özellikle yükselen araştırma ekosistemlerinde (Türkiye dahil) araştırma israfını azaltır.

        ### 4. Temel Sınırlılıklar
        - **Kayıt sistemi vs dergi yayını:** `hasResults` yalnızca ClinicalTrials.gov'a yapısal sonuç girişini ölçer; dergideki yayın yanlılığını (olumsuz sonuçları yayımlamama) ölçmez.
        - **Europe PMC kapsamı:** Europe PMC uluslararası İngilizce dergileri güçlü biçimde kapsarken ulusal Türkçe dergileri (TR Dizin) OpenAlex'e göre daha az kapsar.
        - **PubMedBERT örneklemi ve kesme:** GPU zaman bütçesi nedeniyle PubMedBERT `40.000` eğitim örneklemi, `max_length = 384` token ve tek tohum (`seed = 42`) ile eğitilmiştir.
        - **Yasal yükümlülük farkı:** ClinicalTrials.gov sonuç girişi yasal olarak esasen ABD FDAAA kapsamındaki çalışmalar için zorunludur; ABD dışı akademik çalışmaların kayıt sistemine sonuç girmemesi doğrudan "bilimsel suistimal" olarak yorumlanamaz.
        """
    )
    gorsel_goster("14_alt_grup_performans.png", "Alt Grup Bazında Test ROC-AUC ve Yanlış Pozitif Oranı (FPR)")


def main() -> None:
    ozet = ozet_yukle()
    st.sidebar.title("Proje 049 · Gezinti")
    sayfa = st.sidebar.radio(
        "Sayfa Seçiniz",
        [
            "Genel Bakış",
            "Risk Tahmini",
            "Endüstri İddiası",
            "Türkiye",
            "Model ve Metin",
            "Etik ve Sınırlılıklar",
        ],
        key="sayfa_secimi",
    )
    st.sidebar.markdown("---")
    st.sidebar.caption("Veri: ClinicalTrials.gov API v2 (2026-11-27)\nModel: S2 GBT (Spark MLlib)")

    if sayfa == "Genel Bakış":
        sayfa_genel_bakis(ozet)
    elif sayfa == "Risk Tahmini":
        sayfa_risk_tahmini(ozet)
    elif sayfa == "Endüstri İddiası":
        sayfa_endustri(ozet)
    elif sayfa == "Türkiye":
        sayfa_turkiye(ozet)
    elif sayfa == "Model ve Metin":
        sayfa_model_ve_metin(ozet)
    else:
        sayfa_etik(ozet)


if __name__ == "__main__":
    main()
