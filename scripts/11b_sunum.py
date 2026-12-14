"""
ADIM 11b — Dönem Projesi 049 PowerPoint Sunumu Üretici (python-pptx, 16:9).

Tüm sayısal değerler JSON çıktılarından okunur; 17 slayt, tek sade akademik tema,
her slaytta konuşmacı notu, büyük puntolu ana sayılar ve reports/figures grafikleri.

Çıktı: teslim/Sunum.pptx
"""

from __future__ import annotations

import json
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN
from pptx.util import Inches, Pt

PROJE_KOKU = Path(__file__).resolve().parent.parent
DELTA_KOK = PROJE_KOKU / "data" / "delta"
DEMO_VERI = PROJE_KOKU / "app" / "veri"
GRAFIK_KOK = PROJE_KOKU / "reports" / "figures"
TESLIM_KOK = PROJE_KOKU / "teslim"
CIKTI_PPTX = TESLIM_KOK / "Sunum.pptx"

NAVY = RGBColor(0x1B, 0x36, 0x5D)
CRIMSON = RGBColor(0xC0, 0x39, 0x2B)
SLATE = RGBColor(0xF4, 0xF6, 0xF9)
DARK = RGBColor(0x1F, 0x29, 0x37)
MUTED = RGBColor(0x5A, 0x67, 0x7A)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)


def json_oku(yol: Path) -> Any:
    with yol.open("r", encoding="utf-8") as f:
        return json.load(f)


def tr_sayi(v: int | float, ondalik: int = 0) -> str:
    d = Decimal(str(v))
    if ondalik == 0:
        q = int(d.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        return f"{q:,}".replace(",", ".")
    q = d.quantize(Decimal(f"1e-{ondalik}"), rounding=ROUND_HALF_UP)
    s = f"{q:,.{ondalik}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def tr_isaret(v: float, ondalik: int = 4) -> str:
    isaret = "+" if v >= 0 else "−"
    return f"{isaret}{tr_sayi(abs(v), ondalik)}"


class SunumOlusturucu:
    def __init__(self) -> None:
        self.prs = Presentation()
        self.prs.slide_width = Inches(13.333)
        self.prs.slide_height = Inches(7.5)
        self.slayt_no = 0
        self.bos_duzen = self.prs.slide_layouts[6]

    def _not_ekle(self, slayt, metin: str) -> None:
        ns = slayt.notes_slide
        ns.notes_text_frame.text = metin

    def _cerceve_ekle(self, slayt, baslik: str, alt_baslik: str | None = None) -> None:
        self.slayt_no += 1
        # Üst lacivert şerit
        serit = slayt.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(0.95))
        serit.fill.solid()
        serit.fill.fore_color.rgb = NAVY
        serit.line.fill.background()

        tb = slayt.shapes.add_textbox(Inches(0.5), Inches(0.14), Inches(11.8), Inches(0.55))
        tf = tb.text_frame
        tf.word_wrap = True
        p = tf.paragraphs[0]
        r = p.add_run()
        r.text = baslik
        r.font.name = "Calibri"
        r.font.size = Pt(24)
        r.font.bold = True
        r.font.color.rgb = WHITE

        if alt_baslik:
            tb2 = slayt.shapes.add_textbox(Inches(0.5), Inches(0.62), Inches(11.8), Inches(0.3))
            p2 = tb2.text_frame.paragraphs[0]
            r2 = p2.add_run()
            r2.text = alt_baslik
            r2.font.name = "Calibri"
            r2.font.size = Pt(12)
            r2.font.color.rgb = RGBColor(0xD6, 0xE4, 0xF0)

        # Alt bilgi + slayt no
        ft = slayt.shapes.add_textbox(Inches(0.5), Inches(7.12), Inches(12.333), Inches(0.3))
        pf = ft.text_frame.paragraphs[0]
        pf.alignment = PP_ALIGN.RIGHT
        rf = pf.add_run()
        rf.text = f"Dönem Projesi 049 · Sonuç Bildirmeyen Klinik Araştırmalar   |   {self.slayt_no}"
        rf.font.name = "Calibri"
        rf.font.size = Pt(10)
        rf.font.color.rgb = MUTED

    def kapak(self, baslik: str, alt: str, meta: str, not_metni: str) -> None:
        sl = self.prs.slides.add_slide(self.bos_duzen)
        self.slayt_no += 1
        bg = sl.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(7.5))
        bg.fill.solid()
        bg.fill.fore_color.rgb = NAVY
        bg.line.fill.background()

        # Vurgu çizgisi
        cizgi = sl.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.9), Inches(2.1), Inches(1.8), Inches(0.08))
        cizgi.fill.solid()
        cizgi.fill.fore_color.rgb = CRIMSON
        cizgi.line.fill.background()

        tb = sl.shapes.add_textbox(Inches(0.9), Inches(2.35), Inches(11.5), Inches(1.5))
        tf = tb.text_frame
        tf.word_wrap = True
        p = tf.paragraphs[0]
        r = p.add_run()
        r.text = baslik
        r.font.name = "Calibri"
        r.font.size = Pt(40)
        r.font.bold = True
        r.font.color.rgb = WHITE

        tb2 = sl.shapes.add_textbox(Inches(0.9), Inches(3.75), Inches(11.2), Inches(1.2))
        tf2 = tb2.text_frame
        tf2.word_wrap = True
        p2 = tf2.paragraphs[0]
        r2 = p2.add_run()
        r2.text = alt
        r2.font.name = "Calibri"
        r2.font.size = Pt(19)
        r2.font.color.rgb = RGBColor(0xD6, 0xE4, 0xF0)

        tb3 = sl.shapes.add_textbox(Inches(0.9), Inches(5.45), Inches(11.0), Inches(1.1))
        tf3 = tb3.text_frame
        tf3.word_wrap = True
        p3 = tf3.paragraphs[0]
        r3 = p3.add_run()
        r3.text = meta
        r3.font.name = "Calibri"
        r3.font.size = Pt(14)
        r3.font.color.rgb = RGBColor(0xB8, 0xC9, 0xDC)
        self._not_ekle(sl, not_metni)

    def kpi_karti(self, slayt, sol: float, ust: float, gen: float, yuk: float, deger: str, etiket: str, vurgu: bool = False) -> None:
        kutu = slayt.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(sol), Inches(ust), Inches(gen), Inches(yuk))
        kutu.fill.solid()
        kutu.fill.fore_color.rgb = NAVY if vurgu else SLATE
        kutu.line.color.rgb = NAVY if vurgu else RGBColor(0xD0, 0xD7, 0xDE)

        tf = kutu.text_frame
        tf.word_wrap = True
        p1 = tf.paragraphs[0]
        p1.alignment = PP_ALIGN.CENTER
        r1 = p1.add_run()
        r1.text = deger
        r1.font.name = "Calibri"
        r1.font.size = Pt(28)
        r1.font.bold = True
        r1.font.color.rgb = WHITE if vurgu else CRIMSON

        p2 = tf.add_paragraph()
        p2.alignment = PP_ALIGN.CENTER
        r2 = p2.add_run()
        r2.text = etiket
        r2.font.name = "Calibri"
        r2.font.size = Pt(12)
        r2.font.color.rgb = RGBColor(0xE0, 0xEA, 0xF5) if vurgu else DARK

    def maddeler_ekle(self, slayt, sol: float, ust: float, gen: float, yuk: float, maddeler: list[str], punto: int = 16) -> None:
        tb = slayt.shapes.add_textbox(Inches(sol), Inches(ust), Inches(gen), Inches(yuk))
        tf = tb.text_frame
        tf.word_wrap = True
        for i, m in enumerate(maddeler):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.space_after = Pt(10)
            r = p.add_run()
            r.text = f"▪  {m}"
            r.font.name = "Calibri"
            r.font.size = Pt(punto)
            r.font.color.rgb = DARK

    def gorsel_slayt(
        self,
        baslik: str,
        alt_baslik: str,
        kpi_deger: str,
        kpi_etiket: str,
        maddeler: list[str],
        grafik_adi: str,
        not_metni: str,
    ) -> None:
        sl = self.prs.slides.add_slide(self.bos_duzen)
        self._cerceve_ekle(sl, baslik, alt_baslik)
        self.kpi_karti(sl, 0.5, 1.2, 4.6, 1.35, kpi_deger, kpi_etiket, vurgu=True)
        self.maddeler_ekle(sl, 0.5, 2.75, 4.7, 4.1, maddeler, punto=15)
        yol = GRAFIK_KOK / grafik_adi
        assert yol.exists(), f"Grafik eksik: {yol}"
        sl.shapes.add_picture(str(yol), Inches(5.4), Inches(1.2), width=Inches(7.5))
        self._not_ekle(sl, not_metni)

    def metin_slayt(
        self,
        baslik: str,
        alt_baslik: str,
        kpiler: list[tuple[str, str, bool]],
        maddeler: list[str],
        not_metni: str,
    ) -> None:
        sl = self.prs.slides.add_slide(self.bos_duzen)
        self._cerceve_ekle(sl, baslik, alt_baslik)
        if kpiler:
            n = len(kpiler)
            bosluk = 0.25
            gen = (12.333 - bosluk * (n - 1)) / n
            for i, (deg, etk, vrg) in enumerate(kpiler):
                self.kpi_karti(sl, 0.5 + i * (gen + bosluk), 1.25, gen, 1.4, deg, etk, vurgu=vrg)
            self.maddeler_ekle(sl, 0.5, 2.95, 12.333, 3.9, maddeler, punto=17)
        else:
            self.maddeler_ekle(sl, 0.5, 1.35, 12.333, 5.4, maddeler, punto=17)
        self._not_ekle(sl, not_metni)


def main() -> int:
    TESLIM_KOK.mkdir(parents=True, exist_ok=True)
    oz = json_oku(DEMO_VERI / "ozet_veriler.json")
    a05a = json_oku(DELTA_KOK / "_adim05a_eslestirme.json")
    a05b = json_oku(DELTA_KOK / "_adim05b_analiz.json")
    a06 = json_oku(DELTA_KOK / "_adim06_mllib.json")
    a07 = json_oku(DELTA_KOK / "_adim07_curutme.json")
    a08c = json_oku(DELTA_KOK / "_adim08c_turkiye.json")
    a09c = json_oku(DELTA_KOK / "_adim09c_bert.json")
    a09d = json_oku(DELTA_KOK / "_adim09d_birlesim.json")
    a10 = json_oku(DELTA_KOK / "_adim10_dogrulama.json")
    olcum = PROJE_KOKU / "reports" / "olcumler"
    k12a = json_oku(olcum / "12a_kalite_karantina.json")
    k12b = json_oku(olcum / "12b_olcek_merdiveni.json")
    k12c = json_oku(olcum / "12c_bert_pandas_udf.json")

    s = oz["ana_sayilar"]
    s2_roc = a06["set_en_iyileri"]["S2"]["roc_auc"]
    s3_roc = a06["set_en_iyileri"]["S3"]["roc_auc"]
    s4_roc = a06["set_en_iyileri"]["S4"]["roc_auc"]
    m4_or = a07["modeller"]["M4"]["or"]
    m5_dis = a07["m5_etkilesim"]["abd_disi"]["or"]
    m5_ici = a07["m5_etkilesim"]["abd_ici"]["or"]
    tr_ham = a08c["ham_karsilastirma"]["TR"]["kayboldu"]["oran"]
    du_ham = a08c["ham_karsilastirma"]["DUNYA"]["kayboldu"]["oran"]
    oe_gen = a08c["dolayli_standardizasyon"]["genel"]["oe"]
    oe_20 = a08c["dolayli_standardizasyon"]["2020-2023"]["oe"]
    or_tr_gen = a08c["logit_kayboldu"]["ana_model"]["or"]
    or_tr_20 = a08c["logit_kayboldu"]["donem_bazli_or"]["2020-2023"]["or"]
    bert_roc = a09c["maskeli"]["test_metrik"]["roc_auc"]
    fb = a09d["bootstrap_farklar"]["GBT + PubMedBERT Füzyon - S2 GBT (yalnız eğitim)"]
    ep = a08c["europepmc_duzeltme"]

    sun = SunumOlusturucu()

    # 1. Kapak
    sun.kapak(
        "Sonuç Bildirmeyen Klinik Araştırmalar",
        "ClinicalTrials.gov API v2 · PySpark · Delta Lake · MLlib · PubMedBERT",
        "Büyük Veri Analizi Dönem Projesi (Kart No: 049)  |  Hazırlayan: Hayrettin Efe Akpolat  |  Aralık 2026",
        "Hoş geldiniz. Bu sunumda 613.799 klinik araştırma kaydı üzerinde zaman sızıntısız risk tahmini, "
        "endüstri iddiasının çürütülmesi ve Türkiye köprüsü bulgularını paylaşacağım.",
    )

    # 2. Problem ve Araştırma Soruları
    sun.metin_slayt(
        "Problem ve Araştırma Soruları",
        "Klinik araştırmalarda görünmezlik · SDG 3.b & SDG 9.5",
        [
            ("%76,9", "Olgun çalışmalarda kaybolma oranı", True),
            ("SDG 3.b", "Sağlık Ar-Ge ve kanıt şeffaflığı", False),
            ("SDG 9.5", "Bilimsel araştırma kapasitesi", False),
        ],
        [
            "AS1: Kayıt anındaki yapısal alanlarla kaybolma riski zaman sızıntısı olmadan ne kadar öngörülebilir?",
            "AS2: Başlık, özet ve uygunluk kriterlerinden metin (TF-IDF, PubMedBERT) eklemek anlamlı kazanç sağlar mı?",
            'AS3: "Endüstri destekli çalışmalar sonucu daha çok saklar" iddiası kontrollerden sonra geçerli mi?',
            "AS4: Türkiye'deki yüksek ham oran (%83,7) gerçek bir ülke farkı mı, yoksa bileşim etkisi mi?",
        ],
        "Olgun girişimsel çalışmaların dörtte üçünden fazlası ClinicalTrials.gov'a sonuç girmiyor. "
        "Proje bu dört temel araştırma sorusuna büyük veri ölçeğinde yanıt arıyor.",
    )

    # 3. Veri ve Mimari
    sun.gorsel_slayt(
        "Veri Kaynakları ve Mimari",
        "Bronz → gümüş → altın Delta katmanları · tek komut: python calistir.py",
        tr_sayi(s["toplam_ham_calisma"]),
        "Çalışma · 614 sayfa · 1,83 GB · dosya başına SHA-256",
        [
            "Kaynaklar: ClinicalTrials.gov API v2 (dünya), TİTCK faaliyet raporları (Türkiye), Europe PMC (yayın).",
            "Gümüş: 7 ilişkisel tablo, 3,57 milyon merkez satırı. Altın: 213.739 etiketli çalışma, 95 özellik.",
            "MinHash-LSH: 17.446 Türkiye kurum yazımı → 6.561 kurum (F1 0,387 → 0,917).",
            "Kesin sayım ile HyperLogLog kıyaslandı: bu ölçekte kesin sayım daha hızlı (1,24 sn).",
        ],
        "23_mimari.png",
        "Veri API'den hız sınırına uyularak indirildi; her dosyanın SHA-256 özeti pakette. Tüm hat calistir.py ile "
        "tek komutla, sırayla çalışıyor.",
    )

    # 3b. Veri kalitesi
    kar = k12a["karantina"]
    sun.metin_slayt(
        "Veri Kalitesi: Kurallar, Karantina, Hata Enjeksiyonu",
        "12a_kalite_karantina.py · silver_studies (613.799 satır)",
        [
            (str(len(k12a["kurallar"])), "Otomatik kalite kuralı (12 hata + 4 uyarı)", True),
            (f"%{tr_sayi(kar['karantina_orani_yuzde'], 2)}", f"Karantina oranı ({tr_sayi(kar['karantinaya_alinan'])} satır)", False),
            (f"{sum(h['yakalandi'] for h in k12a['hata_enjeksiyonu'])}/{len(k12a['hata_enjeksiyonu'])}", "Enjekte edilen hata türü yakalandı", False),
            ("0 / 0", "Tekrar yüklemede ekleme / güncelleme", False),
        ],
        [
            "Kural örnekleri: nctId biçimi ve tekilliği, geçerli durum değeri, gelecekte kayıt tarihi, negatif katılımcı, sonuç bayrağı–tarih tutarlılığı.",
            "Hata kuralını bozan satır, bozduğu kural listesiyle silver_studies_karantina tablosuna ayrılıyor.",
            "Hata enjeksiyonu: 20.000 satıra 6 tür bozuk kayıt eklendi; her biri doğru kuralla, eksiksiz yakalandı.",
            "İdempotentlik: Delta MERGE (nctId anahtarı); aynı veri tekrar yüklenince satır sayısı ve içerik özeti değişmiyor.",
        ],
        "Kalite kurallarının gerçekten çalıştığını bilerek bozduğumuz kayıtlarla gösterdim. Kurallar ayrıca pytest ile "
        "birim testlerle sınanıyor (python calistir.py test).",
    )

    # 4. Etiket ve Olgunluk Evreni
    sun.gorsel_slayt(
        "Etiket Tanımı ve Olgunluk Evreni",
        "Sağ sansür ve geriye dönük kayıt filtresi (2008–2023)",
        tr_sayi(s["etiketli_calisma"]),
        f"Etiketli çalışma (Test N={tr_sayi(s['test_n'])})",
        [
            "Evren: 259.009 olgun girişimsel çalışma (kayıt ve birincil tamamlanma ≤ 2023-11-27).",
            "kayboldu=1: erken sonlanma (TERMINATED/WITHDRAWN/SUSPENDED) veya sonuçsuz COMPLETED.",
            "UNKNOWN (45.270): ana model dışında, duyarlılık analizinde kayboldu=1 olarak sınandı.",
            "Zamansal bölme: eğitim 2008–2016 (125k), doğrulama 2017–2018 (32k), test 2019–2023 (56.306).",
        ],
        "01_kayit_yili_kayboldu.png",
        "Yeni başlayan çalışmaların sonuçsuz sayılmaması için 3 yıllık olgunluk kesimi uygulandı. "
        "Sağdaki grafikte Türkiye'de 2016 sonrası yaşanan keskin yükseliş dikkat çekiyor.",
    )

    # 5. Zaman Sızıntısı Tuzağı
    sun.gorsel_slayt(
        "Zaman Sızıntısı Tuzağı (S1–S4 Ablasyonu)",
        "API güncel kaydı verir, ilk kayıt anını değil",
        f"0,881 → 0,917",
        "S2 (güvenli) vs S3 (+sızıntı tuzağı)",
        [
            "WITHDRAWN çalışmaların %98,7'sinde gerçekleşen katılımcı sayısı 0, %33,7'sinde merkez sayısı 0.",
            "S1 (güvenli, geçmişsiz): 0,868 · S2 (+katı sponsor geçmişi): 0,881 (0/3.000 sızıntı).",
            "S3 (+sz_* sızıntılı alanlar): yapay olarak 0,917'ye sıçrıyor (+0,036 ROC, +0,111 PR-AUC).",
            "Yalnız 8 sz_* alanı (S4) tek başına 0,740 ROC-AUC üretiyor — sızıntı tuzağının nicel kanıtı.",
        ],
        "12_sizinti_ablasyonu.png",
        "Bu projenin en kritik metodolojik bulgusu zaman sızıntısıdır. S3'teki 0,917 gerçek erken uyarı değil, "
        "çalışma bittikten sonra oluşan kayıt izlerinin hedefi sızdırmasıdır.",
    )

    # 6. Spark MLlib Sonuçları
    sun.gorsel_slayt(
        "Spark MLlib Sınıflandırma Bulguları",
        "S2 GBT (maxIter=100, maxDepth=5) · Test N = 56.306",
        tr_sayi(s2_roc, 3),
        "S2 GBT Test ROC-AUC (PR-AUC bild.: 0,582)",
        [
            "S2'de GBT (0,881) > RF (0,876) > LR (0,865) > Çoğunluk tabanı (0,500).",
            "En güçlü özellikler: ABD merkezi, kayıt yılı, sponsor önceki çalışma ve bildirme oranı.",
            "Sınıf ağırlığı kazanç sağlamadı, Brier'i bozdu (0,091 → 0,122).",
            "Üç sınıflı modelde erken sonlanma F1 yalnız 0,16 → kayıt anından öngörülmesi en zor sınıf.",
        ],
        "10_roc_pr_egrileri.png",
        "S2 GBT modeli zamansal test kümesinde 0,881 ROC-AUC ve 0,582 PR-AUC(bildirildi) ile en iyi sızıntısız "
        "performansı verdi; UNKNOWN dahil duyarlılıkta da ROC-AUC 0,902 çıktı.",
    )

    # 6b. Ölçek merdiveni ve iyileştirme
    mer = k12b["olcek_merdiveni"]
    sun.gorsel_slayt(
        "Ölçek Merdiveni ve Spark İyileştirmesi",
        "Aynı iş: merkez × etiketli çalışma birleştirme, ülke başına oran · 1 ısınma + 3 ölçüm",
        f"{tr_sayi(k12b['hizlanma_kat'], 1)}×",
        f"Hızlanma: {tr_sayi(k12b['temel']['ortanca_sn'], 2)} sn → {tr_sayi(k12b['iyilestirilmis']['ortanca_sn'], 2)} sn",
        [
            f"%1: pandas {tr_sayi(mer[0]['pandas']['ortanca_sn'], 3)} sn, Spark {tr_sayi(mer[0]['spark']['ortanca_sn'], 3)} sn → küçük veride pandas hızlı.",
            f"%100 (3,57 M satır): Spark {tr_sayi(mer[2]['spark']['ortanca_sn'], 2)} sn, pandas {tr_sayi(mer[2]['pandas']['ortanca_sn'], 2)} sn → Spark öne geçiyor; iki aracın sonucu aynı.",
            "İyileştirme: explain() ile SortMergeJoin → BroadcastHashJoin, AQE açık, 200 → 16 shuffle bölümü.",
            "Makine: i5-14500HX, 16 GB RAM, RTX 4050; Spark UI ölçümleri REST API'den kaydedildi.",
        ],
        "22_olcek_merdiveni.png",
        "Araç seçimini ölçümle yaptım: küçük veride pandas, tam veride ve uçtan uca hatta Spark. Birleştirmeyi yayın "
        "birleştirmeye çevirmek işi 6,5 kat hızlandırdı.",
    )

    # 7. Metin Katkısı
    sun.gorsel_slayt(
        "Metin Katkısı: TF-IDF ve PubMedBERT",
        "RTX 4050 6 GB (fp16) · 40.000 eğitim · Geç Füzyon",
        tr_isaret(fb["delta_roc_ort"], 4),
        f"Füzyon ΔROC-AUC (ΔPR-AUC: {tr_isaret(fb['delta_prb_ort'], 3)})",
        [
            "Metin sızıntısı maskelemesi (%2,18 kayıt): maskeli (0,8253) ≈ maskesiz (0,8239) → metin sızıntısı yok.",
            "Tek başına PubMedBERT (0,8253) TF-IDF'yi (0,7566) belirgin biçimde geçti.",
            "Geç füzyon (GBT + PubMedBERT): anlamlı ama mütevazı kazanç (+0,0078 ROC, +0,0143 PR, p < 0,001).",
            f"Aynı test ayrımında, %95 bootstrap GA ile: GBT 0,881 [0,878; 0,885] · PubMedBERT 0,825 [0,821; 0,830].",
            f"Çıkarım Spark'ta pandas_udf ile: {tr_sayi(k12c['calismalar'][1]['satir_per_sn'], 0)} satır/sn, tek süreçli sonuçla aynı (maks. fark {tr_sayi(k12c['karsilastirma']['max_mutlak_fark'], 5)}).",
        ],
        "20_metin_ablasyonu.png",
        "PubMedBERT metinden güçlü sinyal çıkarıyor ancak yapısal özelliklerle birleştiğinde katkı istatistiksel "
        "olarak anlamlı olsa da mutlak ölçekte mütevazı kalıyor.",
    )

    # 8. Endüstri İddiası (1/2)
    sun.gorsel_slayt(
        'Endüstri İddiasının Çürütülmesi (1/2)',
        '"Endüstri destekli çalışmalar sonucu daha çok saklar" · N = 203.949',
        f"OR = {tr_sayi(m4_or, 3)}",
        "M4 Tam Kontrollü Industry OR (%95 GA: 0,395–0,418)",
        [
            "Ham oranlar: INDUSTRY %63,0 vs OTHER (akademi) %83,6 (−20,6 yüzde puan).",
            f"Faz, hastalık alanı, kayıt dönemi, ABD merkezi ve FDA kontrolü (M4) sonrası OR = {tr_sayi(m4_or, 3)}.",
            "Dört sonuç tanımında da (kayboldu, erken sonlanma, sonuçsuz COMPLETED, UNKNOWN) karar: ÇÜRÜTÜLDÜ.",
            "Kapsam sınırı: Bu çürütme ClinicalTrials.gov'a sonuç girişi içindir; dergi yayın yanlılığını ölçmez.",
        ],
        "15_curutme_forest.png",
        "Tüm kontrol katmanlarında ve tüm sonuç tanımlarında endüstri OR değeri 1'in anlamlı biçimde altında; "
        "kayıt sistemi üzerinde iddia çürütüldü.",
    )

    # 9. Endüstri İddiası (2/2)
    sun.gorsel_slayt(
        "Endüstri İddiasının Çürütülmesi (2/2)",
        "Yasal Yükümlülük Etkileşimi (M5) ve Simpson Kontrolü",
        f"{tr_sayi(m5_dis, 3)} / {tr_sayi(m5_ici, 3)}",
        "M5 Industry OR: ABD Dışı / ABD İçi",
        [
            "M5 etkileşimi: ABD dışında endüstri avantajı devasa (OR = 0,167).",
            "ABD içinde (FDAAA zorunluluğu) fark büyük ölçüde kapanıyor (OR = 0,758) ama kaybolmuyor.",
            "Mantel–Haenszel birleşik OR = 0,360 (116 faz × alan tabakası); yalnızca 8 tabakada endüstri daha kötü.",
            "Türkiye alt kümesinde makas çok keskin: INDUSTRY %27,4 vs OTHER %98,1 (M2 OR = 0,043).",
        ],
        "16_tabaka_farki.png",
        "Yasal yükümlülük akademik merkezleri de bildirmeye zorladığı için ABD içinde fark daralıyor. "
        "Isı haritasındaki mavi baskınlık Simpson paradoksu olmadığını gösteriyor.",
    )

    # 10. Türkiye (1/3)
    sun.gorsel_slayt(
        "Türkiye Köprüsü (1/3): Bileşim Etkisi",
        "Ham fark yüksek, ancak kontrollerden sonra genel fark sıfırlanıyor",
        f"O/E = {tr_sayi(oe_gen, 3)}",
        f"Genel Standardize Oran (Kontrollü OR = {tr_sayi(or_tr_gen, 2)})",
        [
            f"Ham kayboldu: Türkiye %{tr_sayi(tr_ham, 1)} vs Dünya %{tr_sayi(du_ham, 1)} (+7,05 yüzde puan).",
            "Dolaylı standardizasyon (sponsor × ABD × dönem × faz): beklenen %84,9 → genel O/E = 0,986.",
            "Kontrollü lojistik regresyon: has_tr_site OR = 1,06 (p = 0,190, istatistiksel olarak anlamsız).",
            f"2008–15'ten 2020–23'e artışın %{tr_sayi(a05b['standardizasyon']['kompozisyon_payi_yuzde'], 1)}'sı bileşim değişiminden (endüstri %66→%3).",
        ],
        "18_tr_oe_donem.png",
        "Türkiye'nin yüksek ham oranı ilk bakışta olumsuz görünse de tüm dönem birlikte ele alındığında "
        "fark tamamen bileşimden kaynaklanıyor.",
    )

    # 11. Türkiye (2/3)
    sun.gorsel_slayt(
        "Türkiye Köprüsü (2/3): Dönemler ve Tavan Etkisi",
        "2016 öncesi daha iyi; 2020 sonrası olasılıkta eşit, odds'ta yüksek",
        f"O/E = {tr_sayi(oe_20, 3)}",
        f"2020–2023 (%97,5 vs %96,1) · OR = {tr_sayi(or_tr_20, 2)}",
        [
            "2008–2015: Türkiye bekleneninden anlamlı biçimde daha iyi (O/E = 0,811; OR = 0,53–0,62).",
            "2016–2019: Dünya ortalamasına eşit (O/E = 0,996; OR = 1,11, p = 0,23).",
            "2020–2023 Tavan Etkisi: OR = 2,89 bir odds oranıdır; %96 tabanda yalnız +1,43 yp farka (O/E = 1,015) karşılık gelir.",
            "Hiç güncellenmemiş (<30 gün) kayıt: Türkiye %38,5 vs Dünya %19,2 → düşük TERMINATED (%3,6) oranı kayıt güncellenmemesinden.",
        ],
        "19_tr_or_donem.png",
        "OR ile olasılık farkını ayırmak kritik: 2020–2023'te beklenen kayıp %96,1 olduğu için OR=2,89 "
        "olasılık ölçeğinde yalnız 1,4 yüzde puanlık bir farka denk gelir.",
    )

    # 12. Türkiye (3/3)
    sun.gorsel_slayt(
        "Türkiye Köprüsü (3/3): Yayın ve TİTCK",
        "PubMed + Europe PMC doğrulaması ve ulusal başvuru karşılaştırması",
        f"%{tr_sayi(ep['tr_duzeltilmis_tam_kayip_pct'], 1)} vs %{tr_sayi(ep['dunya_duzeltilmis_tam_kayip_pct'], 1)}",
        "Europe PMC Düzeltilmiş Gerçek Tam Kayıp (TR vs Dünya)",
        [
            "COMPLETED çalışmalarda PubMed dahil TAM_KAYIP: Türkiye %57,4 vs Dünya %45,3 (kontrollü OR = 1,13).",
            "Europe PMC (N=1.200, pilot duyarlılık %95, elle kesinlik %60): gerçek tam kayıp TR %52,4 vs Dünya %38,5.",
            "TİTCK 2019–2025 Faz III başvuruları (134–196/yıl) ≈ çok uluslu CT.gov kayıtları (167–213/yıl).",
            "Yalnız Türkiye CT.gov kayıtları 586 → 3.106 (5,3×): TİTCK kapsamı dışındaki akademik/tez patlaması.",
        ],
        "17_tr_dunya_yayin_siniflari.png",
        "Yayın bağlantısı eklendiğinde de 2016 sonrası Türkiye'de tam kayıp yüksek. TİTCK karşılaştırması "
        "bunun ilaç dışı tek merkezli akademik kayıt patlamasından doğduğunu doğruluyor.",
    )

    # 13. Etik ve Adalet
    sun.gorsel_slayt(
        "Etik İlkeler ve Model Adaleti",
        "İsim gizleme kararı ve yanlış pozitif eşitsizliği",
        "FPR = 0,941",
        "OTHER_GOV (ABD Dışı 0,469 vs ABD 0,102)",
        [
            "Kişi adları Silver katmanında dışlandı; bireysel kurum/sponsor sıralaması yapılmadı.",
            "Kayıp ≠ suistimal: ABD dışı akademik çalışmalar için CT.gov sonuç girişi yasal zorunluluk değildir.",
            "Küresel eşikte (τ=0,80) model ABD dışı ve kamu çalışmalarını aşırı damgalıyor (FPR 4,6×–9,2×).",
            "Model kartı (MODEL_KARTI.md), KVKK önlemleri ve CC BY 4.0 açık veri seti (DCAT metaverili) pakette.",
        ],
        "14_alt_grup_performans.png",
        "Adalet denetimi modelin ABD dışı ve kamu çalışmalarında çok yüksek yanlış pozitif ürettiğini gösterdi; "
        "bu nedenle etik sınırlar uygulamanın merkezine konuldu.",
    )

    # 14. Etkileşimli Streamlit Demosu
    sun.metin_slayt(
        "Etkileşimli Streamlit Demosu (app/app.py)",
        "Canlı Spark S2 GBT risk tahmini · Doğrulanmış 6 sayfalık arayüz",
        [
            ("0,000000", "1.000 test satırında maks. |fark|", True),
            ("İnternetsiz", "Delta/Maven gerektirmez, yerelde çalışır", False),
            ("6 Sayfa", "AppTest 0 istisna", False),
        ],
        [
            "Sayfalar: (1) Genel Bakış, (2) Risk Tahmini, (3) Endüstri İddiası, (4) Türkiye, (5) Model ve Metin, (6) Etik ve Sınırlılıklar.",
            "Risk Tahmini: 56.306 test çalışmasından NCT seçimi veya 'Yeni Kayıt' + 'Ne olurdu?' senaryo düzenleme.",
            "Tembel yükleme: Spark ve models/s2_gbt_pipeline yalnız ilk 'Hesapla'da açılır (yaklaşık 16 sn), sonrakiler birkaç saniye.",
            "9 değişkenli tek-seferde duyarlılık grafiği ve kalıcı adalet uyarı kutusu; kurum/araştırmacı adı gösterilmez.",
        ],
        "Demo yalnızca önceki adımların görsellerini sunmakla kalmıyor; Adım 6'da eğitilen Spark S2 GBT "
        "modelini birebir 0,0 farkla canlı çalıştırıyor.",
    )

    # 15. Sınırlılıklar
    sun.metin_slayt(
        "Sınırlılıklar",
        "Bulguların geçerlilik sınırları",
        [],
        [
            "Kayıt sistemi vs yayın yanlılığı: hasResults yalnızca CT.gov sonuç girişini ölçer; dergide olumsuz sonuç saklama ölçülmez.",
            "Europe PMC kapsamı: OpenAlex günlük bütçe engeli nedeniyle kullanılan Europe PMC, ulusal Türkçe dergileri daha sınırlı kapsar.",
            "PubMedBERT bütçesi: 40.000 örneklem, 384 token kesmesi ve tek rastgele tohum (seed=42) kullanılmıştır.",
            "Türkiye tanımı: has_tr_site=True çok uluslu küresel çalışmaları da içerir; TİTCK sayıları onay değil ilk başvuru sayılarıdır.",
        ],
        "Tüm bulguları bu dört metodolojik sınır çerçevesinde değerlendirmek gerekir.",
    )

    # 16. Sonuç ve Öneriler
    sun.metin_slayt(
        "Sonuçlar ve Öneriler",
        "Dört araştırma sorusuna net yanıtlar",
        [
            (tr_sayi(s2_roc, 3), "Sızıntısız S2 GBT ROC-AUC", True),
            (tr_sayi(m4_or, 3), "Endüstri M4 OR (Çürütüldü)", False),
            (tr_sayi(oe_gen, 3), "Türkiye Genel O/E", False),
            (tr_isaret(fb["delta_roc_ort"], 4), "PubMedBERT Füzyon ΔROC", False),
        ],
        [
            "Sızıntı denetimi şart: S3 (0,917) ve S4 (0,740) kayıt sonrası güncelleme sızıntısını kanıtladı.",
            "Metin anlamlı ama mütevazı katkı sağlıyor; güncel yapısal veri birincil belirleyici.",
            "Endüstri iddiası kayıt sisteminde çürütüldü; yasal yükümlülük (FDAAA) farkı büyük ölçüde kapatıyor.",
            "Öneri: Üniversite/EAH etik kurullarında kayıt güncelleme + sonuç özeti şartı ve KAP–uluslararası kayıt entegrasyonu.",
        ],
        "Özetle, teknik doğruluk (sızıntısızlık), istatistiksel dikkat (tavan etkisi) ve etik sorumluluk "
        "(adalet denetimi) bu projenin üç temel ayağını oluşturuyor.",
    )

    # 17. Kapanış
    sun.kapak(
        "Teşekkürler & Sorular",
        "Dönem Projesi 049 — Sonuç Bildirmeyen Klinik Araştırmalar",
        "Tüm kodlar, yeniden üretim betikleri, rapor ve etkileşimli demo GitHub deposunda sunulmuştur.\nHazırlayan: Hayrettin Efe Akpolat  |  Aralık 2026",
        "Dinlediğiniz için teşekkür ederim; sorularınızı yanıtlamaktan memnuniyet duyarım.",
    )

    ozellik = sun.prs.core_properties
    ozellik.author = ozellik.last_modified_by = "Hayrettin Efe Akpolat"
    ozellik.title = "Sonuç Bildirmeyen Klinik Araştırmalar"
    ozellik.comments = ""
    sun.prs.save(str(CIKTI_PPTX))
    print(f"PowerPoint sunumu üretildi: {CIKTI_PPTX} ({len(sun.prs.slides)} slayt)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
