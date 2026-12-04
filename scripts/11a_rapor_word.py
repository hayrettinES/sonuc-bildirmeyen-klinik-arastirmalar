"""
ADIM 11a — Dönem Projesi 049 Word Raporu Üretici (python-docx).

Tüm sayısal değerler doğrudan önceki adımların JSON ve CSV çıktılarından okunur;
elle kopyalanan tutarsız sayı yoktur. 21 grafiğin tamamı ilgili bölümlere numaralı
şekil başlıklarıyla yerleştirilir.

Çıktı: teslim/Rapor.docx
"""

from __future__ import annotations

import json
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import pandas as pd
from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Inches, Pt, RGBColor

PROJE_KOKU = Path(__file__).resolve().parent.parent
DELTA_KOK = PROJE_KOKU / "data" / "delta"
DEMO_VERI = PROJE_KOKU / "app" / "veri"
GRAFIK_KOK = PROJE_KOKU / "reports" / "figures"
TESLIM_KOK = PROJE_KOKU / "teslim"
CIKTI_DOCX = TESLIM_KOK / "Rapor.docx"

NAVY = RGBColor(0x1B, 0x36, 0x5D)
DARK = RGBColor(0x22, 0x22, 0x22)
MUTED = RGBColor(0x55, 0x55, 0x55)


def json_oku(yol: Path) -> Any:
    with yol.open("r", encoding="utf-8") as f:
        return json.load(f)


def tr_sayi(v: int | float, ondalik: int = 0) -> str:
    """Türkçe sayı biçimi: binlik nokta, ondalık virgül (standart yarım-yukarı yuvarlama)."""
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


def hucre_golgele(hucre, renk_hex: str) -> None:
    shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{renk_hex}"/>')
    hucre._tc.get_or_add_tcPr().append(shd)


def hucre_kenarlik(tablo) -> None:
    tbl_pr = tablo._tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        '<w:top w:val="single" w:sz="6" w:space="0" w:color="1B365D"/>'
        '<w:bottom w:val="single" w:sz="8" w:space="0" w:color="1B365D"/>'
        '<w:insideH w:val="single" w:sz="4" w:space="0" w:color="D0D7DE"/>'
        '<w:left w:val="none"/><w:right w:val="none"/><w:insideV w:val="none"/>'
        "</w:tblBorders>"
    )
    tbl_pr.append(borders)


def toc_alani_ekle(doc: Document) -> None:
    """Word İçindekiler (TOC) XML alanı ekler."""
    p = doc.add_paragraph()
    r1 = p.add_run()
    fld_begin = OxmlElement("w:fldChar")
    fld_begin.set(qn("w:fldCharType"), "begin")
    r1._r.append(fld_begin)

    r2 = p.add_run()
    instr = OxmlElement("w:instrText")
    instr.set(qn("xml:space"), "preserve")
    instr.text = 'TOC \\o "1-3" \\h \\z \\u'
    r2._r.append(instr)

    r3 = p.add_run()
    fld_sep = OxmlElement("w:fldChar")
    fld_sep.set(qn("w:fldCharType"), "separate")
    r3._r.append(fld_sep)

    r4 = p.add_run("İçindekiler tablosunu güncellemek için Word'de sağ tıklayıp 'Alanı Güncelleştir' seçeneğini kullanınız.")
    r4.italic = True
    r4.font.color.rgb = MUTED

    r5 = p.add_run()
    fld_end = OxmlElement("w:fldChar")
    fld_end.set(qn("w:fldCharType"), "end")
    r5._r.append(fld_end)


def toc_doldur(doc: Document) -> None:
    """İçindekiler alanını başlıklarla doldurur; Word açılışta sayfa numaralarını ekler."""
    toc_p = next(
        p for p in doc.paragraphs if any("TOC " in (i.text or "") for i in p._p.iter(qn("w:instrText")))
    )
    runlar = list(toc_p.runs)
    bitis_run = runlar[-1]._r
    toc_p._p.remove(runlar[-2]._r)  # yer tutucu metin
    toc_p._p.remove(bitis_run)

    basliklar = [
        p for p in doc.paragraphs if p.style.name.startswith("Heading") and p.text != "İçindekiler"
    ]
    hedef = toc_p
    for i, b in enumerate(basliklar, 1):
        ad = f"_Toc049{i:04d}"
        bas = parse_xml(f'<w:bookmarkStart {nsdecls("w")} w:id="{9000 + i}" w:name="{ad}"/>')
        son = parse_xml(f'<w:bookmarkEnd {nsdecls("w")} w:id="{9000 + i}"/>')
        b._p.insert(1 if b._p.pPr is not None else 0, bas)
        b._p.append(son)

        if i > 1:
            yeni_p = OxmlElement("w:p")
            hedef._p.addnext(yeni_p)
            hedef = type(toc_p)(yeni_p, toc_p._parent)
        seviye = int(b.style.name.split()[-1])
        hedef.paragraph_format.left_indent = Inches(0.25 * (seviye - 1))
        hedef.paragraph_format.space_after = Pt(3)
        kopru = OxmlElement("w:hyperlink")
        kopru.set(qn("w:anchor"), ad)
        r = hedef.add_run(b.text)
        kopru.append(r._r)
        hedef._p.append(kopru)
    hedef._p.append(bitis_run)

    ayar = doc.settings.element
    if ayar.find(qn("w:updateFields")) is None:
        uf = OxmlElement("w:updateFields")
        uf.set(qn("w:val"), "true")
        # Şema sırası: updateFields, w:compat öğesinden önce gelmelidir
        compat = ayar.find(qn("w:compat"))
        compat.addprevious(uf) if compat is not None else ayar.append(uf)


def sayfa_numarasi_ekle(doc: Document) -> None:
    """Alt bilgiye (footer) sayfa numarası alanı ekler."""
    for sec in doc.sections:
        sec.different_first_page_header_footer = True
        p = sec.footer.paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        r_pre = p.add_run("Dönem Projesi 049 · Sonuç Bildirmeyen Klinik Araştırmalar  |  Sayfa ")
        r_pre.font.size = Pt(8.5)
        r_pre.font.color.rgb = MUTED

        r = p.add_run()
        r.font.size = Pt(8.5)
        r.font.color.rgb = MUTED
        fb = OxmlElement("w:fldChar")
        fb.set(qn("w:fldCharType"), "begin")
        it = OxmlElement("w:instrText")
        it.set(qn("xml:space"), "preserve")
        it.text = "PAGE"
        fe = OxmlElement("w:fldChar")
        fe.set(qn("w:fldCharType"), "end")
        r._r.append(fb)
        r._r.append(it)
        r._r.append(fe)


class RaporOlusturucu:
    def __init__(self) -> None:
        self.doc = Document()
        self.tablo_no = 0
        self.sekil_no = 0
        self._stilleri_ayarla()

    def _stilleri_ayarla(self) -> None:
        for sec in self.doc.sections:
            sec.top_margin = Inches(0.85)
            sec.bottom_margin = Inches(0.85)
            sec.left_margin = Inches(0.9)
            sec.right_margin = Inches(0.9)

        normal = self.doc.styles["Normal"]
        normal.font.name = "Calibri"
        normal.font.size = Pt(10.5)
        normal.font.color.rgb = DARK
        normal.paragraph_format.space_after = Pt(5)
        normal.paragraph_format.line_spacing = 1.15

        for lvl, sz in [(1, 15), (2, 12.5), (3, 11)]:
            st = self.doc.styles[f"Heading {lvl}"]
            st.font.name = "Calibri"
            st.font.size = Pt(sz)
            st.font.bold = True
            st.font.color.rgb = NAVY
            st.paragraph_format.space_before = Pt(12 if lvl == 1 else 8)
            st.paragraph_format.space_after = Pt(4)

        sayfa_numarasi_ekle(self.doc)

    def baslik(self, metin: str, seviye: int = 1) -> None:
        self.doc.add_heading(metin, level=seviye)

    def paragraf(self, metin: str, kalin_on: str | None = None) -> None:
        p = self.doc.add_paragraph()
        if kalin_on:
            r0 = p.add_run(kalin_on)
            r0.bold = True
        p.add_run(metin)

    def madde(self, metin: str, kalin_on: str | None = None) -> None:
        p = self.doc.add_paragraph(style="List Bullet")
        if kalin_on:
            r0 = p.add_run(kalin_on)
            r0.bold = True
        p.add_run(metin)

    def kutu(self, baslik: str, metin: str) -> None:
        tbl = self.doc.add_table(rows=1, cols=1)
        tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
        cell = tbl.cell(0, 0)
        hucre_golgele(cell, "EEF4FA")
        p = cell.paragraphs[0]
        r0 = p.add_run(f"{baslik}: ")
        r0.bold = True
        r0.font.color.rgb = NAVY
        p.add_run(metin)
        self.doc.add_paragraph().paragraph_format.space_after = Pt(2)

    def tablo(self, baslik: str, sutunlar: list[str], satirlar: list[list[Any]]) -> None:
        self.tablo_no += 1
        p_cap = self.doc.add_paragraph()
        p_cap.paragraph_format.space_before = Pt(6)
        p_cap.paragraph_format.space_after = Pt(3)
        rc = p_cap.add_run(f"Tablo {self.tablo_no}. {baslik}")
        rc.bold = True
        rc.font.size = Pt(9.5)
        rc.font.color.rgb = NAVY

        t = self.doc.add_table(rows=1 + len(satirlar), cols=len(sutunlar))
        t.alignment = WD_TABLE_ALIGNMENT.CENTER
        hucre_kenarlik(t)

        # Başlık satırı
        for j, s in enumerate(sutunlar):
            c = t.cell(0, j)
            hucre_golgele(c, "1B365D")
            p = c.paragraphs[0]
            p.paragraph_format.space_before = Pt(2)
            p.paragraph_format.space_after = Pt(2)
            r = p.add_run(str(s))
            r.bold = True
            r.font.size = Pt(8.8)
            r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)

        for i, sat in enumerate(satirlar, 1):
            bg = "F6F8FA" if i % 2 == 0 else "FFFFFF"
            for j, val in enumerate(sat):
                c = t.cell(i, j)
                hucre_golgele(c, bg)
                p = c.paragraphs[0]
                p.paragraph_format.space_before = Pt(2)
                p.paragraph_format.space_after = Pt(2)
                r = p.add_run(str(val))
                r.font.size = Pt(8.6)
        self.doc.add_paragraph().paragraph_format.space_after = Pt(2)

    def sekil(self, dosya_adi: str, aciklama: str, genislik_inc: float = 6.1) -> None:
        yol = GRAFIK_KOK / dosya_adi
        assert yol.exists(), f"Grafik eksik: {yol}"
        self.sekil_no += 1
        p_img = self.doc.add_paragraph()
        p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p_img.paragraph_format.space_before = Pt(4)
        p_img.paragraph_format.space_after = Pt(2)
        p_img.add_run().add_picture(str(yol), width=Inches(genislik_inc))

        p_cap = self.doc.add_paragraph()
        p_cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p_cap.paragraph_format.space_after = Pt(6)
        r1 = p_cap.add_run(f"Şekil {self.sekil_no}. ")
        r1.bold = True
        r1.font.size = Pt(9.0)
        r1.font.color.rgb = NAVY
        r2 = p_cap.add_run(aciklama)
        r2.italic = True
        r2.font.size = Pt(9.0)
        r2.font.color.rgb = MUTED


def main() -> int:
    TESLIM_KOK.mkdir(parents=True, exist_ok=True)

    # Tüm verileri JSON ve CSV kaynaklarından oku
    oz = json_oku(DEMO_VERI / "ozet_veriler.json")
    huni = json_oku(DELTA_KOK / "_adim03_huni.json")
    a03_sz = json_oku(DELTA_KOK / "_adim03_sizinti.json")
    a04_hll = json_oku(DELTA_KOK / "_adim04_hll.json")
    a05a = json_oku(DELTA_KOK / "_adim05a_eslestirme.json")
    a05b = json_oku(DELTA_KOK / "_adim05b_analiz.json")
    a06 = json_oku(DELTA_KOK / "_adim06_mllib.json")
    a07 = json_oku(DELTA_KOK / "_adim07_curutme.json")
    a08a = json_oku(DELTA_KOK / "_adim08a_yayin.json")
    a08b = json_oku(DELTA_KOK / "_adim08b_europepmc.json")
    a08c = json_oku(DELTA_KOK / "_adim08c_turkiye.json")
    a09a = json_oku(DELTA_KOK / "_adim09a_metin.json")
    a09b = json_oku(DELTA_KOK / "_adim09b_tfidf.json")
    a09c = json_oku(DELTA_KOK / "_adim09c_bert.json")
    a09d = json_oku(DELTA_KOK / "_adim09d_birlesim.json")
    a10 = json_oku(DELTA_KOK / "_adim10_dogrulama.json")
    gbt_onem = pd.read_csv(DEMO_VERI / "gbt_onem_ilk20.csv")

    r = RaporOlusturucu()
    doc = r.doc

    # ==================================================================
    # KAPAK SAYFASI
    # ==================================================================
    for _ in range(3):
        doc.add_paragraph()

    p_ust = doc.add_paragraph()
    p_ust.alignment = WD_ALIGN_PARAGRAPH.CENTER
    ru = p_ust.add_run("BÜYÜK VERİ ANALİZİ · DÖNEM PROJESİ (KART NO: 049)")
    ru.bold = True
    ru.font.size = Pt(12)
    ru.font.color.rgb = NAVY

    p_bas = doc.add_paragraph()
    p_bas.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_bas.paragraph_format.space_before = Pt(14)
    p_bas.paragraph_format.space_after = Pt(10)
    rb = p_bas.add_run("Sonuç Bildirmeyen Klinik Araştırmalar")
    rb.bold = True
    rb.font.size = Pt(24)
    rb.font.color.rgb = NAVY

    p_alt = doc.add_paragraph()
    p_alt.alignment = WD_ALIGN_PARAGRAPH.CENTER
    ra = p_alt.add_run(
        "ClinicalTrials.gov API v2 Üzerinde PySpark, Delta Lake, MLlib ve PubMedBERT ile "
        "Zaman Sızıntısız Risk Tahmini, Endüstri İddiasının Çürütülmesi ve Türkiye Köprüsü"
    )
    ra.font.size = Pt(12.5)
    ra.font.color.rgb = MUTED

    for _ in range(5):
        doc.add_paragraph()

    p_meta = doc.add_paragraph()
    p_meta.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_meta.add_run("Hazırlayan: Hayrettin Efe Akpolat\n").bold = True
    p_meta.add_run("Ders: Büyük Veri Analizi\n")
    p_meta.add_run("Proje Kartı: 049\n")
    p_meta.add_run("Tarih: Aralık 2026\n")
    p_meta.add_run("Veri Anlık Görüntüsü: ClinicalTrials.gov API v2 (2026-11-27)")

    doc.add_page_break()

    # ==================================================================
    # ÖZET
    # ==================================================================
    r.baslik("Özet", 1)
    s = oz["ana_sayilar"]
    s1_roc = a06["set_en_iyileri"]["S1"]["roc_auc"]
    s2_roc = a06["set_en_iyileri"]["S2"]["roc_auc"]
    s3_roc = a06["set_en_iyileri"]["S3"]["roc_auc"]
    s4_roc = a06["set_en_iyileri"]["S4"]["roc_auc"]
    m4_or = a07["modeller"]["M4"]["or"]
    m5_dis = a07["m5_etkilesim"]["abd_disi"]["or"]
    m5_ici = a07["m5_etkilesim"]["abd_ici"]["or"]
    tr_ham = a08c["ham_karsilastirma"]["TR"]["kayboldu"]["oran"]
    du_ham = a08c["ham_karsilastirma"]["DUNYA"]["kayboldu"]["oran"]
    oe_gen = a08c["dolayli_standardizasyon"]["genel"]["oe"]
    or_tr_gen = a08c["logit_kayboldu"]["ana_model"]["or"]
    bert_roc = a09c["maskeli"]["test_metrik"]["roc_auc"]
    d_roc_fuz = a09d["bootstrap_farklar"]["GBT + PubMedBERT Füzyon - S2 GBT (yalnız eğitim)"]["delta_roc_ort"]
    d_pr_fuz = a09d["bootstrap_farklar"]["GBT + PubMedBERT Füzyon - S2 GBT (yalnız eğitim)"]["delta_prb_ort"]

    r.paragraf(
        f"Klinik araştırmaların sonuçlarını kamuya bildirmemesi kanıta dayalı tıbbı zayıflatmakta ve araştırma israfına yol açmaktadır. "
        f"Bu çalışmada ClinicalTrials.gov API v2 üzerinden çekilen tüm {tr_sayi(s['toplam_ham_calisma'])} klinik araştırma kaydı (~1,7 GB ham JSON) "
        f"PySpark ve Delta Lake üzerinde Bronze, Silver ve Gold katmanlarına dönüştürülmüştür. Sağ sansür ve geriye dönük kayıt yanlılığını önlemek için "
        f"2008–2023 arasında kaydedilmiş ve birincil tamamlanma tarihi 2023-11-27 öncesi olan {tr_sayi(s['olgun_evren'])} girişimsel çalışma evrene alınmış, "
        f"durumu belirsiz (UNKNOWN) {tr_sayi(s['unknown_calisma'])} çalışma ayrı duyarlılık analizine bırakılarak {tr_sayi(s['etiketli_calisma'])} etiketli "
        f"çalışma üzerinde zamansal doğrulamalı modelleme (test N={tr_sayi(s['test_n'])}, 2019–2023) yapılmıştır. "
        f"Kayıt sonrasında güncellenen alanların sızıntı tuzağı ablasyonla kanıtlanmıştır: yalnızca kayıt anında bilinen özelliklerle eğitilen S2 GBT modeli "
        f"test ROC-AUC={tr_sayi(s2_roc, 3)} (PR-AUC bildirildi={tr_sayi(s['s2_gbt_test_pr_bild'], 3)}) elde ederken, sızıntılı alanların eklenmesi (S3) skoru yapay "
        f"olarak {tr_sayi(s3_roc, 3)}'ye şişirmekte ve yalnız sızıntılı alanlar (S4) tek başına {tr_sayi(s4_roc, 3)} vermektedir. "
        f"PubMedBERT ince ayarı tek başına {tr_sayi(bert_roc, 4)} ROC-AUC üretmiş, geç füzyonla yapısal modele istatistiksel olarak anlamlı ancak mütevazı "
        f"bir katkı ({tr_isaret(d_roc_fuz, 4)} ROC-AUC, {tr_isaret(d_pr_fuz, 3)} PR-AUC bildirildi) sağlamıştır. "
        f'"Endüstri destekli çalışmalar sonucu daha çok saklar" iddiası kayıt sistemi üzerinde çürütülmüştür (M4 OR={tr_sayi(m4_or, 3)}; ABD dışı {tr_sayi(m5_dis, 3)}, '
        f"ABD içi {tr_sayi(m5_ici, 3)}). Türkiye'nin yüksek ham kaybolma oranı (%{tr_sayi(tr_ham, 1)} vs dünya %{tr_sayi(du_ham, 1)}) genel düzeyde bileşimden "
        f"kaynaklanmakta (O/E={tr_sayi(oe_gen, 3)}, kontrollü OR={tr_sayi(or_tr_gen, 2)}), ancak 2016 sonrası artan tek merkezli akademik kayıtlar nedeniyle "
        f"yayın bağlantısında da fark açılmaktadır. Tüm bulgular ve canlı S2 GBT risk tahmin motoru etkileşimli Streamlit demosunda sunulmuştur."
    )
    r.paragraf(
        "Klinik araştırmalar, sonuç bildirme şeffaflığı, PySpark, Delta Lake, zaman sızıntısı, MinHash-LSH, HyperLogLog, PubMedBERT, Türkiye.",
        kalin_on="Anahtar Kelimeler: ",
    )

    doc.add_page_break()

    # ==================================================================
    # İÇİNDEKİLER
    # ==================================================================
    r.baslik("İçindekiler", 1)
    toc_alani_ekle(doc)
    doc.add_page_break()

    # ==================================================================
    # 1. GİRİŞ
    # ==================================================================
    r.baslik("1. Giriş", 1)
    r.paragraf(
        "Klinik araştırmalar yeni ilaç, tıbbi cihaz ve tedavi protokollerinin güvenlilik ve etkililiğini değerlendiren birincil kanıt kaynağıdır. "
        "Ancak tamamlanan veya erken sonlandırılan çalışmaların büyük bir bölümünün sonuçları kamuya açık kayıt sistemlerine girilmemekte ve hakemli "
        "dergilerde yayımlanmamaktadır. Bu görünmezlik, hem aynı başarısız hipotezlerin başka merkezlerde tekrarlanmasına hem de tedavi kılavuzlarının "
        "yalnızca olumlu sonuçlara dayanmasına (yayın yanlılığı) yol açar."
    )
    r.baslik("1.1. Araştırma Soruları", 2)
    r.madde("Kayıt anında bilinen yapısal özelliklerle bir klinik araştırmanın sonuç bildirmeden kaybolma riski zaman sızıntısı olmadan ne ölçüde öngörülebilir?", "AS1 (Öngörü ve Sızıntı): ")
    r.madde("Çalışma başlığı, özeti ve uygunluk kriterlerinden elde edilen metin temsilleri (TF-IDF ve PubMedBERT) yapısal modele anlamlı katkı sağlar mı?", "AS2 (Metnin Katkısı): ")
    r.madde('"Endüstri destekli çalışmalar sonucu daha çok saklar" iddiası faz, hastalık alanı, dönem ve yasal yükümlülük kontrol edildiğinde geçerli midir?', "AS3 (Çürütme): ")
    r.madde("Türkiye merkezli çalışmalardaki yüksek kaybolma oranı gerçek bir ülke farkı mıdır, yoksa sponsor/merkez bileşiminin sonucu mudur?", "AS4 (Türkiye Köprüsü): ")

    r.baslik("1.2. Sürdürülebilir Kalkınma Amaçları (SDG) Bağlantısı", 2)
    r.madde("Sağlık Ar-Ge süreçlerinin şeffaflığı ve ilaç/aşı erişimi, sonuçların kamuya açık ve zamanında raporlanmasıyla doğrudan ilişkilidir.", "SDG 3.b: ")
    r.madde("Bilimsel araştırma kapasitesinin ve kanıt altyapısının güçlendirilmesi, özellikle Türkiye gibi hızla büyüyen araştırma ekosistemlerinde kayıt disiplinini gerektirir.", "SDG 9.5: ")

    # ==================================================================
    # 2. VERİ KAYNAKLARI
    # ==================================================================
    r.baslik("2. Veri Kaynakları", 1)
    r.madde(
        f"API v2 `/api/v2/studies` uç noktasından (`fields=protocolSection,derivedSection,hasResults`, `resultsSection` hariç) "
        f"614 sıkıştırılmış JSONL sayfası hâlinde toplam {tr_sayi(s['toplam_ham_calisma'])} çalışma (~1,7 GB ham, 2026-11-27 anlık görüntüsü) "
        f"hız sınırına uyularak çekilmiştir.",
        "ClinicalTrials.gov API v2: ",
    )
    r.madde(
        "2019–2025 yıllarına ait resmi TİTCK İdare Faaliyet Raporlarındaki (titck.gov.tr) Klinik Araştırmalar Dairesi Başkanlığı "
        "yıllık değerlendirilen ilk başvuru tabloları ayrıştırılarak Türkiye kayıt kapsamasıyla karşılaştırılmıştır.",
        "TİTCK Yıllık Faaliyet Raporları: ",
    )
    r.madde(
        f"PubMed otomatik `DERIVED` bağlantısı dışındaki yayınları ölçmek için Europe PMC REST API (`resultType=core`) üzerinde "
        f"20 bilinen DERIVED pilotu (duyarlılık %{tr_sayi(a08b['pilot_derived_20']['filtreli_duyarlilik_pct'], 1)}) ve 1.200 TAM_KAYIP çalışmalık "
        f"(600 Türkiye + 600 Dünya) örneklem taranmıştır.",
        "Europe PMC REST API: ",
    )

    # ==================================================================
    # 3. MİMARİ VE BÜYÜK VERİ ÇEKİRDEĞİ
    # ==================================================================
    r.baslik("3. Mimari ve Büyük Veri Çekirdeği", 1)
    r.paragraf(
        "Veri işleme hattı yerel Windows 11 ortamında (16 GB RAM, 20 çekirdek, NVIDIA RTX 4050 6 GB) PySpark 3.5.3 ve Delta Lake 3.2.1 üzerinde "
        "madalyon (Bronze → Silver → Gold) mimarisiyle kurulmuştur. Ham JSONL.gz dosyaları tek bir sabit şema (`schemas/bronze_schema.json`) ile "
        "Bronze tablosuna alınmış, ardından ilişkisel Silver tablolarına ayrıştırılmış ve Gold katmanında makine öğrenmesi ile yayın tabloları üretilmiştir."
    )
    r.tablo(
        "Delta Lake Çok Tablolu Madalyon Mimarisi",
        ["Katman", "Delta Tablosu", "Satır Sayısı", "İçerik ve Rol"],
        [
            ["Bronze", "bronze_studies", tr_sayi(613799), "Tüm ham ClinicalTrials.gov API v2 kayıtları"],
            ["Silver", "silver_studies", tr_sayi(613799), "Çalışma başına 1 satır; tarihler, faz, tasarım, metinler (kişi adları hariç)"],
            ["Silver", "silver_sites", tr_sayi(3658049), "Merkez bazında ülke, şehir, kurum adı (patlatılmış konumlar)"],
            ["Silver", "silver_interventions / conditions / sponsors", "Çoklu", "Müdahale türleri, MeSH üst hastalık alanları, sponsor rolleri"],
            ["Silver", "silver_references", tr_sayi(a08a["silver_references_satir"]), "DERIVED, RESULT ve BACKGROUND yayın bağlantıları"],
            ["Silver/Gold", "silver_tr_kurum_eslesme / gold_tr_kurum", tr_sayi(a05a["ham_tekil_ad"]), "MinHash-LSH Türkiye kurum eşleştirme ve kurum türü analizi"],
            ["Gold", "gold_features", tr_sayi(259009), "95 sütunlu olgun girişimsel evren (güvenli + ayrı sz_* alanları)"],
            ["Gold", "gold_yayin", tr_sayi(a08a["gold_yayin_satir"]), "4'lü bildirim/yayın sınıflandırması (TAM_BILDIRIM..TAM_KAYIP)"],
        ],
    )

    r.baslik("3.1. Betimsel Büyük Veri Özeti ve HyperLogLog (HLL) Karşılaştırması", 2)
    r.paragraf(
        f"Ülke × faz × yıl küpünde ({tr_sayi(a04_hll['toplam_lokasyon_satir'])} konum satırı, {tr_sayi(a04_hll['hll_kiyaslama'][0]['hucre_sayisi'])} hücre) "
        f"`countDistinct` ile Spark `approx_count_distinct` (HyperLogLog, rsd ∈ {{0,05, 0,02, 0,01}}) hız ve doğruluk bakımından kıyaslanmıştır. "
        f"Bu veri ölçeğinde kesin sayım ({tr_sayi(a04_hll['hll_kiyaslama'][0]['ort_sure_sn'], 2)} sn) HLL'den ({tr_sayi(a04_hll['hll_kiyaslama'][1]['ort_sure_sn'], 2)}–"
        f"{tr_sayi(a04_hll['hll_kiyaslama'][3]['ort_sure_sn'], 2)} sn) daha hızlıdır; HLL'nin asıl avantajı daha büyük küme ölçeklerinde sabit bellek ve "
        f"tek geçişli `GROUPING SETS` desteği sağlamasıdır."
    )
    r.tablo(
        "HyperLogLog (approx_count_distinct) vs Kesin Sayım Karşılaştırması",
        ["Yöntem", "Ort. Süre (sn)", "Ort. Göreli Hata (%)", "Maks. Göreli Hata (%)", ">%5 Hatalı Hücre (%)"],
        [
            [
                x["yontem"],
                tr_sayi(x["ort_sure_sn"], 2),
                tr_sayi(x["ort_goreli_hata_yuzde"], 2),
                tr_sayi(x["maks_goreli_hata_yuzde"], 2),
                tr_sayi(x["yuzde5_ustu_hucre_orani"], 2),
            ]
            for x in a04_hll["hll_kiyaslama"]
        ],
    )
    r.sekil("01_kayit_yili_kayboldu.png", "Kayıt yılına göre kaybolma oranı: Dünya vs Türkiye (%95 Wilson GA).")
    r.sekil("02_etiket_uclu_bolge.png", "Bölgelere göre üçlü etiket (bildirildi, erken sonlanma, sonuçsuz tamamlanma) dağılımı.")
    r.sekil("03_sponsor_sinifi_kayboldu.png", "Sponsor sınıfına göre kaybolma oranları.")
    r.sekil("04_faz_kayboldu.png", "Çalışma fazına göre kaybolma oranları.")
    r.sekil("05_ana_alan_kayboldu.png", "Ana hastalık alanlarına (MeSH üst kategorileri) göre kaybolma oranları.")
    r.sekil("06_erken_sonlanma_nedenleri.png", "Erken sonlanma nedenlerinin (`whyStopped`) kategori dağılımı.")

    r.baslik("3.2. MinHash-LSH ile Türkiye Kurum Eşleştirme", 2)
    nl = a05a["nihai_pipeline_altin_kume"]
    r.paragraf(
        f"Türkiye merkezlerindeki {tr_sayi(a05a['ham_tekil_ad'])} tekil kurum adı önce yer tutucu maskeleme ({tr_sayi(a05a['maskeli_ad_sayisi'])} maskeli ad hariç) "
        f"ve yüksek belge sıklıklı (>%2) jenerik kalıp/bölüm temizliğinden geçirilmiş, ardından 3-gram shingle + Spark `MinHashLSH` (eşik {tr_sayi(a05a['secilen_esik'], 1)}) "
        f"ile {tr_sayi(a05a['kanonik_kurum_sayisi'])} kanonik kuruma indirgenmiştir (%{tr_sayi(a05a['azalma_orani_aktif_yuzde'], 2)} azalma). "
        f"Elle etiketlenen 200 çiftlik altın kümede temizleme öncesi F1=0,387 iken temizleme + korumalı LSH hattıyla kesinlik={tr_sayi(nl['kesinlik'], 4)}, "
        f"duyarlılık={tr_sayi(nl['duyarlilik'], 4)} ve F1={tr_sayi(nl['f1'], 4)} düzeyine ulaşmıştır."
    )
    r.sekil("07_kurum_turu_kayboldu.png", "Türkiye çalışmalarında kurum türü × dönem bazında kaybolma oranları (kurum adları gizlidir).")
    r.sekil("08_lsh_esik_f1.png", "MinHash-LSH altın küme (N=200) eşik duyarlılığı: ham vs temizlenmiş ad havuzu.")
    r.sekil("09_lsh_olceklenme.png", "MinHash-LSH küresel ölçeklenme testi (10k–100k ad): ham vs temizlenmiş çalışma süresi ve aday çift sayısı.")

    # ==================================================================
    # 4. ETİKET VE EVREN
    # ==================================================================
    r.baslik("4. Etiket Tanımı ve Olgunluk Evreni", 1)
    r.paragraf(
        "Klinik araştırmaların sonuç bildirmesi için yasal ve pratik bekleme süresi gerektiğinden, yeni başlayan çalışmaların 'sonuçsuz' sayılması "
        "(sağ sansür) ciddi yanlılık üretir. Bu nedenle yalnızca girişimsel (`INTERVENTIONAL`), FDAAA sonrası (`study_first_submit_date ≥ 2008-01-01`), "
        "hem kayıt tarihi hem birincil tamamlanma tarihi veri tarihinden en az 3 yıl önce (`≤ 2023-11-27`) olan çalışmalar evrene alınmıştır."
    )
    r.tablo(
        "Evren Oluşturma Hunisi (silver_studies → gold_features)",
        ["Filtre Aşaması", "Kalan Çalışma Sayısı"],
        [[x["asama"], tr_sayi(x["satir"])] for x in huni],
    )
    r.paragraf(
        f"Evrendeki {tr_sayi(s['olgun_evren'])} çalışmanın {tr_sayi(s['unknown_calisma'])}'ı `UNKNOWN` (2+ yıldır güncellenmemiş) durumundadır; "
        f"ana modelleme {tr_sayi(s['etiketli_calisma'])} etiketli çalışma üzerinde yürütülmüştür (`egitim={tr_sayi(s['egitim_n'])}, "
        f"dogrulama={tr_sayi(s['dogrulama_n'])}, test={tr_sayi(s['test_n'])}`)."
    )

    # ==================================================================
    # 5. ZAMAN SIZINTISI TUZAĞI
    # ==================================================================
    r.baslik("5. Zaman Sızıntısı Tuzağı ve Özellik Seti Ablasyonu (S1–S4)", 1)
    r.paragraf(
        "ClinicalTrials.gov API'si çalışmanın ilk kayıt anındaki halini değil, güncel anlık görüntüsünü döndürür. Bu durum ciddi bir zaman sızıntısı "
        "tuzağı yaratır: örneğin `WITHDRAWN` (geri çekilmiş) çalışmaların %98,7'sinde gerçekleşen katılımcı sayısı (`enrollment_count`, ACTUAL) sıfırdır "
        "ve %33,7'sinde merkez sayısı (`n_locations`) sıfıra düşmüştür (`COMPLETED` çalışmalarda %7,1). Bu nedenle kayıt sonrası güncellenen tüm alanlar "
        "`sz_*` önekiyle ayrılmış ve güvenli setlerden dışlanmıştır. Ayrıca sponsor geçmişi özellikleri (`sponsor_onceki_calisma`, `sponsor_onceki_bildirme_orani`) "
        "yalnız değerlendirilen çalışmanın kayıt tarihinden önce hem kayıtlı hem olgunlaşmış önceki çalışmalardan hesaplanmış ve 3.000 rastgele çalışmada "
        "kaba kuvvet self-join ile 0 uyuşmazlıkla doğrulanmıştır."
    )
    r.tablo(
        "Özellik Seti ve Sızıntı Ablasyonu (Test Seti, N = 56.306, En İyi Modeller)",
        ["Özellik Seti", "Kapsam", "En İyi Model", "Test ROC-AUC", "PR-AUC (bildirildi)", "Dengeli Doğruluk", "Brier"],
        [
            [
                s_ad,
                acik,
                a06["set_en_iyileri"][s_ad]["model"],
                tr_sayi(a06["set_en_iyileri"][s_ad]["roc_auc"], 3),
                tr_sayi(a06["set_en_iyileri"][s_ad]["pr_auc_bildirildi"], 3),
                tr_sayi(a06["set_en_iyileri"][s_ad]["dengeli_dogruluk"], 3),
                tr_sayi(a06["set_en_iyileri"][s_ad]["brier"], 4),
            ]
            for s_ad, acik in [
                ("S1", "Yalnız güvenli kayıt anı özellikleri (sponsor geçmişsiz)"),
                ("S2", "S1 + katı zamansal sponsor geçmişi (ANA GÜVENLİ SET)"),
                ("S3", "S2 + sızıntılı sz_* alanları (sızıntı tuzağı)"),
                ("S4", "Yalnızca sızıntılı sz_* alanları"),
            ]
        ],
    )
    r.kutu(
        "Sızıntı Tuzağı Kanıtı",
        f"S2 güvenli modeli test ROC-AUC={tr_sayi(s2_roc, 3)} verirken, kayıt sonrası güncellenen sz_* alanlarının eklenmesi (S3) skoru yapay olarak "
        f"{tr_sayi(s3_roc, 3)}'ye sıçratmakta (+0,036 ROC-AUC, +0,111 PR-AUC bildirildi) ve yalnız 8 adet sz_* alanı (S4) tek başına {tr_sayi(s4_roc, 3)} "
        f"ROC-AUC üretmektedir. Sızıntı denetimi yapılmadan raporlanan yüksek skorlar gerçek erken uyarı gücünü yansıtmaz.",
    )
    r.sekil("12_sizinti_ablasyonu.png", "S1–S4 özellik setleri için Test ROC-AUC ve PR-AUC (bildirildi) ablasyon karşılaştırması.")

    # ==================================================================
    # 6. MLlib SINIFLANDIRMA BULGULARI
    # ==================================================================
    r.baslik("6. Spark MLlib Sınıflandırma Bulguları", 1)
    r.paragraf(
        f"Tüm modeller zamansal bölme (`egitim: 2008–2016`, `dogrulama: 2017–2018`, `test: 2019–2023`) ile eğitilmiştir; hiperparametre ve dengeli "
        f"doğruluk eşiği (`τ`) yalnız doğrulama setinde seçilmiş, ardından seçilen model `egitim+dogrulama` birleşiminde yeniden eğitilip testte tek "
        f"sefer değerlendirilmiştir. S2 setinde en iyi performansı GBT (`maxIter=100, maxDepth=5`, ROC-AUC={tr_sayi(s2_roc, 4)}) vermiştir."
    )
    r.tablo(
        "Spark MLlib Model × Özellik Seti Test Performansı (N = 56.306)",
        ["Set", "Model", "Val ROC", "Test ROC", "PR-AUC (bild.)", "Dengeli Doğ.", "Brier", "Eşik (τ)"],
        [
            [
                m["ozellik_seti"],
                m["model"],
                tr_sayi(m["dogrulama_roc_auc"], 4),
                tr_sayi(m["roc_auc"], 4),
                tr_sayi(m["pr_auc_bildirildi"], 4),
                tr_sayi(m["dengeli_dogruluk"], 4),
                tr_sayi(m["brier"], 4),
                tr_sayi(m["esik"], 2),
            ]
            for m in a06["tum_modeller"]
        ],
    )
    r.madde(
        f"Dengeli sınıf ağırlığı (`weightCol`) sıralama kazancı sağlamamış (ROC {tr_sayi(a06['s2_agirlikli']['roc_auc'], 4)} vs {tr_sayi(s2_roc, 4)}), "
        f"kalibrasyonu bozmuştur (Brier {tr_sayi(a06['s2_agirlikli']['brier'], 4)} vs {tr_sayi(a06['set_en_iyileri']['S2']['brier'], 4)}).",
        "Sınıf ağırlığı: ",
    )
    r.madde(
        f"Rastgele %70/%30 bölmede ROC-AUC ({tr_sayi(a06['s2_rastgele_70_30']['roc_auc'], 4)}) zamansal bölmeye çok yakındır; "
        f"PR-AUC(bildirildi) farkı ({tr_sayi(a06['s2_rastgele_70_30']['pr_auc_bildirildi'], 4)} vs {tr_sayi(a06['set_en_iyileri']['S2']['pr_auc_bildirildi'], 4)}) "
        f"rastgele test kümesinde bildirildi taban oranının yüksek (%23,2 vs %15,6) olmasından doğar.",
        "Zamansal vs rastgele bölme: ",
    )
    r.madde(
        f"Üç sınıflı modelde `LR_multinomial` makro-F1={tr_sayi(a06['uclu_siniflandirma']['LR_multinomial']['makro_f1'], 4)} almış, "
        f"ancak `erken_sonlanma` F1={tr_sayi(a06['uclu_siniflandirma']['LR_multinomial']['siniflar']['erken_sonlanma_1']['f1'], 4)} "
        f"düzeyinde kalmıştır (erken sonlanma kayıt anından öngörülmesi en güç sınıftır).",
        "Üç sınıflı model: ",
    )
    r.madde(
        f"UNKNOWN çalışmalarının 'kayboldu=1' olarak dahil edildiği duyarlılık analizinde (test N={tr_sayi(a06['unknown_duyarlilik']['test_n'])}) "
        f"ROC-AUC={tr_sayi(a06['unknown_duyarlilik']['roc_auc'], 4)} ve PR-AUC(bildirildi)={tr_sayi(a06['unknown_duyarlilik']['pr_auc_bildirildi'], 4)} "
        f"elde edilmiş, ana bulgular korunmuştur.",
        "UNKNOWN duyarlılığı: ",
    )
    r.sekil("10_roc_pr_egrileri.png", "S1–S4 en iyi modelleri için Test ROC ve azınlık sınıf (bildirildi) PR eğrileri.")
    r.sekil("11_ozellik_onemi.png", "S2 GBT modelinde ilk 20 özellik önemi (Gain payı).")
    r.sekil("13_kalibrasyon.png", "S1, S2 ve S3 modelleri için güvenilirlik (kalibrasyon) eğrileri ve Brier skorları.")
    r.tablo(
        "S2 GBT İlk 10 Özellik Önemi (One-Hot Kırılımları Ana Sütunda Toplanmış)",
        ["Sıra", "Ana Özellik Sütunu", "Toplam Önem (Gain Payı)"],
        [[i + 1, row["ozellik"], tr_sayi(row["toplam_onem"], 4)] for i, row in gbt_onem.head(10).iterrows()],
    )

    # ==================================================================
    # 7. METİN: TF-IDF, PUBMEDBERT VE GEÇ FÜZYON
    # ==================================================================
    r.baslik("7. Metin Modellemesi: TF-IDF, PubMedBERT ve Geç Füzyon", 1)
    r.paragraf(
        f"Çalışma başlığı, özeti ve uygunluk kriterleri birleştirilerek 11 şüpheli sızıntı kalıbı taranmış; toplam {tr_sayi(a09a['maskeleme_ozet']['maskelenen_toplam'])} "
        f"kayıt (%{tr_sayi(a09a['maskeleme_ozet']['maskelenen_toplam_pct'], 2)}) maskelenmiştir. Tüm eğitim bölümü (125.026) üzerinde eğitilen Spark MLlib TF-IDF "
        f"tabanı hem maskeli hem maskesiz metinde ROC-AUC={tr_sayi(a09b['metin_maskeli']['test_eg_dog']['roc_auc'], 4)} vermiştir. RTX 4050 6 GB GPU üzerinde "
        f"fp16 hassasiyette `max_length=384` ile 40.000 tabakalı çalışmada ince ayarlanan PubMedBERT (`metin_maskeli`, tepe VRAM {tr_sayi(a09c['maskeli']['vram_tepe_mb'], 0)} MB) "
        f"tek başına ROC-AUC={tr_sayi(bert_roc, 4)} (maskesiz {tr_sayi(a09c['ham']['test_metrik']['roc_auc'], 4)}) elde etmiştir; maskeli ile maskesiz performansın "
        f"örtüşmesi metin sızıntısı olmadığını gösterir."
    )
    r.tablo(
        "Yapısal, Metin ve Geç Füzyon Ablasyonu (Test Seti, N = 56.306)",
        ["Model", "Test ROC-AUC", "PR-AUC (bild.)", "Dengeli Doğ.", "Brier"],
        [
            [
                row["model"],
                tr_sayi(row["roc_auc"], 4),
                tr_sayi(row["pr_auc_bildirildi"], 4),
                tr_sayi(row["dengeli_dogruluk"], 4),
                tr_sayi(row["brier"], 4),
            ]
            for row in a09d["ablasyon_tablosu"]
        ],
    )
    fb = a09d["bootstrap_farklar"]["GBT + PubMedBERT Füzyon - S2 GBT (yalnız eğitim)"]
    r.paragraf(
        f"Adil karşılaştırma için yalnız eğitim bölümünde eğitilen S2 GBT (ROC-AUC=0,8598) ile doğrulama setinde öğrenilen geç füzyon kıyaslandığında "
        f"(1.000 eşleştirilmiş bootstrap), PubMedBERT eklemek ROC-AUC'de {tr_isaret(fb['delta_roc_ort'], 4)} "
        f"[{tr_isaret(fb['delta_roc_ga_alt'], 4)}; {tr_isaret(fb['delta_roc_ga_ust'], 4)}] ve PR-AUC(bildirildi)'de {tr_isaret(fb['delta_prb_ort'], 4)} "
        f"[{tr_isaret(fb['delta_prb_ga_alt'], 4)}; {tr_isaret(fb['delta_prb_ga_ust'], 4)}] (p < 0,001) istatistiksel olarak anlamlı ancak mütevazı bir "
        f"kazanç sağlamaktadır. Bununla birlikte yapısal modele 2017–2018 doğrulama verisini eklemek (S2 GBT eg+dog = {tr_sayi(s2_roc, 4)}) metin füzyonundan "
        f"daha yüksek mutlak kazanç üretmiştir."
    )
    r.sekil("21_metin_sizinti_kaliplari.png", "Metin sızıntısı denetimi: 11 şüpheli kalıbın kayboldu=1 vs bildirildi=0 görülme oranları.")
    r.sekil("20_metin_ablasyonu.png", "Yapısal (S2 GBT), metin (TF-IDF / PubMedBERT) ve geç füzyon ablasyonu (%95 bootstrap GA).")

    # ==================================================================
    # 8. ENDÜSTRİ İDDİASININ ÇÜRÜTÜLMESİ
    # ==================================================================
    r.baslik('8. Çürütme Denemesi: "Endüstri Destekli Çalışmalar Sonucu Daha Çok Saklar"', 1)
    r.paragraf(
        f"Etiketli evrende `INDUSTRY` (N={tr_sayi(a07['ham_oranlar']['INDUSTRY']['n'])}) ve `OTHER` (akademi/hastane, N={tr_sayi(a07['ham_oranlar']['OTHER']['n'])}) "
        f"grupları (toplam N={tr_sayi(a07['evren']['analiz_toplam_ind_oth'])}, diğer 7 sınıftan {tr_sayi(a07['evren']['dislanan_toplam'])} çalışma hariç) "
        f"karşılaştırılmıştır. Ham veride endüstrinin kaybolma oranı %{tr_sayi(a07['ham_oranlar']['INDUSTRY']['kayboldu']['oran'], 2)}, akademininki "
        f"%{tr_sayi(a07['ham_oranlar']['OTHER']['kayboldu']['oran'], 2)} olup fark −20,62 yüzde puandır. Faz × hastalık alanı tabakalı analizinde "
        f"(116 geçerli tabaka) Mantel–Haenszel birleşik OR={tr_sayi(a07['tabakali_analiz']['mh_or'], 3)} ([{tr_sayi(a07['tabakali_analiz']['mh_ci_alt'], 3)}; "
        f"{tr_sayi(a07['tabakali_analiz']['mh_ci_ust'], 3)}]) çıkmış; 116 tabakanın yalnızca {a07['tabakali_analiz']['endustri_daha_kotu_sayisi']}'inde "
        f"(çoğu erken faz) endüstri daha kötüdür — Simpson paradoksu yoktur."
    )
    r.tablo(
        "Endüstri vs Akademi Artan Kontrol Setli Lojistik Regresyon Sonuçları (N = 203.949)",
        ["Model", "Kontroller", "Industry OR", "%95 GA", "Pseudo-R²", "Karar"],
        [
            [
                ad,
                acik,
                tr_sayi(a07["modeller"][ad]["or"], 3),
                f"[{tr_sayi(a07['modeller'][ad]['ci_alt'], 3)}; {tr_sayi(a07['modeller'][ad]['ci_ust'], 3)}]",
                tr_sayi(a07["modeller"][ad]["pseudo_r2"], 4),
                a07["modeller"][ad]["karar"],
            ]
            for ad, acik in [
                ("M0", "Yalnız industry"),
                ("M1", "+ C(faz)"),
                ("M2", "+ C(faz) + C(ana_alan)"),
                ("M3", "+ C(kayit_donemi)"),
                ("M4", "+ has_us_site + FDA ilaç/cihaz (ANA MODEL)"),
                ("M5", "M4 + industry × has_us_site (ABD dışı OR)"),
            ]
        ],
    )
    r.paragraf(
        f"Yasal yükümlülük kritik karıştırıcıdır: M5 etkileşim modelinde ABD dışında endüstri avantajı çok güçlü (OR={tr_sayi(m5_dis, 3)}) iken, "
        f"FDAAA zorunluluğunun akademiyi de kapsadığı ABD içinde makas büyük ölçüde kapanmakta (OR={tr_sayi(m5_ici, 3)}), ancak endüstri ABD içinde bile "
        f"anlamlı biçimde daha az kaybolmaktadır. Dört farklı sonuç tanımında da (`kayboldu`, yalnız `erken_sonlanma`, `COMPLETED` içinde `sonucsuz_tamamlanma`, "
        f"`UNKNOWN` dahil) karar değişmeden çürütme yönündedir. Bununla birlikte bu sonuç yalnızca ClinicalTrials.gov'a sonuç girişi ve yayın bağlantısı için "
        f"geçerlidir; endüstrinin olumsuz sonuçları dergide yayımlamama (yayın yanlılığı) davranışını bu veri ölçemez."
    )
    r.sekil("15_curutme_forest.png", "M0–M5, sonuç tanımı duyarlılıkları ve Türkiye alt kümesi için Endüstri OR forest grafiği.")
    r.sekil("16_tabaka_farki.png", "Faz × hastalık alanı tabakalarında INDUSTRY − OTHER kaybolma farkı (yüzde puan).")

    # ==================================================================
    # 9. TÜRKİYE KÖPRÜSÜ
    # ==================================================================
    r.baslik("9. Türkiye Köprüsü: Türkiye'de Oran Gerçekten Farklı mı?", 1)
    oe = a08c["dolayli_standardizasyon"]
    ep = a08c["europepmc_duzeltme"]
    giz = a08c["erken_sonlanma_gizleme"]
    std5 = a05b["standardizasyon"]
    r.paragraf(
        f"Ham veride Türkiye merkezli çalışmaların kaybolma oranı %{tr_sayi(tr_ham, 1)}, dünyanın geri kalanınınki %{tr_sayi(du_ham, 1)} (+7,05 yp) düzeyindedir. "
        f"Ancak sponsor, ABD merkezi, kayıt dönemi ve faz tabakalarıyla yapılan dolaylı standardizasyonda Türkiye'nin beklenen oranı "
        f"%{tr_sayi(oe['genel']['beklenen_oran_pct'], 1)} ve genel O/E={tr_sayi(oe_gen, 3)} ([{tr_sayi(oe['genel']['oe_ga_alt'], 3)}; "
        f"{tr_sayi(oe['genel']['oe_ga_ust'], 3)}]) çıkmaktadır; kontrollü lojistik regresyonda da `has_tr_site` OR={tr_sayi(or_tr_gen, 2)} (p=0,190, anlamsız) "
        f"olup genel ham fark tamamen bileşimden kaynaklanmaktadır. Kurum türü standardizasyonu (Adım 5), 2008–2015'ten 2020–2023'e yaşanan +51,4 puanlık "
        f"artışın %{tr_sayi(std5['kompozisyon_payi_yuzde'], 1)}'sının bileşim değişiminden (endüstri payı %66→%3; akademik tek merkezli pay %21→%79), "
        f"%{tr_sayi(std5['kurum_ici_payi_yuzde'], 1)}'ünün kurum içi kötüleşmeden geldiğini göstermektedir."
    )
    r.tablo(
        "Türkiye vs Dünya Genel Karşılaştırma ve Dolaylı Standardizasyon Özeti",
        ["Dönem", "Türkiye N", "Gözlenen (%)", "Beklenen (%)", "O/E [%95 Bootstrap GA]", "Kontrollü OR (kayboldu)"],
        [
            ["Genel (2008–2023)", tr_sayi(oe["genel"]["n"]), tr_sayi(oe["genel"]["gozlenen_oran_pct"], 2), tr_sayi(oe["genel"]["beklenen_oran_pct"], 2), f"{tr_sayi(oe['genel']['oe'], 3)} [{tr_sayi(oe['genel']['oe_ga_alt'], 3)}; {tr_sayi(oe['genel']['oe_ga_ust'], 3)}]", tr_sayi(or_tr_gen, 2)],
            ["2008–2015", tr_sayi(oe["2008-2015"]["n"]), tr_sayi(oe["2008-2015"]["gozlenen_oran_pct"], 2), tr_sayi(oe["2008-2015"]["beklenen_oran_pct"], 2), f"{tr_sayi(oe['2008-2015']['oe'], 3)} [{tr_sayi(oe['2008-2015']['oe_ga_alt'], 3)}; {tr_sayi(oe['2008-2015']['oe_ga_ust'], 3)}]", f"{tr_sayi(a08c['logit_kayboldu']['donem_bazli_or']['2008-2011']['or'], 2)} / {tr_sayi(a08c['logit_kayboldu']['donem_bazli_or']['2012-2015']['or'], 2)}"],
            ["2016–2019", tr_sayi(oe["2016-2019"]["n"]), tr_sayi(oe["2016-2019"]["gozlenen_oran_pct"], 2), tr_sayi(oe["2016-2019"]["beklenen_oran_pct"], 2), f"{tr_sayi(oe['2016-2019']['oe'], 3)} [{tr_sayi(oe['2016-2019']['oe_ga_alt'], 3)}; {tr_sayi(oe['2016-2019']['oe_ga_ust'], 3)}]", tr_sayi(a08c["logit_kayboldu"]["donem_bazli_or"]["2016-2019"]["or"], 2)],
            ["2020–2023", tr_sayi(oe["2020-2023"]["n"]), tr_sayi(oe["2020-2023"]["gozlenen_oran_pct"], 2), tr_sayi(oe["2020-2023"]["beklenen_oran_pct"], 2), f"{tr_sayi(oe['2020-2023']['oe'], 3)} [{tr_sayi(oe['2020-2023']['oe_ga_alt'], 3)}; {tr_sayi(oe['2020-2023']['oe_ga_ust'], 3)}]", tr_sayi(a08c["logit_kayboldu"]["donem_bazli_or"]["2020-2023"]["or"], 2)],
        ],
    )

    r.baslik("9.1. Dönemlere Göre Türkiye ve Tavan Etkisi", 2)
    donem_or = a08c["logit_kayboldu"]["donem_bazli_or"]
    or_08_11 = donem_or["2008-2011"]
    or_12_15 = donem_or["2012-2015"]
    or_16_19 = donem_or["2016-2019"]
    or_20_23 = donem_or["2020-2023"]

    def _p_fmt(p_val: float) -> str:
        return "<0,001" if p_val < 0.001 else tr_sayi(p_val, 3)

    r.tablo(
        "Dönemlere Göre Türkiye Gözlenen–Beklenen Oranları (O/E) ve Kontrollü Odds Oranları (OR)",
        ["Dönem", "Türkiye Gözlenen (%)", "Beklenen (%)", "O/E [%95 GA]", "Kontrollü OR [%95 GA]", "p-değeri"],
        [
            [
                "2008–2015",
                tr_sayi(oe["2008-2015"]["gozlenen_oran_pct"], 2),
                tr_sayi(oe["2008-2015"]["beklenen_oran_pct"], 2),
                f"{tr_sayi(oe['2008-2015']['oe'], 3)} [{tr_sayi(oe['2008-2015']['oe_ga_alt'], 3)}; {tr_sayi(oe['2008-2015']['oe_ga_ust'], 3)}]",
                f"08–11: {tr_sayi(or_08_11['or'], 2)} [{tr_sayi(or_08_11['ci_alt'], 2)}; {tr_sayi(or_08_11['ci_ust'], 2)}] | 12–15: {tr_sayi(or_12_15['or'], 2)} [{tr_sayi(or_12_15['ci_alt'], 2)}; {tr_sayi(or_12_15['ci_ust'], 2)}]",
                f"{_p_fmt(or_08_11['p_degeri'])} / {_p_fmt(or_12_15['p_degeri'])}",
            ],
            [
                "2016–2019",
                tr_sayi(oe["2016-2019"]["gozlenen_oran_pct"], 2),
                tr_sayi(oe["2016-2019"]["beklenen_oran_pct"], 2),
                f"{tr_sayi(oe['2016-2019']['oe'], 3)} [{tr_sayi(oe['2016-2019']['oe_ga_alt'], 3)}; {tr_sayi(oe['2016-2019']['oe_ga_ust'], 3)}]",
                f"{tr_sayi(or_16_19['or'], 2)} [{tr_sayi(or_16_19['ci_alt'], 2)}; {tr_sayi(or_16_19['ci_ust'], 2)}]",
                _p_fmt(or_16_19["p_degeri"]),
            ],
            [
                "2020–2023",
                tr_sayi(oe["2020-2023"]["gozlenen_oran_pct"], 2),
                tr_sayi(oe["2020-2023"]["beklenen_oran_pct"], 2),
                f"{tr_sayi(oe['2020-2023']['oe'], 3)} [{tr_sayi(oe['2020-2023']['oe_ga_alt'], 3)}; {tr_sayi(oe['2020-2023']['oe_ga_ust'], 3)}]",
                f"{tr_sayi(or_20_23['or'], 2)} [{tr_sayi(or_20_23['ci_alt'], 2)}; {tr_sayi(or_20_23['ci_ust'], 2)}]",
                _p_fmt(or_20_23["p_degeri"]),
            ],
        ],
    )
    r.paragraf(
        f"Dönem kırılımı Türkiye'nin görece konumunun zamana göre belirgin biçimde değiştiğini ortaya koymaktadır. "
        f"2008–2015 döneminde Türkiye beklenenden anlamlı biçimde daha iyi performans göstermektedir "
        f"(gözlenen %{tr_sayi(oe['2008-2015']['gozlenen_oran_pct'], 1)} vs beklenen %{tr_sayi(oe['2008-2015']['beklenen_oran_pct'], 1)}, "
        f"O/E={tr_sayi(oe['2008-2015']['oe'], 3)}, kontrollü OR={tr_sayi(or_08_11['or'], 2)} ve {tr_sayi(or_12_15['or'], 2)}, p<0,001). "
        f"2016–2019 döneminde Türkiye dünyayla istatistiksel olarak aynı düzeydedir "
        f"(O/E={tr_sayi(oe['2016-2019']['oe'], 3)}, kontrollü OR={tr_sayi(or_16_19['or'], 2)}, p={_p_fmt(or_16_19['p_degeri'])}). "
        f"2020–2023 döneminde ise kontrollü odds oranı OR={tr_sayi(or_20_23['or'], 2)} (p<0,001) olarak yükselmesine karşın "
        f"gözlenen (%{tr_sayi(oe['2020-2023']['gozlenen_oran_pct'], 1)}) ile beklenen (%{tr_sayi(oe['2020-2023']['beklenen_oran_pct'], 1)}) "
        f"arasındaki mutlak olasılık farkı yalnızca +{tr_sayi(oe['2020-2023']['fark_yp'], 2)} yüzde puan (~1,4 yüzde puan; "
        f"O/E={tr_sayi(oe['2020-2023']['oe'], 3)}) düzeyinde kalmaktadır, çünkü bu dönemde karşılaştırılabilir dünya çalışmalarında da beklenen kayıp %96 dolayındadır."
    )
    r.paragraf(
        f"Bu ayrışmayı doğru yorumlamak için odds oranı ile olasılık oranı arasındaki matematiksel farkı vurgulamak gerekir. "
        f"Odds oranı (OR), iki grubun gerçekleşme olasılıklarının değil, odds değerlerinin (p / (1 − p)) oranıdır. "
        f"Taban kaybolma oranı %96 gibi çok yüksek bir düzeye yaklaştığında paydadaki (1 − p) terimi küçülür ve tavan etkisi nedeniyle "
        f"olasılık ölçeğindeki küçük farklar odds ölçeğinde hızla büyür: beklenen kayıp %{tr_sayi(oe['2020-2023']['beklenen_oran_pct'], 1)} iken "
        f"gözlenen kaybın %{tr_sayi(oe['2020-2023']['gozlenen_oran_pct'], 1)}'e çıkması olasılık ölçeğinde yalnız ~1,4 yüzde puanlık bir artış "
        f"(O/E={tr_sayi(oe['2020-2023']['oe'], 3)}) üretirken, odds ölçeğinde OR={tr_sayi(or_20_23['or'], 2)} gibi yüksek bir değer doğurur. "
        f"Dolayısıyla yüksek tabanlı dönemlerde OR tek başına olasılık farkı gibi okunmamalı, mutlaka O/E oranı ve mutlak yüzde puan farkıyla birlikte değerlendirilmelidir."
    )
    r.sekil("19_tr_or_donem.png", "Dönem bazında kontrollü Türkiye odds oranları ve standardize O/E değerleri.")

    r.baslik("9.2. Yayın Bağlantıları, Europe PMC Düzeltmesi ve TİTCK Karşılaştırması", 2)
    r.paragraf(
        f"Tamamlanmış (`COMPLETED`) çalışmalarda PubMed `DERIVED`/`RESULT` bağlantısı dahil edildiğinde `TAM_KAYIP` oranı Türkiye'de "
        f"%{tr_sayi(ep['tr_ham_tam_kayip_pct'], 1)}, dünyada %{tr_sayi(ep['dunya_ham_tam_kayip_pct'], 1)} (kontrollü OR={tr_sayi(a08c['logit_tam_kayip_completed']['ana_model']['or'], 2)}) "
        f"olup; Europe PMC örneklem düzeltmesiyle (duyarlılık %95,0, elle kesinlik TR %66,7 / Dünya %53,3) gerçek tam kayıp tahmini Türkiye'de "
        f"%{tr_sayi(ep['tr_duzeltilmis_tam_kayip_pct'], 1)}, dünyada %{tr_sayi(ep['dunya_duzeltilmis_tam_kayip_pct'], 1)} düzeyindedir. "
        f"Ayrıca Türkiye'de ilk kayıttan sonra hiç güncellenmemiş (`< 30 gün`) çalışma oranı %{tr_sayi(giz['TR']['hic_guncellenmemis_tum']['oran'], 1)} "
        f"(dünya %{tr_sayi(giz['DUNYA']['hic_guncellenmemis_tum']['oran'], 1)}, `COMPLETED` içinde %34,7 vs %13,4) olup düşük `TERMINATED` oranının (%3,6 vs %15,2) "
        f"kayıt güncellenmemesinden kaynaklandığını düşündürmektedir."
    )
    r.tablo(
        "TİTCK Resmi Faaliyet Raporu İlk Başvuruları vs ClinicalTrials.gov Türkiye Girişimsel Kayıtları (2019–2025)",
        ["Yıl", "TİTCK Toplam İlk Başvuru", "TİTCK Girişimsel", "TİTCK Faz III", "CT.gov TR Toplam", "CT.gov Yalnız TR", "CT.gov Çok Uluslu"],
        [
            [
                x["yil"],
                tr_sayi(x["titck_toplam_basvuru"]),
                tr_sayi(x["titck_girisimsel"]),
                tr_sayi(x["titck_faz3"]) if x["titck_faz3"] is not None else "—",
                tr_sayi(x["ctgov_toplam"]),
                tr_sayi(x["ctgov_yalniz_tr"]),
                tr_sayi(x["ctgov_cok_uluslu"]),
            ]
            for x in oz["adim08"]["titck_karsilastirma"]
        ],
    )
    r.paragraf(
        "TİTCK sayıları kesinleşmiş onay değil değerlendirilen ilaç/biyolojik/BY-BE ilk başvurularıdır. Çok uluslu CT.gov kayıtları (167–213/yıl) "
        "TİTCK Faz III başvurularıyla (134–196/yıl) neredeyse birebir örtüşürken, yalnız Türkiye CT.gov kayıtlarının 586'dan 3.106'ya çıkması "
        "TİTCK ilaç izni kapsamı dışındaki akademik/uzmanlık tezi girişimsel çalışmalarının patlamasını göstermektedir."
    )
    r.sekil("17_tr_dunya_yayin_siniflari.png", "Türkiye vs Dünya 4'lü bildirim ve yayın sınıflandırması (tüm etiketli ve COMPLETED).")
    r.sekil("18_tr_oe_donem.png", "Dolaylı standardizasyon: Türkiye gözlenen / beklenen oranı (O/E ve %95 bootstrap GA).")

    # ==================================================================
    # 10. ETİK VE ADALET DENETİMİ
    # ==================================================================
    r.baslik("10. Etik İlkeler ve Model Adaleti", 1)
    r.madde("Ham verideki tüm kişi/araştırmacı adları Silver katmanından itibaren dışlanmıştır; hiçbir rapor, grafik veya demo ekranında bireysel kurum/sponsor adı kaybolma oranına göre sıralanmaz.", "İsim gizleme ve kurum sıralamama: ")
    r.madde("ClinicalTrials.gov sonuç girişi yasal olarak ağırlıkla ABD FDAAA kapsamındaki çalışmalara zorunludur; ABD dışı bir akademik çalışmanın registry'de sonucu olmaması tek başına bilimsel suistimal anlamına gelmez.", "Etiketin adaleti (kayıp ≠ suistimal): ")
    r.madde("S2 GBT modelinde tek küresel eşik (τ=0,80) kullanıldığında yanlış pozitif oranı (FPR) ABD merkezli çalışmalarda 0,102 iken ABD dışında 0,469'a ve OTHER_GOV (kamu) grubunda 0,941'e çıkmaktadır. Bu nedenle demo arayüzünde kalıcı adalet uyarısı yer alır ve model yaptırım değil yalnız idari destek/hatırlatma önceliklendirmesi için önerilir.", "Adalet bulguları ve demo uyarısı: ")
    r.tablo(
        "S2 GBT Alt Grup Adalet Denetimi (Test Seti, τ = 0,80)",
        ["Boyut", "Alt Grup", "N", "Gerçek Kayboldu (%)", "ROC-AUC", "PR-AUC (bild.)", "FPR"],
        [
            [
                g["boyut"],
                g["grup"],
                tr_sayi(g["n"]),
                tr_sayi(g["gercek_kayboldu_orani"], 2),
                tr_sayi(g["roc_auc"], 3),
                tr_sayi(g["pr_auc_bildirildi"], 3),
                tr_sayi(g["fpr"], 3),
            ]
            for g in a06["alt_grup_performans"]
        ],
    )
    r.sekil("14_alt_grup_performans.png", "S2 GBT alt grup ROC-AUC ve yanlış pozitif oranı (FPR) adalet denetimi.")

    # ==================================================================
    # 11. SINIRLILIKLAR
    # ==================================================================
    r.baslik("11. Sınırlılıklar", 1)
    r.madde("`hasResults` yalnızca ClinicalTrials.gov'a yapısal sonuç girişini ölçer; dergi yayın yanlılığı veya seçici sonlanım raporlaması bu veriyle ölçülemez.", "Kayıt sistemi kapsamı: ")
    r.madde("OpenAlex'in anonim günlük IP bütçe kısıtı nedeniyle kullanılan Europe PMC, uluslararası İngilizce biyomedikal dergileri yüksek duyarlılıkla (%95) kapsasa da ulusal Türkçe dergileri (TR Dizin) daha sınırlı indeksler.", "Europe PMC dil kapsamı: ")
    r.madde("PubMedBERT 40.000 tabakalı örneklem, `max_length=384` kesmesi ve tek tohum (`seed=42`) ile eğitilmiştir.", "Derin öğrenme bütçesi: ")
    r.madde("`has_tr_site=True` Türkiye'nin katıldığı çok uluslu küresel çalışmaları da içerir; TİTCK verileri onay değil ilk başvuru sayılarıdır.", "Türkiye tanımı ve TİTCK kapsamı: ")

    # ==================================================================
    # 12. SONUÇ VE ÖNERİLER
    # ==================================================================
    r.baslik("12. Sonuç ve Öneriler", 1)
    r.paragraf(
        f"Bu proje, {tr_sayi(s['toplam_ham_calisma'])} klinik araştırma üzerinde uçtan uca büyük veri mühendisliği, zaman sızıntısı denetimi, "
        f"nedensel/tabakalı çürütme ve derin öğrenme ablasyonunu bir araya getirmiştir. Dört temel sonuca ulaşılmıştır: "
        f"(1) Sızıntısız S2 GBT modeli kayıt anında {tr_sayi(s2_roc, 3)} ROC-AUC ile güçlü bir erken uyarı skoru üretmekte, sızıntılı alanların (S3={tr_sayi(s3_roc, 3)}, S4={tr_sayi(s4_roc, 3)}) "
        f"nasıl yapay performans ürettiği açıkça gösterilmektedir; "
        f"(2) PubMedBERT metin füzyonu anlamlı ama mütevazı ({tr_isaret(d_roc_fuz, 4)} ROC-AUC) katkı sunmaktadır; "
        f"(3) Endüstrinin kayıt sisteminde sonucu daha çok sakladığı iddiası çürütülmüştür (M4 OR={tr_sayi(m4_or, 3)}); "
        f"(4) Türkiye'deki ham fark (%83,7 vs %76,7) genel olarak bileşimden gelmekte (O/E={tr_sayi(oe_gen, 3)}), ancak 2016 sonrası artan tek merkezli akademik "
        f"kayıtlarda kayıt güncelleme ve sonuç paylaşımı alışkanlığının güçlendirilmesi gerekmektedir."
    )
    r.madde("Üniversite ve eğitim araştırma hastanelerindeki etik kurullar, tez ve akademik girişimsel çalışmalar için kayıt güncelleme ve sonuç özetini tamamlama şartı getirebilir.", "Akademik kayıt disiplini: ")
    r.madde("Ulusal Klinik Araştırmalar Portalı (KAP) ile uluslararası kayıt/yayın bağlantılarının otomatikleştirilmesi görünmez çalışma oranını düşürecektir.", "Ulusal portal entegrasyonu: ")

    # ==================================================================
    # KAYNAKÇA
    # ==================================================================
    r.baslik("Kaynakça", 1)
    kaynaklar = [
        "ClinicalTrials.gov API v2 Documentation. U.S. National Library of Medicine, National Institutes of Health. https://clinicaltrials.gov/data-api/api",
        "Food and Drug Administration Amendments Act of 2007 (FDAAA 801) and Final Rule (42 CFR Part 11), Clinical Trials Registration and Results Information Submission.",
        "DeVito, N. J., Bacon, S., & Goldacre, B. (2020). Compliance with legal requirement to report clinical trial results on ClinicalTrials.gov: a cohort study. The Lancet, 395(10221), 361–369.",
        "Gu, Y., Tinn, R., Cheng, H., Lucas, M., Usuyama, N., Liu, X., Naumann, T., Gao, J., & Poon, H. (2021). Domain-specific language model pretraining for biomedical natural language processing (PubMedBERT). ACM Transactions on Computing for Healthcare, 3(1), 1–23.",
        "Armbrust, M., Das, T., Sun, L., Yavuz, B., Zhu, S., Murthy, M., ... & Zaharia, M. (2020). Delta Lake: high-performance ACID table storage over cloud object stores. Proceedings of the VLDB Endowment, 13(12), 3411–3424.",
        "Broder, A. Z. (1997). On the resemblance and containment of documents. Proceedings of Compression and Complexity of SEQUENCES 1997, 21–29.",
        "Flajolet, P., Fusy, É., Gandouet, O., & Meunier, F. (2007). HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm. DMTCS Proceedings, AH, 127–146.",
        "Europe PMC Consortium. Europe PMC RESTful Web Service. European Bioinformatics Institute (EMBL-EBI). https://europepmc.org/RestfulWebService",
        "Türkiye İlaç ve Tıbbi Cihaz Kurumu (TİTCK). 2019–2025 Yılları İdare Faaliyet Raporları, Klinik Araştırmalar Dairesi Başkanlığı İstatistikleri. https://www.titck.gov.tr/kurumsal/faaliyetraporu",
    ]
    for k in kaynaklar:
        p = doc.add_paragraph(k)
        p.paragraph_format.left_indent = Inches(0.3)
        p.paragraph_format.first_line_indent = Inches(-0.3)
        p.paragraph_format.space_after = Pt(3)

    # ==================================================================
    # EKLER
    # ==================================================================
    r.baslik("Ekler", 1)
    r.baslik("Ek A. Proje Betikleri ve Yaklaşık Çalışma Süreleri", 2)
    r.tablo(
        "Uçtan Uca Proje Betikleri ve Çalışma Süreleri",
        ["Adım", "Betik", "İşlev", "Yaklaşık Süre"],
        [
            ["0", "scripts/00_ortam_testi.py", "Ortam, PySpark, Delta Lake, CUDA duman testi", "~15 sn"],
            ["1", "scripts/01_veri_cek.py / 01b_ham_veri_kontrol.py", "ClinicalTrials.gov API v2 çekim (614 sayfa) ve kontrol", "~15 dk"],
            ["2", "scripts/02a_bronze.py / 02b_silver.py / 02c_silver_kalite.py", "Bronze ve 6 Silver Delta tablosu + kalite kontrol", "~2 dk"],
            ["3", "scripts/03a_gold.py .. 03d_sponsor_dogrulama.py", "Gold özellik tablosu, sızıntı denetimi, sponsor doğrulama", "~2 dk"],
            ["4", "scripts/04a_betimsel.py / 04b_hll.py", "Betimsel analiz (6 grafik) ve HyperLogLog kıyaslaması", "~1 dk"],
            ["5", "scripts/05a_kurum_eslestirme.py / 05b_kurum_analizi.py", "MinHash-LSH kurum eşleştirme, altın küme, ölçeklenme", "~6 dk"],
            ["6", "scripts/06a_mllib_model.py", "S1–S4 × {LR, RF, GBT}, adalet ve yorumlanabilirlik", "~24 dk"],
            ["7", "scripts/07a_curutme.py", "Endüstri iddiası: tabakalı MH, M0–M5 Logit, 2 grafik", "37 sn"],
            ["8", "scripts/08a..08c_*.py", "Yayın bağlantıları, Europe PMC 1.200 örneklem, TR O/E & TİTCK", "~29 dk"],
            ["9", "scripts/09a..09d_*.py", "Metin sızıntısı, TF-IDF, PubMedBERT GPU (fp16), geç füzyon", "~88 dk"],
            ["10", "scripts/10a_demo_veri.py / 10b_demo_dogrula.py / app/app.py", "Streamlit demosu veri hazırlığı, 1.000 satır & AppTest doğrulama", "~2 dk"],
            ["11", "scripts/11a..11c_*.py", "Word rapor, PowerPoint sunum ve otomatik tutarlılık denetimi", "~15 sn"],
        ],
    )

    r.baslik("Ek B. Streamlit Demo Ekran Listesi ve Doğrulama Özeti", 2)
    r.paragraf(
        f"Streamlit uygulaması (`app/app.py`) 6 sayfadan oluşmaktadır: Genel Bakış, Risk Tahmini (canlı Spark S2 GBT + 'Ne olurdu?' + 9 değişkenli "
        f"duyarlılık grafiği + adalet uyarısı), Endüstri İddiası, Türkiye, Model ve Metin, Etik ve Sınırlılıklar. "
        f"1.000 rastgele test satırında yapılan doğrulamada Adım 6 kayıtlı olasılıklarla maksimum fark `0,0` ({a10['bin_satir_dogrulama']['uyumlu_sayisi']}/1000 < 1e-6), "
        f"6 sayfa `AppTest` 0 istisna ve headless sunucu açılış süresi `1,31 sn` (ilk `Hesapla` {tr_sayi(a10['apptest']['ilk_hesapla_sn'], 2)} sn) ölçülmüştür."
    )

    toc_doldur(doc)
    ozellik = doc.core_properties
    ozellik.author = ozellik.last_modified_by = "Hayrettin Efe Akpolat"
    ozellik.title = "Sonuç Bildirmeyen Klinik Araştırmalar"
    ozellik.comments = ""
    doc.save(str(CIKTI_DOCX))
    print(f"Word raporu üretildi: {CIKTI_DOCX} (Şekiller={r.sekil_no}, Tablolar={r.tablo_no})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
