# Sonuç Bildirmeyen Klinik Araştırmalar

**ClinicalTrials.gov API v2** üzerinden indirilen **613.799** klinik araştırmanın tamamını **PySpark 3.5.3 + Delta Lake 3.2.1** Medallion mimarisinde işleyen, sonuç bildirmeme (yayın/kayıt yanlılığı) riskini **Spark MLlib** ve **PubMedBERT (PyTorch CUDA)** modelleriyle öngören, Türkiye'yi uluslararası bağlamda dolaylı standartlaştırma ve **Europe PMC** yayın taramasıyla karşılaştıran uçtan uca Büyük Veri bitirme projesi.

---

## Araştırma Soruları ve Tek Cümlelik Yanıtlar

1. **Kayıt anındaki özelliklerle sonuç bildirmeme öngörülebilir mi ve zamansal veri sızıntısı skoru ne kadar şişirir?**
   Evet; yalnız kayıt anında bilinen özelliklerle kurulan **S2 GBT** modeli test kümesinde (`N = 56.306`) **0,881** ROC-AUC'ye ulaşırken, gelecekten sızan alanların eklenmesi (**S3**) skoru yapay biçimde **0,917**'ye şişirir ve yalnız sızıntı özellikleriyle kurulan **S4** modeli bile **0,740** ROC-AUC üretir.

2. **Endüstri destekli çalışmaların sonuçlarını daha çok sakladığı yönündeki yaygın kanı kayıt verisiyle destekleniyor mu?**
   Hayır; ClinicalTrials.gov'a sonuç girişi açısından endüstri destekli çalışmalar tüm karıştırıcılar (faz, yıl, örneklem, ABD/FDA yetki alanı, durum) kontrol edildiğinde daha az değil daha fazla sonuç bildirmektedir (**M4 OR = 0,407**; ABD dışı **OR = 0,167**, ABD içi **OR = 0,758**).

3. **Türkiye'deki klinik araştırmaların sonuç bildirmeme oranı dünyadan gerçekten farklı mı?**
   Ham fark (**%83,7** vs **%76,7**) büyük ölçüde çalışma bileşiminden (ABD dışı ve akademik ağırlık) kaynaklanır; dolaylı standartlaştırma sonrası genel **O/E = 0,986** ve çok değişkenli kontrollü **OR = 1,06** istatistiksel olarak anlamsızdır, ancak 2020–2023 döneminde tavan etkisi altında olasılık farkı küçük kalsa da (**O/E = 1,015**) odds ölçeğinde ayrışma (**OR = 2,89**) ve hiç güncellenmeyen kayıtların payında (**%38,5** vs **%19,2**) belirgin yüksek seyir gözlenir.

4. **Klinik araştırma metinlerinden (başlık ve özet) ince ayarlı PubMedBERT ile elde edilen temsil, yapısal tablo modeline ek bilgi katar mı?**
   Evet; maskelenmiş metin üzerinde tek başına **0,8253** ROC-AUC elde eden PubMedBERT, yapısal GBT ile geç birleştirildiğinde **+0,0078** ROC-AUC ve **+0,0143** PR-AUC (bildirildi) düzeyinde istatistiksel olarak anlamlı (`p < 0,001`) ancak küçük bir artış sağlar.

---

## Temel Bulgular Özeti

| Boyut / Deney | Kapsam / Model | Temel Ölçüt | Sonuç |
| :--- | :--- | :--- | :--- |
| Veri Hacmi | Ham çekim → Olgun → Etiketli → Test | Çalışma sayısı | **613.799** → 259.009 → **213.739** → **56.306** |
| Temiz Yapısal Model (S2) | Spark MLlib GBT (`kayit >= 2019`) | Test ROC-AUC / PR-AUC (bild.) | **0,881** / 0,582 |
| Sızıntı Ablasyonu (S3 / S4) | S3 (+sızıntı) / S4 (yalnız sızıntı) | Test ROC-AUC | **0,917** / **0,740** |
| Metin & Geç Birleşim | PubMedBERT (maskeli) → GBT + BERT | Test ROC-AUC / ΔROC-AUC | **0,8253** / **+0,0078** (`p < 0,001`) |
| Endüstri İddiası Çürütmesi | M4 (tam kontrol) / M5 (ABD dışı / ABD) | Odds Oranı (OR) | **0,407** / **0,167** / **0,758** |
| Türkiye Karşılaştırması | Ham oran / O/E / Kontrollü OR | % Kayıp / O/E / OR | **%83,7** vs **%76,7** / **0,986** / **1,06** |
| Yayın Taraması (Europe PMC) | 1.200 çalışmalık katmanlı örneklem | Düzeltilmiş gerçek kayıp (TR / Dünya) | %52,4 vs %38,5 |
| Kurum Eşleştirme (MinHash-LSH) | 17.446 → 6.561 kanonik kurum | Altın küme F1 (önce → sonra) | 0,387 → 0,917 |

---

## Sistem Mimarisi

```mermaid
flowchart LR
    API["ClinicalTrials.gov API v2<br/>613.799 çalışma"] --> RAW["Ham JSONL.gz<br/>data/raw/"]
    RAW --> BRONZE["Delta Bronze<br/>bronze_studies"]
    BRONZE --> SILVER["Delta Silver<br/>studies · sites · conditions<br/>interventions · references"]
    SILVER --> GOLD["Delta Gold<br/>gold_features<br/>213.739 etiketli"]
    SILVER --> LSH["Spark MLlib<br/>MinHash-LSH<br/>Kurum Eşleştirme"]
    GOLD --> HLL["HyperLogLog<br/>& Betimsel Analiz"]
    GOLD --> MLLIB["Spark MLlib<br/>LR · RF · GBT<br/>S1–S4 Ablasyon"]
    GOLD --> CUR["İstatistiksel Çürütme<br/>M1–M5 · Mantel–Haenszel"]
    GOLD --> TR["Türkiye Köprüsü<br/>O/E · Europe PMC · TİTCK"]
    GOLD --> BERT["PyTorch CUDA<br/>PubMedBERT + Geç Birleşim"]
    MLLIB --> DEMO["Streamlit Demo<br/>app/app.py"]
    TR --> DEMO
    BERT --> DEMO
    MLLIB --> TESLIM["Rapor.docx & Sunum.pptx<br/>teslim/"]
    TR --> TESLIM
    BERT --> TESLIM
```

---

## Klasör Yapısı

```text
.
├── app/
│   ├── app.py                   # 6 sayfalı etkileşimli Streamlit uygulaması
│   └── tahmin_motoru.py         # Spark MLlib S2 GBT tembel yükleme ve tahmin motoru
├── data/
│   ├── etiket/                  # Altın etiket kümeleri ve Europe PMC örneklem CSV'leri
│   └── titck/                   # TİTCK yıllık başvuru CSV özeti (PDF'ler repo dışı)
├── durum/
│   └── adim-00.md .. adim-10.md # Her adımın ayrıntılı doğrulama ve bulgu raporları
├── reports/
│   └── figures/                 # 21 adet yayın kalitesinde PNG grafik (01..21)
├── scripts/
│   ├── spark_oturum.py          # Ortak PySpark + Delta Lake oturum yapılandırması
│   ├── 00_ortam_testi.py ..     # Uçtan uca yeniden üretim betikleri
│   └── 11c_teslim_kontrol.py    # Rapor, sunum ve README tutarlılık denetimi
├── teslim/
│   ├── Rapor.docx               # Tam akademik bitirme raporu (21 şekil, 12 tablo)
│   └── Sunum.pptx               # 17 slaytlık konuşmacı notlu savunma sunumu
├── PLAN.md                      # Proje yol haritası ve adım sonrası bulgu kayıtları
├── README.md                    # Bu belge
└── requirements.txt             # Python bağımlılıkları
```

---

## Kurulum

### Sistem Gereksinimleri

- **İşletim Sistemi:** Windows 11 (veya Linux/macOS uyarlanabilir)
- **Python:** 3.11.9
- **Java:** JDK 17 (`JAVA_HOME` tanımlı olmalı)
- **Hadoop / Winutils (Windows):** Hadoop 3.3.x `winutils.exe` (`HADOOP_HOME` tanımlı olmalı)
- **GPU (Adım 9 PubMedBERT için):** CUDA 12.4 destekli NVIDIA GPU (en az 6 GB VRAM; RTX 4050 üzerinde fp16 ile tepe kullanım 4.330 MB)

### Sanal Ortam ve Paket Kurulumu

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# Adım 9 (PubMedBERT) için CUDA destekli PyTorch:
pip install torch --index-url https://download.pytorch.org/whl/cu124
```

---

## Adım Adım Yeniden Üretim

> **Not:** `data/raw/`, `data/delta/`, `data/metin/`, `models/` ve `app/veri/` klasörleri büyük boyutları nedeniyle Git deposuna dahil edilmemiştir. Aşağıdaki sırayla tüm veri katmanları, modeller, grafikler ve teslim dosyaları sıfırdan yeniden üretilebilir. Aynı anda birden fazla Spark betiği çalıştırmayın.

| Adım | Betik | İşlev | Yaklaşık Süre |
| :--- | :--- | :--- | :--- |
| 0 | `scripts/00_ortam_testi.py` | Java, PySpark, Delta Lake, CUDA doğrulama | ~15 sn |
| 1 | `scripts/01_veri_cek.py` | ClinicalTrials.gov API v2 tam çekim (613.799 kayıt) | ~40 dk |
| 1b | `scripts/01b_ham_veri_kontrol.py` | Ham JSONL.gz bütünlük ve satır sayısı denetimi | ~30 sn |
| 2a–2c | `scripts/02a_bronze.py`, `02b_silver.py`, `02c_silver_kalite.py` | Delta Bronze ve 4 Silver tablo + kalite denetimi | ~6 dk |
| 3a–3d | `scripts/03a_gold.py`, `03b_sizinti_denetimi.py`, `03c_gold_kalite.py`, `03d_sponsor_dogrulama.py` | `gold_features`, katı sponsor geçmişi, sızıntı testi | ~5 dk |
| 4a–4b | `scripts/04a_betimsel.py`, `04b_hll.py` | Betimsel analizler, Grafikler 01–07, HLL karşılaştırması | ~3 dk |
| 5a–5b | `scripts/05a_kurum_eslestirme.py`, `05b_kurum_analizi.py` | MinHash-LSH Türkiye kurum eşleştirme, Grafikler 08–09 | ~4 dk |
| 6 | `scripts/06a_mllib_model.py` | Spark MLlib S1–S4 × {LR, RF, GBT} + adalet, Grafikler 10–14 | ~25 dk |
| 7 | `scripts/07a_curutme.py` | M1–M5 lojistik regresyon & Mantel–Haenszel, Grafikler 15–16 | ~2 dk |
| 8a–8c | `scripts/08a_yayin_baglantisi.py`, `08b_europepmc_orneklem.py`, `08c_turkiye_karsilastirma.py` | Yayın bağlantısı, Europe PMC taraması, TR O/E, Grafikler 17–19 | ~12 dk |
| 9a–9d | `scripts/09a_metin_hazirla.py`, `09b_tfidf_taban.py`, `09c_pubmedbert.py`, `09d_birlesim.py` | TF-IDF, PubMedBERT (CUDA fp16), geç birleşim, Grafikler 20–21 | ~45 dk |
| 10a–10b | `scripts/10a_demo_veri.py`, `10b_demo_dogrula.py` | Demo önbellek (`app/veri/`) üretimi ve doğrulama | ~2 dk |
| 11a–11c | `scripts/11a_rapor_word.py`, `11b_sunum.py`, `11c_teslim_kontrol.py` | Word raporu, PowerPoint sunumu ve tutarlılık denetimi | ~15 sn |

---

## Etkileşimli Streamlit Demosu

`10a_demo_veri.py` çalıştırılıp `models/s2_gbt_pipeline` hazırlandıktan sonra demo uygulaması şu komutla başlatılır:

```powershell
.\.venv\Scripts\streamlit.exe run app/app.py
```

Uygulama 6 sayfadan oluşur: **Genel Bakış**, **Risk Hesaplayıcı (Canlı S2 GBT)**, **Model ve Sızıntı Ablasyonu**, **Endüstri İddiası Çürütmesi**, **Türkiye Köprüsü** ve **Metin ve PubMedBERT**.

---

## Etik ve Yorum İlkeleri

- **Kurum ve kişi gizliliği:** Rapor, sunum, demo ve README çıktılarında kurum/sponsor sıralaması veya araştırmacı adı yer almaz; Türkiye kurum analizleri yalnız toplulaştırılmış kurum türü düzeyinde sunulur.
- **Odds oranı yorumu:** Yüksek taban oranlı dönemlerde (ör. 2020–2023) tavan etkisi nedeniyle odds oranı (OR) olasılık oranıyla karıştırılmamalı, her zaman gözlenen/beklenen oranı (O/E) ile birlikte okunmalıdır.
- **Kapsam sınırı:** Endüstri bulgusu ClinicalTrials.gov'a sonuç girişi ve bağlantılı yayın ölçütleri içindir; seçici sonuç bildirimi veya tüm yayın kanalları için genelleme yapılmaz.

---

## Teslim Çıktıları

- **Akademik Rapor:** `teslim/Rapor.docx`
- **Savunma Sunumu:** `teslim/Sunum.pptx`
- **Etkileşimli Demo:** `app/app.py`
- **Adım Günlükleri:** `durum/adim-00.md` – `durum/adim-10.md`
