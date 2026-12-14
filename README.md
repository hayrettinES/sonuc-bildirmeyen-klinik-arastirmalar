# Sonuç Bildirmeyen Klinik Araştırmalar

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.1-00ADD4)
![PyTorch](https://img.shields.io/badge/PyTorch-PubMedBERT-EE4C2C?logo=pytorch&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-demo-FF4B4B?logo=streamlit&logoColor=white)

Olgunlaşmış her dört klinik araştırmadan yaklaşık üçü, ClinicalTrials.gov'a sonucunu hiç girmiyor: ya erken bitiyor ya da sonuçsuz tamamlanıyor. Bu proje **613.799** araştırma kaydını işleyip üç şeyi soruyor: Hangileri kayboluyor? Bu, kayıt anında öngörülebilir mi? Türkiye'de durum farklı mı?

![Kayıt yılına göre sonuç bildirmeme oranı](reports/figures/01_kayit_yili_kayboldu.png)

**[Rapor (Word)](teslim/Rapor.docx)** · **[Sunum (PowerPoint)](teslim/Sunum.pptx)** · **[Demo](#demo)** · **[Kurulum](#kurulum)**

## Ne bulduk?

| Soru | Cevap |
| :--- | :--- |
| Kaybolma riski kayıt anında öngörülebilir mi? | **Evet.** Yalnız kayıt anında bilinen bilgilerle test ROC-AUC **0,881**. |
| Araştırmanın metni modele katkı sağlıyor mu? | **Evet, ama az.** PubMedBERT eklemek ROC-AUC'yi **+0,0078** artırıyor. |
| Endüstri sonuçları daha mı çok saklıyor? | **Bu veride hayır.** Endüstri çalışmaları akademik olanlardan daha az kayboluyor (OR **0,407**). |
| Türkiye'nin oranı dünyadan farklı mı? | **Ham oran yüksek (%83,7 – %76,7)**, ama benzer çalışmalarla karşılaştırınca genel fark kapanıyor (O/E **0,986**). |

### 1. Zaman sızıntısı tuzağı

ClinicalTrials.gov bir kaydın ilk halini değil, bugünkü halini verir. Örneğin geri çekilen çalışmaların %98,7'sinde katılımcı sayısı sonradan sıfıra çekilmiştir. Bu alanlar modele girerse skor **0,881'den 0,917'ye** çıkar, ama bu gerçek bir öngörü değildir. Sızıntılı alanlar tek başına bile **0,740** verir. Ana model bu alanları kullanmaz.

![Sızıntı ablasyonu](reports/figures/12_sizinti_ablasyonu.png)

### 2. "Endüstri daha çok saklıyor" iddiası

Faz, hastalık alanı, kayıt dönemi, ABD merkezi ve FDA kapsamı kontrol edildiğinde de iddia desteklenmiyor. Fark ABD dışında çok büyük (OR **0,167**), sonuç bildirmenin yasal zorunluluk olduğu ABD'de ise daha küçük (OR **0,758**).

![Endüstri odds oranları](reports/figures/15_curutme_forest.png)

> [!NOTE]
> Ölçülen şey ClinicalTrials.gov'a sonuç girilip girilmediğidir. Dergilerdeki yayın yanlılığı bu veriyle ölçülemez.

### 3. Türkiye

Türkiye'nin yüksek ham oranı çalışma bileşiminden geliyor. Kontrollü modelde genel fark anlamlı değil (OR **1,06**), ama dönemler farklı:

| Dönem | Gözlenen / beklenen (O/E) | Yorum |
| :--- | :---: | :--- |
| 2008–2015 | 0,811 | Benzer çalışmalardan daha iyi |
| 2016–2019 | 0,996 | Dünyayla aynı |
| 2020–2023 | 1,015 | Beklenenden 1,4 yüzde puan yüksek |

Son dönemde odds oranı 2,89'dur, ama bu Türkiye'de riskin o ölçüde büyük olduğu anlamına gelmez. Beklenen oran zaten %96 olduğu için küçük bir fark odds ölçeğinde büyük görünür (tavan etkisi).

Yayınlar da hesaba katıldığında fark sürüyor: ne kayıtta sonucu ne de yayını bulunan tamamlanmış çalışmaların tahmini oranı Türkiye'de %52,4, dünyada %38,5.

<details>
<summary><b>Model sonuçlarının tamamı</b> (test: 2019–2023 kayıtları, N = 56.306)</summary>

<br>

| Model | ROC-AUC | PR-AUC (bildirildi) |
| :--- | :---: | :---: |
| TF-IDF (yalnız metin) | 0,757 | 0,384 |
| PubMedBERT (yalnız metin) | 0,8253 | 0,449 |
| GBT (yalnız eğitim dönemi) | 0,860 | 0,536 |
| GBT + PubMedBERT | 0,868 | 0,550 |
| **GBT (eğitim + doğrulama dönemi), ana model** | **0,881** | **0,582** |

Metnin katkısı, aynı dönemle eğitilen iki modelin (0,860 ve 0,868) farkıdır. Fark 1.000 tekrarlı eşleştirilmiş bootstrap ile anlamlıdır (p < 0,001).

![Metin ablasyonu](reports/figures/20_metin_ablasyonu.png)

</details>

## Nasıl çalışıyor?

```mermaid
flowchart TD
    A["ClinicalTrials.gov API v2<br/>613.799 kayıt"] --> B["Delta Bronze<br/>ham kayıtlar"]
    B --> C["Delta Silver<br/>ilişkisel tablolar"]
    C --> D["Delta Gold<br/>213.739 etiketli çalışma"]
    C --> E["MinHash-LSH<br/>kurum adı eşleştirme"]
    D --> F["Spark MLlib<br/>LR, RF, GBT"]
    D --> G["PubMedBERT<br/>metin modeli"]
    D --> H["Endüstri ve Türkiye<br/>analizleri"]
    X["Europe PMC ve TİTCK"] --> H
    F --> I["Streamlit demosu"]
    G --> J["Rapor ve sunum"]
    F --> J
    H --> J
    E --> J
```

- **Etiket:** Erken sonlanan ya da tamamlanıp sonuç girilmeyen çalışma "kayboldu" sayılır. Durumu bilinmeyenler ana modelin dışındadır.
- **Evren:** 2008 sonrası kaydedilen ve sonuç bildirmek için en az 3 yılı olmuş girişimsel çalışmalar.
- **Zamansal bölme:** Eğitim 2008–2016, doğrulama 2017–2018, test 2019–2023.
- **MinHash-LSH:** Türkiye'deki 17.446 farklı kurum yazımı 6.561 kuruma indirildi (F1 0,917).
- **HyperLogLog:** Yaklaşık sayım kesin sayımla karşılaştırıldı. Bu veri boyutunda kesin sayım daha hızlı çıktı.

## Demo

Altı sayfalık Streamlit uygulamasında bir çalışma seçip riskini görebilir, faz ya da sponsor türü gibi bilgileri değiştirip tahminin nasıl değiştiğini deneyebilirsiniz.

```powershell
.\.venv\Scripts\streamlit.exe run app\app.py
```

Demo, önce aşağıdaki adımların çalıştırılmasını gerektirir. İlk hesaplama Spark açıldığı için bir dakikayı bulabilir, sonrakiler birkaç saniye sürer.

## Kurulum

Gerekenler: Windows 11, Python 3.11, JDK 17 ve PubMedBERT için en az 6 GB bellekli bir NVIDIA GPU. Hadoop 3.3.6'nın `winutils.exe` ve `hadoop.dll` dosyalarını `tools/hadoop/bin/` içine koyun.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# ya da sürümleri birebir kilitli ortam: pip install -r requirements-lock.txt --extra-index-url https://download.pytorch.org/whl/cu124
pip install torch --index-url https://download.pytorch.org/whl/cu124
```

<details>
<summary><b>Sonuçları baştan üretmek</b> (yaklaşık 3,5 saat)</summary>

<br>

Veri ve modeller boyutları nedeniyle depoda yok. Tüm adımları tek komutla çalıştırmak için `python calistir.py` (seçili adımlar: `python calistir.py 6 7 12a`). Betikler sırayla çalışır; aynı anda birden fazla Spark betiği çalıştırmayın.

| Adım | Betikler | Ne yapar? | Süre |
| :---: | :--- | :--- | :--- |
| 0 | `00` | Ortamı test eder | 15 sn |
| 1 | `01`, `01b` | Veriyi indirir ve denetler | 22 dk |
| 2 | `02a`–`02c` | Bronze ve Silver tabloları | 5 dk |
| 3 | `03a`–`03d` | Gold tablo ve sızıntı denetimi | 3 dk |
| 4 | `04a`, `04b` | Betimsel analiz ve HyperLogLog | 2 dk |
| 5 | `05a`, `05b` | Kurum eşleştirme | 29 dk |
| 6 | `06a` | MLlib modelleri | 24 dk |
| 7 | `07a` | Endüstri iddiası | 1 dk |
| 8 | `08a`–`08c` | Türkiye, Europe PMC ve TİTCK | 29 dk |
| 9 | `09a`–`09d` | TF-IDF, PubMedBERT ve füzyon | 88 dk |
| 10 | `10a`, `10b` | Demo verisi ve testi | 2 dk |
| 11 | `11a`–`11c` | Rapor, sunum ve tutarlılık denetimi | 15 sn |
| 12 | `12a`–`12e` | Kalite kuralları ve karantina, hata enjeksiyonu, MERGE ile idempotentlik, ölçek merdiveni, PubMedBERT'in `pandas_udf` ile çalıştırılması, SHA-256 ve açık veri | 5 dk |

Adım 10'dan önce, Adım 6'nın `models/` altına kaydettiği GBT modelini `models/s2_gbt_pipeline` adıyla kopyalayın.

</details>

## Klasörler

| Klasör | İçerik |
| :--- | :--- |
| [`scripts/`](scripts) | Veri hattı, modeller ve analizler |
| [`app/`](app) | Streamlit demosu |
| [`teslim/`](teslim) | Word raporu ve PowerPoint sunumu |
| [`reports/figures/`](reports/figures) | 21 grafik |
| [`durum/`](durum) | Her adımın ayrıntılı sonuçları |
| [`data/`](data) | Elle etiketlenen küçük örneklemler ve TİTCK özeti |
| [`reports/olcumler/`](reports/olcumler) | Adım 12 ölçümleri: kalite kuralları, ölçek merdiveni, `explain()` planları, SHA-256 listesi |
| [`acik_veri/`](acik_veri) | Toplulaştırılmış açık veri seti (CC BY 4.0) ve DCAT / schema.org metaverisi |
| [`tests/`](tests) | Birim testler (pytest) |
| [`MODEL_KARTI.md`](MODEL_KARTI.md) · [`GUNLUK.md`](GUNLUK.md) · [`DENEY_GUNLUGU.md`](DENEY_GUNLUGU.md) | Model kartı, çalışma günlüğü, deney günlüğü |

## Etik ve sınırlılıklar

> [!IMPORTANT]
> Model bir çalışma ya da kurum hakkında yargı vermez. Sonuç girilmemiş olması tek başına suistimal demek değildir, çünkü bildirim zorunluluğu ağırlıkla ABD'deki çalışmaları kapsar.

- Araştırmacı adları işlenmedi, kurumlar kaybolma oranına göre sıralanmadı.
- Model her grupta eşit derecede adil değil: sonucunu bildiren çalışmaları yanlışlıkla riskli sayma oranı ABD'de %10, ABD dışında %47. Bu yüzden yaptırım için kullanılmamalı.
- Europe PMC, Türkçe ulusal dergileri sınırlı kapsar. Türkiye'deki yayın kaybı olduğundan yüksek görünebilir.

## Lisans matrisi

| Kaynak | Lisans / koşul | Kullanım | Pakette |
| :--- | :--- | :--- | :--- |
| ClinicalTrials.gov API v2 | ABD federal kamu verisi; NLM kullanım koşulları (atıf) | Analiz, model eğitimi | Ham veri yok; SHA-256 listesi ve toplulaştırılmış özet |
| TİTCK faaliyet raporları | Kamu kurumu yayını; açık lisans belirtilmemiş | Tablolardaki sayılar | PDF yok; sayılar ve kaynak adresi |
| Europe PMC REST API | EMBL-EBI kullanım koşulları | Yayın varlığı sayımı | Çalışma başına sayımlar |
| PubMedBERT | MIT | İnce ayar ve çıkarım | Ağırlıklar yok |
| Apache Spark, Delta Lake | Apache 2.0 | Veri hattı | Bağımlılık |
| Türetilmiş açık veri (`acik_veri/`) | CC BY 4.0 | Toplulaştırılmış özet | Var, DCAT ve schema.org metaverisiyle |

## Testler

```powershell
python calistir.py test
```

27 birim test kalite kurallarını, zaman güvenli sponsor geçmişini, O/E hesabını ve teslim edilen ölçüm dosyalarını sınar; internet gerektirmez.

## Kaynaklar

[ClinicalTrials.gov API v2](https://clinicaltrials.gov/data-api/api) · [Europe PMC](https://europepmc.org/RestfulWebService) · [TİTCK faaliyet raporları](https://www.titck.gov.tr/kurumsal/faaliyetraporu) · [PubMedBERT](https://huggingface.co/microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext)

Büyük Veri Analizi dönem projesi (Kart 049), Aralık 2026. Sürdürülebilir Kalkınma Amaçları 3.b ve 9.5 ile ilişkilidir.
