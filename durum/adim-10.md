# Adım 10 Raporu — Etkileşimli Streamlit Demosu

**Tarih:** 2026-12-02  
**Betikler ve Uygulama:** `scripts/10a_demo_veri.py`, `scripts/10b_demo_dogrula.py`, `app/tahmin_motoru.py`, `app/app.py`  
**Model Kopyası:** `models/s2_gbt_pipeline` (`models/MLLIB_~3` klasörünün doğrulanmış kopyası; son aşama `GBTClassificationModel`, `maxIter=100`, `maxDepth=5`, `featuresCol=ham_ozellikler`)  
**Demo Veri Dizini:** `app/veri/` (`.gitignore` içinde, commit dışı)

---

## 1. Üretilen Dosyalar

- **Model doğrulama ve kopyalama:** `models/` altındaki 3 klasör metadata üzerinden incelendi (`MLLIB_~1` = LR, `MLLIB_~2` = RF, **`MLLIB_~3` = S2 GBT `maxIter=100, maxDepth=5`**). `MLLIB_~3` taşınmadan/silinmeden `models/s2_gbt_pipeline` altına kopyalandı.
- **`scripts/10a_demo_veri.py`** (`60,12 sn`): Önceki adımların Delta/JSON çıktılarından yeniden hesaplama yapmadan `app/veri/` dosyalarını üretir:
  - `test_ozellik.parquet` (`56.306` satır × `88` sütun: `nctId`, `briefTitle`, `etiket`, `etiket_uclu`, `has_tr_site`, tüm S2 girdi sütunları, Adım 6 `p_mllib_s2` ve Adım 9 füzyon olasılıkları — sponsor/kurum/araştırmacı adı **yoktur**).
  - `varsayilanlar.json` (eğitim bölümünden `13` kategorik mod + izinli değerler, `65` sayısal medyan/min/maks).
  - `gbt_onem_ilk20.csv` (S2 GBT `featureImportances` değerlerinin one-hot kırılımları ana sütunda toplanarak ilk 20), `yil_trendi.csv`, `etiket_dagilimi.csv`, `ozet_veriler.json`.
- **`app/tahmin_motoru.py`**: SparkSession (`driver_memory=2g`) ve `models/s2_gbt_pipeline` yükleyici, açık `StructType` şemalı tekil/toplu olasılık hesaplama ve 9 değişkenli tek-seferde duyarlılık (`duyarlilik_hesapla`) motoru.
- **`app/app.py`**: 6 sayfalık Türkçe Streamlit arayüzü; Spark ve model `st.cache_resource` ile **yalnız kullanıcı ilk kez "Hesapla"ya bastığında** açılır.
- **`.gitignore`**: `app/veri/` eklendi (`data/` ve `models/` zaten hariç).

---

## 2. Sayfa Listesi (`app/app.py`)

1. **Genel Bakış:** Ana proje sayıları (`613.799` ham çalışma, `259.009` olgun evren, `213.739` etiketli, `0,8812` S2 GBT ROC-AUC), etiket tanımı, `01_kayit_yili_kayboldu.png`, bölge × üçlü etiket ve yıl trend tabloları.
2. **Risk Tahmini (Ana Demo):**
   - Test setinden (`N=56.306`) filtreli veya doğrudan NCT kimliğiyle seçim (`briefTitle`, kayıtlı S2 GBT olasılığı, gerçek etiket, eşik `τ = %80`, risk sınıfı, Adım 9 füzyon karşılaştırması) + **"Yeni Kayıt (Varsayılanlarla)"** modu.
   - **"Ne Olurdu?" senaryo formu:** Faz, sponsor sınıfı, randomizasyon, maskeleme, birincil amaç, ülke bayrakları (`has_us_site`, `has_tr_site`, `tr_tek_ulke`), geriye dönük kayıt, DMC, FDA ilaç/cihaz düzenlemesi, kayıt yılı, işbirlikçi/sonlanım sayıları, sponsor geçmişi (önceki çalışma, bildirme oranı, geçmiş yok). *(Sızıntılı `sz_n_locations`/`sz_n_countries` alanlarının S2'de dışlandığı not olarak belirtilmiştir.)*
   - **"Hesapla (Spark S2 GBT)"** düğmesi: canlı Spark `PipelineModel` tahmini + tek değişken duyarlılık çubuk grafiği (`Δp` yüzde puan).
   - Zorunlu adalet/etik uyarı kutusu: *"Bu bir risk tahminidir, çalışma veya kurum hakkında yargı değildir; ABD dışı ve OTHER_GOV çalışmalarında yanlış pozitif oranı yüksektir."*
3. **Endüstri İddiası:** M0–M5 OR tablosu, Mantel–Haenszel birleşik OR (`0,360`), M5 ABD içi (`0,758`) vs ABD dışı (`0,167`), `15_curutme_forest.png`, `16_tabaka_farki.png`, sonuç ve kapsam uyarısı.
4. **Türkiye:** Ham oran vs dolaylı standardizasyon (`O/E`), dönem tablosu (`2008–2015: 0,811`, `2016–2019: 0,996`, `2020–2023: 1,015`), **Odds Oranı ve Tavan Etkisi** kutusu, Europe PMC düzeltilmiş gerçek tam kayıp (`TR %52,4` vs `Dünya %38,5`), TİTCK 2019–2025 tablosu, `17`–`19` grafikleri.
5. **Model ve Metin:** S1–S4 sızıntı ablasyonu tablosu + `12_sizinti_ablasyonu.png`, Adım 9 metin/füzyon ablasyonu + `20_metin_ablasyonu.png`, ana sütunda toplanmış ilk 20 GBT özellik önemi, alt grup adalet (FPR) tablosu.
6. **Etik ve Sınırlılıklar:** İsim gizleme ve kurum sıralamama kararı, yanlış pozitif eşitsizliği (`OTHER_GOV` `0,941`, ABD dışı `0,469` vs ABD `0,102`), SDG 3.b / 9.5 bağlantısı, temel sınırlılıklar ve `14_alt_grup_performans.png`.

---

## 3. Çalıştırma Komutları

```powershell
# 1) Demo verilerini üret (tek sefer, Spark)
.\.venv\Scripts\python.exe scripts\10a_demo_veri.py

# 2) Uygulamayı başlat
.\.venv\Scripts\streamlit.exe run app\app.py

# 3) Otomatik doğrulamayı çalıştır (1.000 satır + AppTest)
.\.venv\Scripts\python.exe scripts\10b_demo_dogrula.py
```

---

## 4. Zorunlu Doğrulama Çıktıları (`scripts/10b_demo_dogrula.py` & Headless Test)

1. **1.000 Rastgele Test Satırı Birebir Olasılık Eşleşmesi (`seed=42`):**
   - Kullanılan fonksiyon: `app.tahmin_motoru.olasilik_hesapla()` (demoda çalışan kodun birebir aynısı).
   - Karşılaştırılan hedef: Adım 6 `data/delta/tahmin_test_mllib` (`S2`).
   - Sonuç: **`max |fark| = 0,0`**, **`ort |fark| = 0,0`**, **`< 1e-6` uyumlu: `1.000 / 1.000`** (süre: `40,83 sn`).
2. **`streamlit.testing.v1.AppTest` (6 Sayfa + Canlı Hesapla):**
   - İlk sayfa açılışı (Spark başlamadan): **`2,70 sn`** (0 istisna).
   - Sayfa geçiş süreleri (tamamı 0 istisna): `Genel Bakış (0,08 sn)`, `Risk Tahmini (0,09 sn)`, `Endüstri İddiası (0,12 sn)`, `Türkiye (0,11 sn)`, `Model ve Metin (0,61 sn)`, `Etik ve Sınırlılıklar (0,08 sn)`.
   - `Risk Tahmini` → `NCT03791918` → **"Hesapla"** ilk çalıştırma: **`28,06 sn`** (ilk SparkSession + `PipelineModel` yükleme + 9 senaryolu duyarlılık dahil; uygulama içi ölçüm `27,20 sn`), dönen tahmin **`%93,72`** (`Yüksek Risk`), 0 istisna.
3. **Headless Sunucu Açılış Testi (`streamlit run app/app.py --server.headless true --server.port 8509`):**
   - `/_stcore/health` `200 OK` açılış süresi: **`1,31 sn`** (ardından temiz kapatıldı).
