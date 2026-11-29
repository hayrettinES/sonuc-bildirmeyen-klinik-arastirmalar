# Adım 3 Durum Raporu — Etiket, Olgunluk Filtresi, Gold Özellik Tablosu ve Sızıntı Denetimi

> **Revizyon 1 (Adım 3 sonrası düzeltmeler):**
> 1. **Katı sponsor geçmişi (`A1`):** Bir $j$ çalışmasının değerlendirilen $i$ çalışmasının kayıt anında gerçekten kayıtlı olması şartı eklendi (`olgunluk` olayı $\max(\text{olgun}_j, \text{kayıt}_j)$, `bildirim` olayı $\max(\text{olgun}_j, \text{sonuç}_j, \text{kayıt}_j)$ gününe kaydırıldı; böylece kendini dışlama düzeltmesine de gerek kalmadı). `sponsor_onceki_bildirme_orani` yuvarlanmadan tam `double` olarak saklandı.
> 2. **Kaba kuvvet doğrulama (`A4`, `scripts/03d_sponsor_dogrulama.py`):** `gold_features`'tan rastgele `3.000` çalışmada kaba kuvvet self-join ile karşılaştırıldı → **`0` uyuşmazlık** (`sponsor_onceki_calisma`: 0, `sponsor_onceki_bildirme_orani` tolerans `1e-6`: 0, `sponsor_gecmis_yok`: 0).
> 3. **Kayıttan sonra ≥ 3 yıl filtresi (`A2`):** `study_first_submit_date <= 2023-11-27` filtresi eklendi; 2023 sonu ve 2024–2026'da geriye dönük kaydedilmiş `4.333` çalışma (`263.342 → 259.009`) dışlandı.
> 4. **Yeni güvenli özellikler (`A3`):** `geriye_donuk_kayit` (`study_first_submit_date > start_date`) ve `baslangic_bos` (`start_date IS NULL`) eklendi (toplam **95 sütun**).

- **Tarih:** 2026-11-29
- **Genel Durum:** **TAMAMLANDI (Revizyon 1 doğrulandı)**
- **Çıktı Tablosu:** `data/delta/gold_features` — **259.009 satır × 95 sütun**, **621,57 MB** (Delta v0+v1 geçmişi dâhil)
- **Yöntem:** Tamamı yerel PySpark SQL ifadeleri (Python UDF kullanılmadı).
- **MeSH Kategori Doğrulaması:** Hedeflenen 23 üst düzey MeSH kategorisinin **tamamı (23/23)** veride birebir yazımıyla eşleşti.

---

## 1. Evren Hunisi

| Aşama | Kalan Satır | Önceki Aşamadan Oran (%) |
| --- | ---: | ---: |
| 0. Tüm `silver_studies` | 613.799 | 100,00% |
| 1. `studyType == INTERVENTIONAL` | 468.448 | 76,32% |
| 2. `overallStatus ∈ {COMPLETED, TERMINATED, WITHDRAWN, SUSPENDED, UNKNOWN}` | 376.860 | 80,45% |
| 3. `study_first_submit_date >= 2008-01-01` (FDAAA sonrası) | 335.431 | 89,01% |
| 4. Olgunluk: `coalesce(primary_completion_date, completion_date, start_date) <= 2023-11-27` | 263.342 | 78,51% |
| 5. `study_first_submit_date <= 2023-11-27` (kayıttan sonra ≥ 3 yıl) | **259.009** | 98,35% |

---

## 2. Etiket Dağılımları (`etiket_uclu`, `etiket` ve `UNKNOWN`)

> Yüzdeler `bildirildi`, `erken_sonlanma`, `sonucsuz_tamamlanma` ve `kayboldu` için etiketli ($N_{\text{etiketli}}$) payda üzerinden; `UNKNOWN (%)` toplam evren satırı üzerinden verilmiştir.

### a) Tüm Evren ve Zamansal Bölüm (`bolum`) Bazında

| Grup | Toplam | Etiketli | Bildirildi (0) | Erken Sonl. (1) | Sonuçsuz Tam. (2) | Kayboldu (%) | `UNKNOWN` | `UNKNOWN` (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **TÜM EVREN** | 259.009 | 213.739 | 49.446 (23,13%) | 31.923 (14,94%) | 132.370 (61,93%) | **76,87%** | 45.270 | 17,48% |
| `egitim` (≤ 2016) | 143.128 | 125.026 | 33.416 (26,73%) | 19.384 (15,50%) | 72.226 (57,77%) | **73,27%** | 18.102 | 12,65% |
| `dogrulama` (2017–2018) | 40.580 | 32.407 | 7.257 (22,39%) | 5.098 (15,73%) | 20.052 (61,88%) | **77,61%** | 8.173 | 20,14% |
| `test` (2019–2023) | 75.301 | 56.306 | 8.773 (15,58%) | 7.441 (13,22%) | 40.092 (71,20%) | **84,42%** | 18.995 | 25,23% |

### b) `has_tr_site` ve `has_us_site` Bazında

| Grup | Toplam | Etiketli | Bildirildi (0) | Erken Sonl. (1) | Sonuçsuz Tam. (2) | Kayboldu (%) | `UNKNOWN` | `UNKNOWN` (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `has_tr_site = False` | 251.425 | 207.230 | 48.385 (23,35%) | 31.651 (15,27%) | 127.194 (61,38%) | **76,65%** | 44.195 | 17,58% |
| `has_tr_site = True` | 7.584 | 6.509 | 1.061 (16,30%) | 272 (4,18%) | 5.176 (79,52%) | **83,70%** | 1.075 | 14,17% |
| `has_us_site = False` | 169.383 | 128.147 | 14.281 (11,14%) | 15.079 (11,77%) | 98.787 (77,09%) | **88,86%** | 41.236 | 24,34% |
| `has_us_site = True` | 89.626 | 85.592 | 35.165 (41,08%) | 16.844 (19,68%) | 33.583 (39,24%) | **58,92%** | 4.034 | 4,50% |

### c) `lead_sponsor_class` Bazında

| Sponsor Sınıfı | Toplam | Etiketli | Bildirildi (0) | Erken Sonl. (1) | Sonuçsuz Tam. (2) | Kayboldu (%) | `UNKNOWN` | `UNKNOWN` (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `OTHER` | 176.911 | 139.251 | 22.819 (16,39%) | 20.628 (14,81%) | 95.804 (68,80%) | 83,61% | 37.660 | 21,29% |
| `INDUSTRY` | 69.390 | 64.698 | 23.947 (37,01%) | 9.855 (15,23%) | 30.896 (47,75%) | 62,99% | 4.692 | 6,76% |
| `OTHER_GOV` | 6.323 | 4.032 | 170 (4,22%) | 360 (8,93%) | 3.502 (86,86%) | 95,78% | 2.291 | 36,23% |
| `FED` | 2.302 | 2.082 | 1.090 (52,35%) | 303 (14,55%) | 689 (33,09%) | 47,65% | 220 | 9,56% |
| `NIH` | 2.211 | 2.184 | 1.012 (46,34%) | 511 (23,40%) | 661 (30,27%) | 53,66% | 27 | 1,22% |
| `NETWORK` | 1.487 | 1.208 | 326 (26,99%) | 223 (18,46%) | 659 (54,55%) | 73,01% | 279 | 18,76% |
| `INDIV` | 326 | 252 | 72 (28,57%) | 43 (17,06%) | 137 (54,37%) | 71,43% | 74 | 22,70% |
| `UNKNOWN` | 57 | 30 | 10 (33,33%) | 0 (0,00%) | 20 (66,67%) | 66,67% | 27 | 47,37% |
| `AMBIG` | 2 | 2 | 0 (0,00%) | 0 (0,00%) | 2 (100,00%) | 100,00% | 0 | 0,00% |

---

## 3. Kayıt Yılına Göre Kayboldu Oranı (2008–2023)

| Kayıt Yılı | Toplam | Etiketli | Kayboldu | Kayboldu (%) | `UNKNOWN` | Bölüm |
| ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 2008 | 13.751 | 12.748 | 8.972 | 70,38% | 1.003 | Eğitim |
| 2009 | 13.466 | 12.246 | 8.536 | 69,70% | 1.220 | Eğitim |
| 2010 | 13.593 | 12.189 | 8.648 | 70,95% | 1.404 | Eğitim |
| 2011 | 13.956 | 12.430 | 9.024 | 72,60% | 1.526 | Eğitim |
| 2012 | 15.201 | 13.448 | 9.873 | 73,42% | 1.753 | Eğitim |
| 2013 | 15.969 | 13.881 | 10.224 | 73,65% | 2.088 | Eğitim |
| 2014 | 18.110 | 15.660 | 11.725 | 74,87% | 2.450 | Eğitim |
| 2015 | 18.622 | 15.675 | 11.764 | 75,05% | 2.947 | Eğitim |
| 2016 | 20.460 | 16.749 | 12.844 | 76,69% | 3.711 | Eğitim |
| 2017 | 20.426 | 16.436 | 12.679 | 77,14% | 3.990 | Doğrulama |
| 2018 | 20.154 | 15.971 | 12.471 | 78,09% | 4.183 | Doğrulama |
| 2019 | 19.274 | 14.648 | 11.788 | 80,48% | 4.626 | Test |
| 2020 | 19.492 | 14.561 | 11.982 | 82,29% | 4.931 | Test |
| 2021 | 17.650 | 12.934 | 10.994 | 85,00% | 4.716 | Test |
| 2022 | 12.591 | 9.117 | 8.064 | 88,45% | 3.474 | Test |
| 2023 | 6.294 | 5.046 | 4.705 | 93,24% | 1.248 | Test |

---

## 4. Sızıntı Denetimi (`scripts/03b_sizinti_denetimi.py`) ve Sponsor Doğrulaması (`scripts/03d_sponsor_dogrulama.py`)

### a) Sponsor Geçmişi Kaba Kuvvet Doğrulaması (`3.000` Rastgele Çalışma)

| Kontrol | Uyuşmazlık | Durum |
| --- | ---: | :---: |
| `sponsor_onceki_calisma` (tam eşitlik) | `0` | **GEÇTİ** |
| `sponsor_onceki_bildirme_orani` (tolerans `1e-6`, `NULL` eşleşmesi dâhil) | `0` | **GEÇTİ** |
| `sponsor_gecmis_yok` (tam eşitlik) | `0` | **GEÇTİ** |

### b) Merkez Sızıntısı Testi (`overallStatus × sz_n_locations`)

| `overallStatus` | Toplam | `n_locations == 0` | `n_locations == 0` (%) | Medyan | Ortalama | P90 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `COMPLETED` | 181.816 | 13.039 | 7,17% | 1 | 6,54 | 10 |
| `UNKNOWN` | 45.270 | 6.780 | 14,98% | 1 | 1,72 | 2 |
| `TERMINATED` | 21.822 | 704 | 3,23% | 1 | 9,52 | 18 |
| **`WITHDRAWN`** | **9.597** | **3.228** | **33,64%** | **1** | **1,37** | **2** |
| `SUSPENDED` | 504 | 18 | 3,57% | 1 | 2,41 | 4 |

**Yorum:** `WITHDRAWN` çalışmaların **%33,64'ünde** `n_locations == 0` (`COMPLETED`: %7,17, `TERMINATED`: %3,23). Geri çekilen çalışmalar merkezler açılmadan durdurulduğu ve devam eden çalışmalara zamanla yeni merkezler eklendiği için `n_locations` / `n_countries` kayıt sonrası sızıntı taşır ve `sz_` grubunda tutulur.

### c) Tek Değişkenli ROC-AUC Sıralaması (Eğitim → Test, İlk 25 Özellik)

Eğitim ($N = 125.026$, kayboldu `%73,27`) üzerinde hesaplanan hedef ortalaması kodlamasıyla test ($N = 56.306$, kayboldu `%84,42`) üzerinde ölçülen `max(AUC, 1 - AUC)`:

| Sıra | Özellik | Grup | Tür | `max(AUC, 1−AUC)` | Ham AUC | Durum |
| ---: | --- | --- | --- | ---: | ---: | :---: |
| 1 | `sponsor_onceki_bildirme_orani` | güvenli | sayısal | **0,7962** | 0,2038 | **ŞÜPHELİ (>0,75)** |
| 2 | `has_us_site` | güvenli | kategorik/bayrak | **0,7583** | 0,7583 | **ŞÜPHELİ (>0,75)** |
| 3 | `sz_last_update_yil` | sızıntılı | sayısal | 0,7374 | 0,2626 | Sızıntılı |
| 4 | `is_fda_regulated_drug` | güvenli | kategorik/bayrak | 0,6601 | 0,6601 | Temiz |
| 5 | `sz_n_locations` | sızıntılı | sayısal | 0,6468 | 0,3532 | Sızıntılı |
| 6 | `uygunluk_uzunlugu` | güvenli | sayısal | 0,6429 | 0,3571 | Temiz |
| 7 | `lead_sponsor_class` | güvenli | kategorik/bayrak | 0,6416 | 0,6416 | Temiz |
| 8 | `faz_yok` | güvenli | kategorik/bayrak | 0,6168 | 0,6168 | Temiz |
| 9 | `geriye_donuk_kayit` | güvenli | kategorik/bayrak | 0,6131 | 0,6131 | Temiz |
| 10 | `sponsor_onceki_calisma` | güvenli | sayısal | 0,6120 | 0,3880 | Temiz |
| 11 | `ipd_sharing` | güvenli | kategorik/bayrak | 0,6012 | 0,6012 | Temiz |
| 12 | `responsible_party_type` | güvenli | kategorik/bayrak | 0,5996 | 0,5996 | Temiz |
| 13 | `sz_enrollment_count` | sızıntılı | sayısal | 0,5880 | 0,4120 | Sızıntılı |
| 14 | `mt_DRUG` | güvenli | kategorik/bayrak | 0,5847 | 0,5847 | Temiz |
| 15 | `sz_n_countries` | sızıntılı | sayısal | 0,5801 | 0,4199 | Sızıntılı |
| 16 | `kayit_yili` | güvenli | sayısal | 0,5786 | 0,5786 | Temiz |
| 17 | `sz_planlanan_sure_ay` | sızıntılı | sayısal | 0,5756 | 0,4244 | Sızıntılı |
| 18 | `is_fda_regulated_device` | güvenli | kategorik/bayrak | 0,5671 | 0,5671 | Temiz |
| 19 | `mt_OTHER` | güvenli | kategorik/bayrak | 0,5668 | 0,5668 | Temiz |
| 20 | `ana_alan` | güvenli | kategorik/bayrak | 0,5650 | 0,5650 | Temiz |
| 21 | `n_collaborators` | güvenli | sayısal | 0,5607 | 0,4393 | Temiz |
| 22 | `faz_2` | güvenli | kategorik/bayrak | 0,5601 | 0,5601 | Temiz |
| 23 | `n_secondary_outcomes` | güvenli | sayısal | 0,5533 | 0,4467 | Temiz |
| 24 | `yas_max_bos` | güvenli | kategorik/bayrak | 0,5518 | 0,5518 | Temiz |
| 25 | `max_age_yil` | güvenli | sayısal | 0,5513 | 0,4487 | Temiz |

**`ŞÜPHELİ` İşaretlenen 2 Güvenli Özellik:**
1. **`sponsor_onceki_bildirme_orani` (`AUC = 0,7962`):** Katı zaman-güvenli tanımı kaba kuvvet self-join ile 3.000 çalışmada 0 uyuşmazlıkla doğrulandı; yüksek AUC, kurumsal bildirim sürekliliğini yansıtır.
2. **`has_us_site` (`AUC = 0,7583`):** FDAAA yasal bildirim yükümlülüğünün doğrudan sonucudur (ABD merkezli: `%41,08` bildirim vs ABD dışı: `%11,14`).

---

## 5. Hastalık Alanı (`ha_*`) Kapsamaları ve `ana_alan` Dağılımı ($N = 259.009$)

### a) `ha_*` Bayrak Kapsamaları

| Bayrak | Çalışma Sayısı | Kapsama (%) | Bayrak | Çalışma Sayısı | Kapsama (%) |
| --- | ---: | ---: | --- | ---: | ---: |
| `ha_pathological_conditions` | 60.481 | 23,35% | `ha_endocrine` | 15.745 | 6,08% |
| `ha_neoplasms` | 39.154 | 15,12% | `ha_female_urogenital_preg` | 14.383 | 5,55% |
| `ha_nervous_system` | 29.773 | 11,49% | `ha_musculoskeletal` | 11.739 | 4,53% |
| `ha_cardiovascular` | 24.210 | 9,35% | `ha_hemic_lymphatic` | 11.001 | 4,25% |
| `ha_nutritional_metabolic` | 23.763 | 9,17% | `ha_congenital_neonatal` | 8.927 | 3,45% |
| `ha_respiratory` | 22.136 | 8,55% | `ha_wounds_injuries` | 7.317 | 2,82% |
| `ha_urogenital` | 21.013 | 8,11% | `ha_eye` | 6.408 | 2,47% |
| `ha_mental` | 20.724 | 8,00% | `ha_stomatognathic` | 5.434 | 2,10% |
| `ha_infections` | 20.223 | 7,81% | `ha_chemically_induced` | 4.080 | 1,58% |
| `ha_immune` | 18.886 | 7,29% | `ha_otorhinolaryngologic` | 3.292 | 1,27% |
| `ha_digestive` | 18.494 | 7,14% | `ha_environmental` | 14 | 0,01% |
| `ha_skin_connective` | 15.753 | 6,08% | | | |

### b) `ana_alan` Dağılımı (İlk 15 + Kalanlar)

| `ana_alan` | Çalışma Sayısı | Oran (%) |
| --- | ---: | ---: |
| `BILINMIYOR` | 64.496 | 24,90% |
| `Neoplasms` | 39.154 | 15,12% |
| `Nervous System Diseases` | 22.607 | 8,73% |
| `Cardiovascular Diseases` | 22.317 | 8,62% |
| `Infections` | 17.828 | 6,88% |
| `Mental Disorders` | 14.230 | 5,49% |
| `Pathological Conditions, Signs and Symptoms` | 12.289 | 4,74% |
| `Nutritional and Metabolic Diseases` | 9.443 | 3,65% |
| `Endocrine System Diseases` | 9.307 | 3,59% |
| `Respiratory Tract Diseases` | 8.117 | 3,13% |
| `Urogenital Diseases` | 7.431 | 2,87% |
| `Digestive System Diseases` | 6.082 | 2,35% |
| `Musculoskeletal Diseases` | 6.054 | 2,34% |
| `Eye Diseases` | 4.525 | 1,75% |
| `Immune System Diseases` | 3.986 | 1,54% |
| Diğer 7 alan toplamı | 11.143 | 4,30% |

---

## 6. Boş Oranları, `sponsor_gecmis_yok` ve Çalışma Süreleri

- **Boş (`NULL`) değeri olan sütunlar (diğer 87 sütunda `%0,00`):**
  - `etiket` / `etiket_uclu`: `45.270` (`%17,48` — `UNKNOWN` kayıtları)
  - `max_age_yil`: `107.558` (`%41,53`) — `yas_max_bos` bayrağı eklendi
  - `sponsor_onceki_bildirme_orani`: `43.466` (`%16,78`) — `sponsor_gecmis_yok == 1` (`43.466`, `%16,78`) ile birebir eşit
  - `min_age_yil`: `10.761` (`%4,15`) — `yas_min_bos` bayrağı eklendi
  - `sz_planlanan_sure_ay`: `1.188` (`%0,46`)
  - `sz_enrollment_count`: `450` (`%0,17`)
  - `eligibility_criteria`: `11` (`%0,00`)

### Betik Çalışma Süreleri (Revizyon 1)

| Betik | Süre (sn) |
| --- | ---: |
| `scripts/03a_gold.py` | 74,08 |
| `scripts/03d_sponsor_dogrulama.py` | 46,34 |
| `scripts/03b_sizinti_denetimi.py` | 24,02 |
| `scripts/03c_gold_kalite.py` | 20,12 |
| **Toplam** | **164,56** |

---

## 7. Özellik Sözlüğü (`gold_features`, 95 Sütun)

| Sütun Adı | Tür | Güvenli / Sızıntılı | Açıklama |
| --- | --- | --- | --- |
| `nctId` | `string` | Kimlik | Çalışmanın tekil ClinicalTrials.gov kimliği |
| `overallStatus` | `string` | Denetim (model dışı) | Çalışmanın güncel durumu (yalnız denetim/analiz için) |
| `etiket_uclu` | `int` | Hedef | 0=bildirildi, 1=erken_sonlanma, 2=sonucsuz_tamamlanma, NULL=UNKNOWN |
| `etiket` | `int` | Hedef | İkili ana hedef (1=kayboldu, 0=bildirildi, NULL=UNKNOWN) |
| `etiket_unknown_dahil` | `int` | Hedef | Duyarlılık analizi hedefi (UNKNOWN dahil 1=kayboldu, 0=bildirildi) |
| `bolum` | `string` | Bölme | Zamansal ayrım: `egitim` (≤2016), `dogrulama` (2017–2018), `test` (2019–2023) |
| `allocation` | `string` | Güvenli | Rastgeleleştirme biçimi (boş→`BILINMIYOR`) |
| `interventionModel` | `string` | Güvenli | Müdahale tasarım modeli (boş→`BILINMIYOR`) |
| `primaryPurpose` | `string` | Güvenli | Çalışmanın birincil amacı (boş→`BILINMIYOR`) |
| `masking` | `string` | Güvenli | Körleme düzeyi (boş→`BILINMIYOR`) |
| `lead_sponsor_class` | `string` | Güvenli | Ana destekleyici sınıfı (`INDUSTRY`, `OTHER`, `NIH`, `FED` vb.) |
| `responsible_party_type` | `string` | Güvenli | Sorumlu taraf türü (boş→`BILINMIYOR`) |
| `sex` | `string` | Güvenli | Uygun cinsiyet ölçütü (boş→`BILINMIYOR`) |
| `healthy_volunteers` | `string` | Güvenli | Sağlıklı gönüllü kabulü (`true`/`false`/`BILINMIYOR`) |
| `is_fda_regulated_drug` | `string` | Güvenli | FDA düzenlemeli ilaç bayrağı (`true`/`false`/`BILINMIYOR`) |
| `is_fda_regulated_device` | `string` | Güvenli | FDA düzenlemeli cihaz bayrağı (`true`/`false`/`BILINMIYOR`) |
| `oversight_has_dmc` | `string` | Güvenli | Veri İzleme Komitesi (DMC) varlığı (`true`/`false`/`BILINMIYOR`) |
| `ipd_sharing` | `string` | Güvenli | Bireysel katılımcı verisi paylaşım beyanı (boş→`BILINMIYOR`) |
| `faz_erken1` | `int` | Güvenli | `EARLY_PHASE1` bayrağı (0/1) |
| `faz_1` | `int` | Güvenli | `PHASE1` bayrağı (0/1) |
| `faz_2` | `int` | Güvenli | `PHASE2` bayrağı (0/1) |
| `faz_3` | `int` | Güvenli | `PHASE3` bayrağı (0/1) |
| `faz_4` | `int` | Güvenli | `PHASE4` bayrağı (0/1) |
| `faz_yok` | `int` | Güvenli | Faz belirtilmemiş (`NA`) bayrağı (0/1) |
| `mt_DRUG` | `int` | Güvenli | İlaç müdahalesi bayrağı (0/1) |
| `mt_DEVICE` | `int` | Güvenli | Tıbbi cihaz müdahalesi bayrağı (0/1) |
| `mt_BIOLOGICAL` | `int` | Güvenli | Biyolojik müdahale bayrağı (0/1) |
| `mt_PROCEDURE` | `int` | Güvenli | Girişim/prosedür müdahalesi bayrağı (0/1) |
| `mt_BEHAVIORAL` | `int` | Güvenli | Davranışsal müdahale bayrağı (0/1) |
| `mt_DIETARY_SUPPLEMENT` | `int` | Güvenli | Besin takviyesi müdahalesi bayrağı (0/1) |
| `mt_RADIATION` | `int` | Güvenli | Radyasyon müdahalesi bayrağı (0/1) |
| `mt_DIAGNOSTIC_TEST` | `int` | Güvenli | Tanı testi müdahalesi bayrağı (0/1) |
| `mt_GENETIC` | `int` | Güvenli | Genetik müdahale bayrağı (0/1) |
| `mt_COMBINATION_PRODUCT` | `int` | Güvenli | Kombinasyon ürünü müdahalesi bayrağı (0/1) |
| `mt_OTHER` | `int` | Güvenli | Diğer müdahale türü bayrağı (0/1) |
| `n_collaborators` | `int` | Güvenli | İşbirlikçi kurum sayısı |
| `n_arm_groups` | `int` | Güvenli | Çalışma kolu sayısı |
| `n_interventions` | `int` | Güvenli | Toplam müdahale sayısı |
| `n_primary_outcomes` | `int` | Güvenli | Birincil sonlanım ölçütü sayısı |
| `n_secondary_outcomes` | `int` | Güvenli | İkincil sonlanım ölçütü sayısı |
| `n_conditions` | `int` | Güvenli | Tanımlı hastalık/durum sayısı |
| `n_keywords` | `int` | Güvenli | Anahtar kelime sayısı |
| `kayit_yili` | `int` | Güvenli | Çalışmanın ilk başvuru yılı (`study_first_submit_date`) |
| `geriye_donuk_kayit` | `int` | Güvenli | `study_first_submit_date > start_date` bayrağı (0/1, Revizyon 1) |
| `baslangic_bos` | `int` | Güvenli | `start_date IS NULL` bayrağı (0/1, Revizyon 1) |
| `ozet_uzunlugu` | `int` | Güvenli | `brief_summary` karakter uzunluğu |
| `uygunluk_uzunlugu` | `int` | Güvenli | `eligibility_criteria` karakter uzunluğu |
| `min_age_yil` | `double` | Güvenli | Asgari katılımcı yaşı (yıl, `[0, 100]` aralığına kırpılmış) |
| `max_age_yil` | `double` | Güvenli | Azami katılımcı yaşı (yıl, `[0, 100]` aralığına kırpılmış) |
| `yas_min_bos` | `int` | Güvenli | `min_age_yil` eksik bayrağı (0/1) |
| `yas_max_bos` | `int` | Güvenli | `max_age_yil` eksik bayrağı (0/1) |
| `yas_cocuk` | `int` | Güvenli | `CHILD` yaş grubu bayrağı (0/1) |
| `yas_yetiskin` | `int` | Güvenli | `ADULT` yaş grubu bayrağı (0/1) |
| `yas_yasli` | `int` | Güvenli | `OLDER_ADULT` yaş grubu bayrağı (0/1) |
| `ha_neoplasms` | `int` | Güvenli | MeSH `Neoplasms` bayrağı (0/1) |
| `ha_cardiovascular` | `int` | Güvenli | MeSH `Cardiovascular Diseases` bayrağı (0/1) |
| `ha_nervous_system` | `int` | Güvenli | MeSH `Nervous System Diseases` bayrağı (0/1) |
| `ha_mental` | `int` | Güvenli | MeSH `Mental Disorders` bayrağı (0/1) |
| `ha_infections` | `int` | Güvenli | MeSH `Infections` bayrağı (0/1) |
| `ha_respiratory` | `int` | Güvenli | MeSH `Respiratory Tract Diseases` bayrağı (0/1) |
| `ha_digestive` | `int` | Güvenli | MeSH `Digestive System Diseases` bayrağı (0/1) |
| `ha_endocrine` | `int` | Güvenli | MeSH `Endocrine System Diseases` bayrağı (0/1) |
| `ha_nutritional_metabolic` | `int` | Güvenli | MeSH `Nutritional and Metabolic Diseases` bayrağı (0/1) |
| `ha_immune` | `int` | Güvenli | MeSH `Immune System Diseases` bayrağı (0/1) |
| `ha_urogenital` | `int` | Güvenli | MeSH `Urogenital Diseases` bayrağı (0/1) |
| `ha_female_urogenital_preg` | `int` | Güvenli | MeSH `Female Urogenital Diseases and Pregnancy Complications` bayrağı |
| `ha_musculoskeletal` | `int` | Güvenli | MeSH `Musculoskeletal Diseases` bayrağı (0/1) |
| `ha_hemic_lymphatic` | `int` | Güvenli | MeSH `Hemic and Lymphatic Diseases` bayrağı (0/1) |
| `ha_skin_connective` | `int` | Güvenli | MeSH `Skin and Connective Tissue Diseases` bayrağı (0/1) |
| `ha_eye` | `int` | Güvenli | MeSH `Eye Diseases` bayrağı (0/1) |
| `ha_otorhinolaryngologic` | `int` | Güvenli | MeSH `Otorhinolaryngologic Diseases` bayrağı (0/1) |
| `ha_stomatognathic` | `int` | Güvenli | MeSH `Stomatognathic Diseases` bayrağı (0/1) |
| `ha_congenital_neonatal` | `int` | Güvenli | MeSH `Congenital, Hereditary, and Neonatal Diseases and Abnormalities` bayrağı |
| `ha_wounds_injuries` | `int` | Güvenli | MeSH `Wounds and Injuries` bayrağı (0/1) |
| `ha_chemically_induced` | `int` | Güvenli | MeSH `Chemically-Induced Disorders` bayrağı (0/1) |
| `ha_environmental` | `int` | Güvenli | MeSH `Disorders of Environmental Origin` bayrağı (0/1) |
| `ha_pathological_conditions` | `int` | Güvenli | MeSH `Pathological Conditions, Signs and Symptoms` bayrağı (0/1) |
| `ana_alan` | `string` | Güvenli | Öncelik sırasına göre tek ana hastalık alanı (yoksa `BILINMIYOR`) |
| `sponsor_onceki_calisma` | `int` | Güvenli | Aynı sponsorun bu kayıt tarihinden önceki çalışma sayısı (katı tanım) |
| `sponsor_onceki_bildirme_orani` | `double` | Güvenli (AUC>0,75 incelendi) | Sponsorun önceki olgun çalışmalarındaki katı zaman-güvenli bildirme oranı (tam double) |
| `sponsor_gecmis_yok` | `int` | Güvenli | Sponsorun önceki olgun çalışması yok bayrağı (0/1) |
| `has_tr_site` | `boolean` | Güvenli (kontrol) | En az bir merkezi Türkiye'de (`Turkey (Türkiye)`) olan çalışma |
| `has_us_site` | `boolean` | Güvenli (kontrol, AUC>0,75) | En az bir merkezi ABD'de (`United States`) olan çalışma (FDAAA) |
| `tr_tek_ulke` | `boolean` | Güvenli (kontrol) | Tüm merkezleri yalnızca Türkiye'de olan çalışma |
| `sz_enrollment_count` | `double` | Sızıntılı | `log1p(enrollment_count)` — `WITHDRAWN` için çoğunlukla ACTUAL=0 |
| `sz_enrollment_type` | `string` | Sızıntılı | `ACTUAL` / `ESTIMATED` / `BILINMIYOR` (kayıt sonrası güncellenir) |
| `sz_start_date_type` | `string` | Sızıntılı | Başlangıç tarihi tipi (`ACTUAL` / `ESTIMATED`) |
| `sz_primary_completion_type` | `string` | Sızıntılı | Birincil tamamlanma tarihi tipi (`ACTUAL` / `ESTIMATED`) |
| `sz_n_locations` | `int` | Sızıntılı | Güncel merkez sayısı (zamanla eklenir; `WITHDRAWN`'da %33,64 sıfır) |
| `sz_n_countries` | `int` | Sızıntılı | Güncel ülke sayısı (zamanla güncellenir) |
| `sz_planlanan_sure_ay` | `double` | Sızıntılı | `primary_completion_date − start_date` (ay; gerçekleşen tarihlerle güncellenir) |
| `sz_last_update_yil` | `int` | Sızıntılı | Son güncelleme yılı (sonuç yüklemesiyle doğrudan ilişkili) |
| `briefTitle` | `string` | Metin (Adım 9) | Çalışmanın kısa başlığı (PubMedBERT girdisi) |
| `brief_summary` | `string` | Metin (Adım 9) | Çalışmanın kısa özeti (PubMedBERT girdisi) |
| `eligibility_criteria` | `string` | Metin (Adım 9) | Katılımcı uygunluk ölçütleri metni (PubMedBERT girdisi) |
