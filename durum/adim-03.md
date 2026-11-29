# Adım 3 Durum Raporu — Etiket, Olgunluk Filtresi, Gold Özellik Tablosu ve Sızıntı Denetimi

- **Tarih:** 2026-11-29
- **Genel Durum:** **TAMAMLANDI**
- **Çıktı Tablosu:** `data/delta/gold_features` — **263.342 satır × 93 sütun**, **312,88 MB**
- **Yöntem:** Tamamı yerel PySpark SQL ifadeleri (Python UDF kullanılmadı). Sponsor geçmişi tüm `silver_studies` (613.799 kayıt) üzerinden zaman-güvenli ve kendi kaydını dışlayan $O(N \log N)$ pencere fonksiyonlarıyla (birebir self-join eşdeğeri) hesaplandı.
- **MeSH Kategori Doğrulaması:** Hedeflenen 23 üst düzey MeSH kategorisinin **tamamı (23/23)** `silver_studies.hastalik_alanlari` (`ancestors`) ve `silver_conditions_mesh.mesh_term` birleşiminde birebir yazımıyla eşleşti; eşleşmeyen kategori bulunmadı.

---

## 1. Evren Hunisi

| Aşama | Kalan Satır | Önceki Aşamadan Oran (%) |
| --- | ---: | ---: |
| 0. Tüm `silver_studies` | 613.799 | 100,00% |
| 1. `studyType == INTERVENTIONAL` | 468.448 | 76,32% |
| 2. `overallStatus ∈ {COMPLETED, TERMINATED, WITHDRAWN, SUSPENDED, UNKNOWN}` | 376.860 | 80,45% |
| 3. `study_first_submit_date >= 2008-01-01` (FDAAA sonrası) | 335.431 | 89,01% |
| 4. Olgunluk: `coalesce(primary_completion_date, completion_date, start_date) <= 2023-11-27` | **263.342** | 78,51% |

---

## 2. Etiket Dağılımları (`etiket_uclu`, `etiket` ve `UNKNOWN`)

> Yüzdeler `bildirildi`, `erken_sonlanma`, `sonucsuz_tamamlanma` ve `kayboldu` için etiketli ($N_{\text{etiketli}}$) payda üzerinden; `UNKNOWN (%)` ise toplam evren satırı üzerinden verilmiştir.

### a) Tüm Evren ve Zamansal Bölüm (`bolum`) Bazında

| Grup | Toplam | Etiketli | Bildirildi (0) | Erken Sonl. (1) | Sonuçsuz Tam. (2) | Kayboldu (%) | `UNKNOWN` | `UNKNOWN` (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **TÜM EVREN** | 263.342 | 218.007 | 49.545 (22,73%) | 31.991 (14,67%) | 136.471 (62,60%) | **77,27%** | 45.335 | 17,22% |
| `egitim` (≤ 2016) | 143.128 | 125.026 | 33.416 (26,73%) | 19.384 (15,50%) | 72.226 (57,77%) | **73,27%** | 18.102 | 12,65% |
| `dogrulama` (2017–2018) | 40.580 | 32.407 | 7.257 (22,39%) | 5.098 (15,73%) | 20.052 (61,88%) | **77,61%** | 8.173 | 20,14% |
| `test` (≥ 2019) | 79.634 | 60.574 | 8.872 (14,65%) | 7.509 (12,40%) | 44.193 (72,96%) | **85,35%** | 19.060 | 23,93% |

### b) `has_tr_site` ve `has_us_site` Bazında

| Grup | Toplam | Etiketli | Bildirildi (0) | Erken Sonl. (1) | Sonuçsuz Tam. (2) | Kayboldu (%) | `UNKNOWN` | `UNKNOWN` (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `has_tr_site = False` | 254.606 | 210.357 | 48.477 (23,05%) | 31.718 (15,08%) | 130.162 (61,88%) | **76,95%** | 44.249 | 17,38% |
| `has_tr_site = True` | 8.736 | 7.650 | 1.068 (13,96%) | 273 (3,57%) | 6.309 (82,47%) | **86,04%** | 1.086 | 12,43% |
| `has_us_site = False` | 173.319 | 132.019 | 14.328 (10,85%) | 15.135 (11,46%) | 102.556 (77,68%) | **89,15%** | 41.300 | 23,83% |
| `has_us_site = True` | 90.023 | 85.988 | 35.217 (40,96%) | 16.856 (19,60%) | 33.915 (39,44%) | **59,04%** | 4.035 | 4,48% |

### c) `lead_sponsor_class` Bazında

| Sponsor Sınıfı | Toplam | Etiketli | Bildirildi (0) | Erken Sonl. (1) | Sonuçsuz Tam. (2) | Kayboldu (%) | `UNKNOWN` | `UNKNOWN` (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `OTHER` | 180.506 | 142.784 | 22.865 (16,01%) | 20.676 (14,48%) | 99.243 (69,51%) | 83,99% | 37.722 | 20,90% |
| `INDUSTRY` | 69.911 | 65.217 | 23.995 (36,79%) | 9.872 (15,14%) | 31.350 (48,07%) | 63,21% | 4.694 | 6,71% |
| `OTHER_GOV` | 6.509 | 4.217 | 173 (4,10%) | 361 (8,56%) | 3.683 (87,34%) | 95,90% | 2.292 | 35,21% |
| `FED` | 2.309 | 2.089 | 1.090 (52,18%) | 303 (14,50%) | 696 (33,32%) | 47,82% | 220 | 9,53% |
| `NIH` | 2.214 | 2.187 | 1.014 (46,36%) | 512 (23,41%) | 661 (30,22%) | 53,64% | 27 | 1,22% |
| `NETWORK` | 1.507 | 1.228 | 326 (26,55%) | 224 (18,24%) | 678 (55,21%) | 73,45% | 279 | 18,51% |
| `INDIV` | 326 | 252 | 72 (28,57%) | 43 (17,06%) | 137 (54,37%) | 71,43% | 74 | 22,70% |
| `UNKNOWN` | 58 | 31 | 10 (32,26%) | 0 (0,00%) | 21 (67,74%) | 67,74% | 27 | 46,55% |
| `AMBIG` | 2 | 2 | 0 (0,00%) | 0 (0,00%) | 2 (100,00%) | 100,00% | 0 | 0,00% |

---

## 3. Kayıt Yılına Göre Kayboldu Oranı (2008–2026)

| Kayıt Yılı | Toplam | Etiketli | Kayboldu | Kayboldu (%) | `UNKNOWN` | Not |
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
| 2023 | 6.620 | 5.355 | 4.996 | 93,30% | 1.265 | Test |
| 2024 | 2.148 | 2.101 | 2.045 | 97,33% | 47 | Test (geriye dönük kayıt) |
| 2025 | 1.060 | 1.059 | 1.040 | 98,21% | 1 | Test (geriye dönük kayıt) |
| 2026 | 799 | 799 | 793 | 99,25% | 0 | Test (geriye dönük kayıt) |

> **Gözlem:** 2024–2026 yıllarında kaydedilip olgunluk filtresini (`primary_completion <= 2023-11-27`) geçen 4.007 çalışma, tamamlandıktan sonra sisteme girilen **geriye dönük (retrospective)** kayıtlardır ve neredeyse tamamı (%97–%99) sonuçsuz kalmıştır.

---

## 4. Sızıntı Denetimi (`scripts/03b_sizinti_denetimi.py`)

### a) Merkez Sızıntısı Testi (`overallStatus × sz_n_locations`)

| `overallStatus` | Toplam | `n_locations == 0` | `n_locations == 0` (%) | Medyan | Ortalama | P90 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `COMPLETED` | 186.016 | 13.192 | 7,09% | 1 | 6,42 | 10 |
| `UNKNOWN` | 45.335 | 6.781 | 14,96% | 1 | 1,72 | 2 |
| `TERMINATED` | 21.876 | 707 | 3,23% | 1 | 9,50 | 18 |
| **`WITHDRAWN`** | **9.608** | **3.236** | **33,68%** | **1** | **1,37** | **2** |
| `SUSPENDED` | 507 | 18 | 3,55% | 1 | 2,40 | 4 |

**Yorum:** `WITHDRAWN` çalışmaların **%33,68'inde** hiç merkez (`n_locations == 0`) yoktur — bu oran `COMPLETED` (%7,09) çalışmaların **4,75 katı**, `TERMINATED` (%3,23) çalışmaların **10,4 katıdır**. Ayrıca `WITHDRAWN` çalışmaların ortalama merkez sayısı yalnızca `1,37` iken `COMPLETED` için `6,42`, `TERMINATED` için `9,50`'dir. Bunun nedeni geri çekilen çalışmaların merkezler açılmadan durdurulması ve çalışan araştırmalara zamanla yeni merkezler eklenmesidir. Bu bulgu, `n_locations` ve `n_countries` alanlarının kayıt sonrası sızıntı taşıdığını doğrulamakta ve `sz_` önekiyle sızıntılı grupta tutulma kararını desteklemektedir.

### b) Tek Değişkenli ROC-AUC Sıralaması (Eğitim → Test, İlk 25 Özellik)

Eğitim ($N = 125.026$, kayboldu oranı `%73,27`) üzerinde hesaplanan hedef ortalaması kodlamasıyla test ($N = 60.574$, kayboldu oranı `%85,35`) üzerinde ölçülen `max(AUC, 1 - AUC)` değerleri:

| Sıra | Özellik | Grup | Tür | `max(AUC, 1−AUC)` | Ham AUC | Durum |
| ---: | --- | --- | --- | ---: | ---: | :---: |
| 1 | `sponsor_onceki_bildirme_orani` | güvenli | sayısal | **0,8001** | 0,1999 | **ŞÜPHELİ (>0,75)** |
| 2 | `has_us_site` | güvenli | kategorik/bayrak | **0,7632** | 0,7632 | **ŞÜPHELİ (>0,75)** |
| 3 | `sz_last_update_yil` | sızıntılı | sayısal | 0,7047 | 0,2953 | Sızıntılı |
| 4 | `is_fda_regulated_drug` | güvenli | kategorik/bayrak | 0,6625 | 0,6625 | Temiz |
| 5 | `uygunluk_uzunlugu` | güvenli | sayısal | 0,6497 | 0,3503 | Temiz |
| 6 | `sz_n_locations` | sızıntılı | sayısal | 0,6486 | 0,3514 | Sızıntılı |
| 7 | `lead_sponsor_class` | güvenli | kategorik/bayrak | 0,6462 | 0,6462 | Temiz |
| 8 | `faz_yok` | güvenli | kategorik/bayrak | 0,6221 | 0,6221 | Temiz |
| 9 | `sponsor_onceki_calisma` | güvenli | sayısal | 0,6137 | 0,3863 | Temiz |
| 10 | `responsible_party_type` | güvenli | kategorik/bayrak | 0,6069 | 0,6069 | Temiz |
| 11 | `kayit_yili` | güvenli | sayısal | 0,6063 | 0,6063 | Temiz |
| 12 | `ipd_sharing` | güvenli | kategorik/bayrak | 0,5987 | 0,5987 | Temiz |
| 13 | `mt_DRUG` | güvenli | kategorik/bayrak | 0,5890 | 0,5890 | Temiz |
| 14 | `sz_enrollment_count` | sızıntılı | sayısal | 0,5824 | 0,4176 | Sızıntılı |
| 15 | `sz_n_countries` | sızıntılı | sayısal | 0,5801 | 0,4199 | Sızıntılı |
| 16 | `sz_planlanan_sure_ay` | sızıntılı | sayısal | 0,5782 | 0,4218 | Sızıntılı |
| 17 | `is_fda_regulated_device` | güvenli | kategorik/bayrak | 0,5681 | 0,5681 | Temiz |
| 18 | `mt_OTHER` | güvenli | kategorik/bayrak | 0,5681 | 0,5681 | Temiz |
| 19 | `ana_alan` | güvenli | kategorik/bayrak | 0,5669 | 0,5669 | Temiz |
| 20 | `n_collaborators` | güvenli | sayısal | 0,5644 | 0,4356 | Temiz |
| 21 | `faz_2` | güvenli | kategorik/bayrak | 0,5617 | 0,5617 | Temiz |
| 22 | `n_secondary_outcomes` | güvenli | sayısal | 0,5610 | 0,4390 | Temiz |
| 23 | `max_age_yil` | güvenli | sayısal | 0,5563 | 0,4437 | Temiz |
| 24 | `yas_max_bos` | güvenli | kategorik/bayrak | 0,5532 | 0,5532 | Temiz |
| 25 | `ozet_uzunlugu` | güvenli | sayısal | 0,5530 | 0,5530 | Temiz |

**`ŞÜPHELİ` İşaretlenen 2 Güvenli Özelliğin Değerlendirmesi:**
1. **`sponsor_onceki_bildirme_orani` (`AUC = 0,8001`):** Zaman-güvenli olarak yalnızca çalışmanın kayıt tarihinden önce olgunlaşmış (`primary_completion + 1 yıl < kayıt_tarihi`) ve sonuçları yine kayıt tarihinden önce yayımlanmış (`results_first_post < kayıt_tarihi`) geçmiş çalışmalardan hesaplanmıştır; gelecekten bilgi sızdırmaz. Yüksek AUC, kurumsal bildirim alışkanlığının çok güçlü sürekliliğini yansıtır (Adım 6'da bu özellikli ve bu özelliksiz ablasyon yapılması önerilir).
2. **`has_us_site` (`AUC = 0,7632`):** ABD merkezli çalışmaların FDAAA yasası gereği ClinicalTrials.gov'a sonuç bildirmek zorunda olmasının doğrudan etkisidir (ABD merkezli: %40,96 bildirim; ABD dışı: %10,85 bildirim). Yasal yükümlülük kontrol değişkeni olarak gereklidir.

---

## 5. Hastalık Alanı (`ha_*`) Kapsamaları ve `ana_alan` Dağılımı

### a) `ha_*` Bayrak Kapsamaları ($N = 263.342$)

| Bayrak | Çalışma Sayısı | Kapsama (%) | Bayrak | Çalışma Sayısı | Kapsama (%) |
| --- | ---: | ---: | --- | ---: | ---: |
| `ha_pathological_conditions` | 61.554 | 23,37% | `ha_endocrine` | 15.908 | 6,04% |
| `ha_neoplasms` | 39.387 | 14,96% | `ha_female_urogenital_preg` | 14.599 | 5,54% |
| `ha_nervous_system` | 30.268 | 11,49% | `ha_musculoskeletal` | 12.002 | 4,56% |
| `ha_cardiovascular` | 24.478 | 9,30% | `ha_hemic_lymphatic` | 11.047 | 4,19% |
| `ha_nutritional_metabolic` | 24.067 | 9,14% | `ha_congenital_neonatal` | 9.040 | 3,43% |
| `ha_respiratory` | 22.333 | 8,48% | `ha_wounds_injuries` | 7.482 | 2,84% |
| `ha_urogenital` | 21.283 | 8,08% | `ha_eye` | 6.495 | 2,47% |
| `ha_mental` | 21.104 | 8,01% | `ha_stomatognathic` | 5.706 | 2,17% |
| `ha_infections` | 20.439 | 7,76% | `ha_chemically_induced` | 4.121 | 1,56% |
| `ha_immune` | 18.997 | 7,21% | `ha_otorhinolaryngologic` | 3.338 | 1,27% |
| `ha_digestive` | 18.666 | 7,09% | `ha_environmental` | 14 | 0,01% |
| `ha_skin_connective` | 15.920 | 6,05% | | | |

### b) `ana_alan` Dağılımı (İlk 15 + Kalanlar)

| `ana_alan` | Çalışma Sayısı | Oran (%) |
| --- | ---: | ---: |
| `BILINMIYOR` | 66.055 | 25,08% |
| `Neoplasms` | 39.387 | 14,96% |
| `Nervous System Diseases` | 22.992 | 8,73% |
| `Cardiovascular Diseases` | 22.579 | 8,57% |
| `Infections` | 18.022 | 6,84% |
| `Mental Disorders` | 14.474 | 5,50% |
| `Pathological Conditions, Signs and Symptoms` | 12.578 | 4,78% |
| `Nutritional and Metabolic Diseases` | 9.601 | 3,65% |
| `Endocrine System Diseases` | 9.410 | 3,57% |
| `Respiratory Tract Diseases` | 8.209 | 3,12% |
| `Urogenital Diseases` | 7.570 | 2,87% |
| `Musculoskeletal Diseases` | 6.230 | 2,37% |
| `Digestive System Diseases` | 6.169 | 2,34% |
| `Eye Diseases` | 4.587 | 1,74% |
| `Immune System Diseases` | 4.015 | 1,52% |
| Diğer 7 alan toplamı | 11.464 | 4,35% |

---

## 6. Boş Oranları, `sponsor_gecmis_yok` ve Çalışma Süreleri

- **Boş (`NULL`) değeri olan sütunlar (kalan 85 sütunda boş oranı `%0,00`):**
  - `etiket` / `etiket_uclu`: `45.335` (`%17,22` — tamamı `UNKNOWN` kayıtları)
  - `max_age_yil`: `108.973` (`%41,38`) — `yas_max_bos` bayrağı eklendi
  - `sponsor_onceki_bildirme_orani`: `40.704` (`%15,46`) — `sponsor_gecmis_yok == 1` (`40.704`, `%15,46`) ile birebir eşit
  - `min_age_yil`: `11.046` (`%4,19`) — `yas_min_bos` bayrağı eklendi
  - `sz_planlanan_sure_ay`: `1.188` (`%0,45`)
  - `sz_enrollment_count`: `451` (`%0,17`)
  - `eligibility_criteria`: `11` (`%0,00`)

### Betik Çalışma Süreleri

| Betik | Süre (sn) |
| --- | ---: |
| `scripts/03a_gold.py` | 35,91 |
| `scripts/03b_sizinti_denetimi.py` | 23,31 |
| `scripts/03c_gold_kalite.py` | 20,44 |
| **Toplam** | **79,66** |

---

## 7. Karşılaşılan Hatalar ve Çözümleri

- Adım 3 betikleri (`03a_gold.py`, `03b_sizinti_denetimi.py`, `03c_gold_kalite.py`) ilk çalıştırmada hatasız tamamlandı.
- Sponsor geçmişi hesabında büyük sponsorlar (binlerce çalışma) için olası $O(N^2)$ self-join bellek/süre patlamasını önlemek amacıyla, `(olgun_tarih < T) ∧ (sonuc_tarih < T) ⇔ max(olgun_tarih, sonuc_tarih) < T` özdeşliği kullanılarak tüm 613.799 kayıt üzerinde birebir aynı sonucu veren $O(N \log N)$ pencere fonksiyonu tasarlandı (kendi geriye dönük kaydı hariç tutularak).

---

## 8. Özellik Sözlüğü (`gold_features`, 93 Sütun)

| Sütun Adı | Tür | Güvenli / Sızıntılı | Açıklama |
| --- | --- | --- | --- |
| `nctId` | `string` | Kimlik | Çalışmanın tekil ClinicalTrials.gov kimliği |
| `overallStatus` | `string` | Denetim (model dışı) | Çalışmanın güncel durumu (yalnız denetim/analiz için) |
| `etiket_uclu` | `int` | Hedef | 0=bildirildi, 1=erken_sonlanma, 2=sonucsuz_tamamlanma, NULL=UNKNOWN |
| `etiket` | `int` | Hedef | İkili ana hedef (1=kayboldu, 0=bildirildi, NULL=UNKNOWN) |
| `etiket_unknown_dahil` | `int` | Hedef | Duyarlılık analizi hedefi (UNKNOWN dahil 1=kayboldu, 0=bildirildi) |
| `bolum` | `string` | Bölme | Zamansal ayrım: `egitim` (≤2016), `dogrulama` (2017–2018), `test` (≥2019) |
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
| `sponsor_onceki_calisma` | `int` | Güvenli | Aynı sponsorun bu kayıt tarihinden önceki çalışma sayısı |
| `sponsor_onceki_bildirme_orani` | `double` | Güvenli (AUC>0,75 incelendi) | Sponsorun önceki olgun çalışmalarındaki zaman-güvenli sonuç bildirme oranı |
| `sponsor_gecmis_yok` | `int` | Güvenli | Sponsorun önceki olgun çalışması yok bayrağı (0/1) |
| `has_tr_site` | `boolean` | Güvenli (kontrol) | En az bir merkezi Türkiye'de (`Turkey (Türkiye)`) olan çalışma |
| `has_us_site` | `boolean` | Güvenli (kontrol, AUC>0,75) | En az bir merkezi ABD'de (`United States`) olan çalışma (FDAAA) |
| `tr_tek_ulke` | `boolean` | Güvenli (kontrol) | Tüm merkezleri yalnızca Türkiye'de olan çalışma |
| `sz_enrollment_count` | `double` | Sızıntılı | `log1p(enrollment_count)` — `WITHDRAWN` için çoğunlukla ACTUAL=0 |
| `sz_enrollment_type` | `string` | Sızıntılı | `ACTUAL` / `ESTIMATED` / `BILINMIYOR` (kayıt sonrası güncellenir) |
| `sz_start_date_type` | `string` | Sızıntılı | Başlangıç tarihi tipi (`ACTUAL` / `ESTIMATED`) |
| `sz_primary_completion_type` | `string` | Sızıntılı | Birincil tamamlanma tarihi tipi (`ACTUAL` / `ESTIMATED`) |
| `sz_n_locations` | `int` | Sızıntılı | Güncel merkez sayısı (zamanla eklenir; `WITHDRAWN`'da %33,68 sıfır) |
| `sz_n_countries` | `int` | Sızıntılı | Güncel ülke sayısı (zamanla güncellenir) |
| `sz_planlanan_sure_ay` | `double` | Sızıntılı | `primary_completion_date − start_date` (ay; gerçekleşen tarihlerle güncellenir) |
| `sz_last_update_yil` | `int` | Sızıntılı | Son güncelleme yılı (sonuç yüklemesiyle doğrudan ilişkili) |
| `briefTitle` | `string` | Metin (Adım 9) | Çalışmanın kısa başlığı (PubMedBERT girdisi) |
| `brief_summary` | `string` | Metin (Adım 9) | Çalışmanın kısa özeti (PubMedBERT girdisi) |
| `eligibility_criteria` | `string` | Metin (Adım 9) | Katılımcı uygunluk ölçütleri metni (PubMedBERT girdisi) |
