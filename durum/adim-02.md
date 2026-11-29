# Adım 2 Durum Raporu — Bronze → Silver Delta Tabloları

- **Tarih:** 2026-11-29
- **Genel Durum:** **TAMAMLANDI**
- **Ön Düzeltme:** `durum/adim-01.md` içindeki e-posta adresi kaldırıldı; yalnızca `"Git kullanıcı bilgisi ayarlı."` ifadesi bırakıldı.
- **Şema Kaydı:** `schemas/bronze_schema.json` tüm 614 ham `.jsonl.gz` dosyası üzerinden bir kez çıkarılıp kaydedildi (`samplingRatio=1.0`).
- **Etik Kural:** Kişi adları (`overallOfficials`, `centralContacts`, `locations[].contacts`, `responsibleParty.investigatorFullName`) Silver tablolarına alınmadı.

---

## 1. Şema Bulgusu: `browseBranches` Yerine `ancestors`

ClinicalTrials.gov API v2 (`2.0.5`) verisinden çıkarılan `schemas/bronze_schema.json` doğrulandığında `derivedSection.conditionBrowseModule.browseBranches` alanının **mevcut olmadığı** görüldü. `derivedSection.conditionBrowseModule` altında yalnızca şu iki dizi bulunmaktadır:

- `meshes[]` (`id`, `term`) → `silver_conditions_mesh` tablosuna alındı.
- `ancestors[]` (`id`, `term`) → üst düzey MeSH hastalık kategorilerini (`Neoplasms`, `Cardiovascular Diseases`, `Mental Disorders` vb.) içerdiği doğrulandı ve tekilleştirilerek `silver_studies.hastalik_alanlari` sütununa alındı.

---

## 2. Tablo Satır Sayıları, Disk Boyutları ve Delta Sürüm Geçmişi (`DESCRIBE HISTORY`)

| Tablo | Satır Sayısı | Disk Boyutu (MB) | Delta Sürüm | İşlem | Çıktı Dosya Sayısı | Zaman Damgası |
| --- | ---: | ---: | :---: | :---: | ---: | --- |
| `bronze_studies` | 613.799 | 2.455,00 | `v0` | `WRITE` | 33 | `2026-11-29 12:32:32` |
| `silver_studies` | 613.799 | 797,04 | `v0` | `WRITE` | 32 | `2026-11-29 12:35:42` |
| `silver_sites` | 3.569.750 | 94,14 | `v0` | `WRITE` | 32 | `2026-11-29 12:35:54` |
| `silver_interventions` | 1.038.643 | 22,89 | `v0` | `WRITE` | 16 | `2026-11-29 12:35:59` |
| `silver_conditions` | 1.106.709 | 14,10 | `v0` | `WRITE` | 16 | `2026-11-29 12:36:03` |
| `silver_conditions_mesh` | 854.323 | 8,14 | `v0` | `WRITE` | 16 | `2026-11-29 12:36:06` |
| `silver_sponsors` | 977.524 | 12,85 | `v0` | `WRITE` | 16 | `2026-11-29 12:36:24` |
| **Toplam (Bronze + Silver)** | — | **3.404,16** | — | — | **161** | — |

---

## 3. Bütünlük, Tekillik ve Türkiye Tutarlılığı

| Kontrol | Sonuç | Detay |
| --- | :---: | --- |
| `bronze_studies` satır sayısı == `613.799` | **GEÇTİ** | `613.799` |
| `silver_studies` satır sayısı == `613.799` | **GEÇTİ** | `613.799` |
| `silver_studies.nctId` tekil ve boşsuz mu? | **GEÇTİ** | Tekil `nctId`: `613.799`, `NULL`: `0` |
| Yetim kayıt (`silver_sites`) | **GEÇTİ** | `0` |
| Yetim kayıt (`silver_interventions`) | **GEÇTİ** | `0` |
| Yetim kayıt (`silver_conditions`) | **GEÇTİ** | `0` |
| Yetim kayıt (`silver_conditions_mesh`) | **GEÇTİ** | `0` |
| Yetim kayıt (`silver_sponsors`) | **GEÇTİ** | `0` |
| `silver_studies.has_tr_site == True` | **GEÇTİ** | `27.588` (beklenen `27.588`) |
| `silver_sites` (`country == "Turkey (Türkiye)"`) tekil `nctId` | **GEÇTİ** | `27.588` (`43.955` lokasyon satırı; birebir eşit) |

---

## 4. Tarih Çevirme Başarısızlık Oranları

`YYYY-MM-DD` doğrudan, `YYYY-MM` ise ayın 1'i (`YYYY-MM-01`) olarak `DATE` tipine çevrildi.

| Tarih Sütunu | Ham Dolu Kayıt | Çevrilemedi | Hata Oranı (%) |
| --- | ---: | ---: | ---: |
| `start_date` | 608.416 | 0 | 0,0000% |
| `primary_completion_date` | 591.906 | 0 | 0,0000% |
| `completion_date` | 597.102 | 0 | 0,0000% |
| `study_first_submit_date` | 613.799 | 0 | 0,0000% |
| `study_first_post_date` | 613.799 | 0 | 0,0000% |
| `results_first_post_date` | 81.215 | 0 | 0,0000% |
| `last_update_post_date` | 613.799 | 0 | 0,0000% |

---

## 5. `silver_studies` Sütun Bazlı Boş (`NULL`) Oranları ($N = 613.799$)

| Sütun | Boş Sayısı | Boş Oranı (%) | Sütun | Boş Sayısı | Boş Oranı (%) |
| --- | ---: | ---: | --- | ---: | ---: |
| `nctId` | 0 | 0,00% | `last_update_post_date_raw` | 0 | 0,00% |
| `briefTitle` | 0 | 0,00% | `last_update_post_date` | 0 | 0,00% |
| `officialTitle` | 9.983 | 1,63% | `kayit_yili` | 0 | 0,00% |
| `overallStatus` | 0 | 0,00% | `lead_sponsor_name` | 0 | 0,00% |
| `whyStopped` | 565.968 | 92,21% | `lead_sponsor_class` | 990 | 0,16% |
| `hasResults` | 0 | 0,00% | `responsible_party_type` | 43.770 | 7,13% |
| `studyType` | 990 | 0,16% | `n_collaborators` | 0 | 0,00% |
| `phases` | 0 | 0,00% | `is_fda_regulated_drug` | 223.914 | 36,48% |
| `allocation` | 151.041 | 24,61% | `is_fda_regulated_device` | 224.018 | 36,50% |
| `interventionModel` | 151.944 | 24,75% | `oversight_has_dmc` | 108.782 | 17,72% |
| `primaryPurpose` | 152.150 | 24,79% | `healthy_volunteers` | 15.144 | 2,47% |
| `masking` | 150.777 | 24,56% | `sex` | 1.404 | 0,23% |
| `enrollment_count` | 7.151 | 1,17% | `min_age_yil` | 39.668 | 6,46% |
| `enrollment_type` | 17.149 | 2,79% | `max_age_yil` | 287.990 | 46,92% |
| `start_date_raw` | 5.383 | 0,88% | `std_ages` | 990 | 0,16% |
| `start_date` | 5.383 | 0,88% | `n_arm_groups` | 0 | 0,00% |
| `start_date_type` | 186.074 | 30,32% | `n_interventions` | 0 | 0,00% |
| `primary_completion_date_raw` | 21.893 | 3,57% | `n_primary_outcomes` | 0 | 0,00% |
| `primary_completion_date` | 21.893 | 3,57% | `n_secondary_outcomes` | 0 | 0,00% |
| `primary_completion_date_type` | 21.956 | 3,58% | `n_conditions` | 0 | 0,00% |
| `completion_date_raw` | 16.697 | 2,72% | `n_keywords` | 0 | 0,00% |
| `completion_date` | 16.697 | 2,72% | `n_locations` | 0 | 0,00% |
| `completion_date_type` | 23.429 | 3,82% | `n_countries` | 0 | 0,00% |
| `study_first_submit_date_raw` | 0 | 0,00% | `has_us_site` | 0 | 0,00% |
| `study_first_submit_date` | 0 | 0,00% | `has_tr_site` | 0 | 0,00% |
| `study_first_post_date_raw` | 0 | 0,00% | `ipd_sharing` | 286.260 | 46,64% |
| `study_first_post_date` | 0 | 0,00% | `brief_summary` | 990 | 0,16% |
| `results_first_post_date_raw` | 532.584 | 86,77% | `eligibility_criteria` | 1.081 | 0,18% |
| `results_first_post_date` | 532.584 | 86,77% | `hastalik_alanlari` | 140.119 | 22,83% |

---

## 6. En Sık 15 Hastalık Alanı (`conditionBrowseModule.ancestors[].term`)

| Sıra | Hastalık Alanı (MeSH Ancestor) | Çalışma Sayısı |
| ---: | --- | ---: |
| 1 | Pathological Conditions, Signs and Symptoms | 145.195 |
| 2 | Neoplasms | 96.554 |
| 3 | Pathologic Processes | 77.732 |
| 4 | Nervous System Diseases | 76.326 |
| 5 | Signs and Symptoms | 76.290 |
| 6 | Neoplasms by Site | 73.004 |
| 7 | Cardiovascular Diseases | 59.747 |
| 8 | Urogenital Diseases | 54.984 |
| 9 | Respiratory Tract Diseases | 52.200 |
| 10 | Nutritional and Metabolic Diseases | 50.547 |
| 11 | Mental Disorders | 48.111 |
| 12 | Immune System Diseases | 47.254 |
| 13 | Digestive System Diseases | 46.243 |
| 14 | Vascular Diseases | 45.691 |
| 15 | Neurologic Manifestations | 45.650 |

---

## 7. Betik Çalışma Süreleri

| Betik | Süre (sn) | Süre (dk) |
| --- | ---: | ---: |
| `scripts/02a_bronze.py` | 121,16 | 2,02 |
| `scripts/02b_silver.py` | 108,59 | 1,81 |
| `scripts/02c_silver_kalite.py` | 71,28 | 1,19 |
| **Toplam** | **301,03** | **5,02** |

---

## 8. Karşılaşılan Hatalar ve Çözümleri

1. **`browseBranches` alanının API v2.0.5 şemasında bulunmaması:** `schemas/bronze_schema.json` incelenerek `derivedSection.conditionBrowseModule.ancestors[].term` kullanıldığı doğrulandı ve `hastalik_alanlari` sütunu bu alandan üretildi.
2. **Bellek yönetimi:** 614 gzip dosyasından Bronze yazımında tam shuffle yerine `coalesce(64)`, Silver tablolarında `coalesce(32)` / `coalesce(16)` ve tamamı yerel Spark SQL ifadeleri (Python UDF olmadan) kullanıldığı için 8 GB driver belleğiyle hiç bellek hatası (OOM) yaşanmadı.
3. **Eski tarihlerin Parquet yazım uyumu:** 1900 öncesi tarih olası hatalarına karşı `02b_silver.py` içinde `spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED` ve `int96RebaseModeInWrite=CORRECTED` ayarlandı.
