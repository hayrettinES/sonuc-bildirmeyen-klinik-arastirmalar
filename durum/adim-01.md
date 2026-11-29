# Adım 1 Durum Raporu — Ham Verinin Çekilmesi (ClinicalTrials.gov API v2)

- **Tarih:** 2026-11-29
- **Genel Durum:** **TAMAMLANDI**
- **Ön Düzeltme:** `scripts/spark_oturum.py` içine `eski_spark_tmp_temizle()` eklendi; oturum açılırken `data/_spark_tmp/spark-*` klasörlerini silmeyi dener, kilit/hata durumunda sessizce geçer.

---

## 1. Veri Çekim Özeti (`scripts/01_veri_cek.py`)

| Metrik | Değer |
| --- | --- |
| Uç Nokta | `https://clinicaltrials.gov/api/v2/studies` |
| Parametreler | `format=json`, `pageSize=1000`, `fields=protocolSection,derivedSection,hasResults` (ilk sayfada `countTotal=true`) |
| `fields` Doğrulaması (1 sayfalık deneme) | **GEÇTİ** — 1.000/1.000 kayıtta `protocolSection`, `derivedSection`, `hasResults` geldi; `resultsSection` **0** kayıtta geldi |
| API Sürümü (`apiVersion`) | `2.0.5` |
| Başlangıç `dataTimestamp` | `2026-11-27T10:00:05` |
| Bitiş `dataTimestamp` | `2026-11-27T10:00:05` (çekim sırasında veri **güncellenmedi**) |
| Toplam Sayfa Sayısı | `614` (`data/raw/sayfa_00001.jsonl.gz` .. `sayfa_00614.jsonl.gz`) |
| Toplam Süre | `1.347,0 sn` (`22,45 dk`, ~2,19 sn/sayfa, en az 1,3 sn hız sınırlı) |
| Kaydedilen HTTP / Ağ Hatası | `0` |

---

## 2. Ham Veri Kontrol Sonuçları (`scripts/01b_ham_veri_kontrol.py`)

### a) Kayıt Sayıları ve Tekillik

| Metrik | Değer |
| --- | --- |
| Sayfa dosyası sayısı | `614` |
| Toplam kayıt sayısı | `613.799` |
| Tekil `nctId` sayısı | `613.799` |
| Tekrarlı `nctId` sayısı | `0` (fazla satır: `0`) |
| API `totalCount` | `613.799` |
| Fark (çekilen − API `totalCount`) | `0` |

### b) Disk Kullanımı

- **`data/raw/` toplam boyutu:** `1.741,43 MB` (`1,701 GB`, `1.826.021.723` bayt)

### c) Alan Doluluk Oranları ($N = 613.799$)

| Alan | Dolu Kayıt | Doluluk (%) |
| --- | ---: | ---: |
| `hasResults` | 613.799 | 100,00% |
| `statusModule.overallStatus` | 613.799 | 100,00% |
| `statusModule.whyStopped` | 47.831 | 7,79% |
| `statusModule.studyFirstSubmitDate` | 613.799 | 100,00% |
| `statusModule.primaryCompletionDateStruct.date` | 591.906 | 96,43% |
| `statusModule.primaryCompletionDateStruct.type` | 591.843 | 96,42% |
| `designModule.studyType` | 612.809 | 99,84% |
| `designModule.phases` | 468.315 | 76,30% |
| `designModule.designInfo.allocation` | 462.758 | 75,39% |
| `designModule.designInfo.maskingInfo.masking` | 463.022 | 75,44% |
| `designModule.enrollmentInfo.count` | 606.648 | 98,83% |
| `designModule.enrollmentInfo.type` | 596.650 | 97,21% |
| `sponsorCollaboratorsModule.leadSponsor.class` | 612.809 | 99,84% |
| `conditionsModule.conditions` | 612.770 | 99,83% |
| `armsInterventionsModule.interventions` | 551.441 | 89,84% |
| `contactsLocationsModule.locations` | 552.495 | 90,01% |
| `descriptionModule.briefSummary` | 612.809 | 99,84% |
| `eligibilityModule.eligibilityCriteria` | 612.718 | 99,82% |
| `oversightModule.isFdaRegulatedDrug` | 389.885 | 63,52% |
| `derivedSection.conditionBrowseModule.meshes` | 483.373 | 78,75% |

> **Gözlem:** `studyType`, `leadSponsor.class` ve `briefSummary` alanlarındaki tam `990` (%0,16) eksik kayıt, `overallStatus = WITHHELD` olan `990` gizli/kısıtlı çalışma ile birebir örtüşmektedir.

### d) Temel Dağılımlar

#### `overallStatus`

| Değer | Sayı | Oran (%) |
| --- | ---: | ---: |
| `COMPLETED` | 336.378 | 54,80% |
| `UNKNOWN` | 98.316 | 16,02% |
| `RECRUITING` | 65.480 | 10,67% |
| `TERMINATED` | 34.845 | 5,68% |
| `NOT_YET_RECRUITING` | 30.279 | 4,93% |
| `ACTIVE_NOT_RECRUITING` | 22.304 | 3,63% |
| `WITHDRAWN` | 17.057 | 2,78% |
| `ENROLLING_BY_INVITATION` | 5.315 | 0,87% |
| `SUSPENDED` | 1.756 | 0,29% |
| `WITHHELD` | 990 | 0,16% |
| `NO_LONGER_AVAILABLE` | 546 | 0,09% |
| `AVAILABLE` | 251 | 0,04% |
| `APPROVED_FOR_MARKETING` | 245 | 0,04% |
| `TEMPORARILY_NOT_AVAILABLE` | 37 | 0,01% |

#### `studyType`

| Değer | Sayı | Oran (%) |
| --- | ---: | ---: |
| `INTERVENTIONAL` | 468.448 | 76,32% |
| `OBSERVATIONAL` | 143.282 | 23,34% |
| `EXPANDED_ACCESS` | 1.079 | 0,18% |
| `<EKSİK>` | 990 | 0,16% |

#### `hasResults`

| Değer | Sayı | Oran (%) |
| --- | ---: | ---: |
| `False` | 532.584 | 86,77% |
| `True` | 81.215 | 13,23% |

#### `leadSponsor.class`

| Değer | Sayı | Oran (%) |
| --- | ---: | ---: |
| `OTHER` | 439.999 | 71,68% |
| `INDUSTRY` | 134.050 | 21,84% |
| `OTHER_GOV` | 16.466 | 2,68% |
| `NIH` | 11.601 | 1,89% |
| `NETWORK` | 5.078 | 0,83% |
| `FED` | 4.963 | 0,81% |
| `<EKSİK>` | 990 | 0,16% |
| `INDIV` | 561 | 0,09% |
| `UNKNOWN` | 88 | 0,01% |
| `AMBIG` | 3 | 0,00% |

#### `enrollmentInfo.type`

| Değer | Sayı | Oran (%) |
| --- | ---: | ---: |
| `ACTUAL` | 382.471 | 62,31% |
| `ESTIMATED` | 214.179 | 34,89% |
| `<EKSİK>` | 17.149 | 2,79% |

---

### e) `WITHDRAWN` Çalışmalarda `enrollmentInfo` Analizi (Sızıntı Kontrolü, $N = 17.057$)

#### `enrollmentInfo.type` Dağılımı

| Tip | Sayı | Oran (%) |
| --- | ---: | ---: |
| `ACTUAL` | 16.839 | 98,72% |
| `ESTIMATED` | 178 | 1,04% |
| `<EKSİK>` | 40 | 0,23% |

#### `enrollmentInfo.count` Kovaları

| Kova | Sayı | Oran (%) |
| --- | ---: | ---: |
| `0` | 16.836 | 98,70% |
| `1-10` | 9 | 0,05% |
| `11-100` | 128 | 0,75% |
| `>100` | 66 | 0,39% |
| `<EKSİK>` | 18 | 0,11% |

#### `type × (count == 0)` Çapraz Dağılımı

| `enrollmentInfo.type` | `enrollmentInfo.count` | Sayı | Oran (%) |
| --- | --- | ---: | ---: |
| **`ACTUAL`** | **`count == 0`** | **16.835** | **98,70%** |
| `ESTIMATED` | `count > 0` | 177 | 1,04% |
| `<EKSİK>` | `count > 0` | 22 | 0,13% |
| `<EKSİK>` | `count = EKSİK` | 18 | 0,11% |
| `ACTUAL` | `count > 0` | 4 | 0,02% |
| `ESTIMATED` | `count == 0` | 1 | 0,01% |

> **Sızıntı Bulgu Özeti:** `WITHDRAWN` çalışmaların **%98,70'i** (`16.835 / 17.057`) `ACTUAL` ve `count == 0` değerine sahiptir. Bu bulgu, `PLAN.md`'deki sızıntı kuralını doğrulamakta olup `enrollmentInfo.count` (`ACTUAL`) değerinin sızıntısız modelde kesinlikle kullanılmaması gerektiğini göstermektedir.

---

### f) Türkiye Lokasyon Yazımları (`locations[].country`)

`"Turk"` veya `"Türk"` alt dizesi içeren tüm farklı ülke yazımları:

| `country` Yazımı | Lokasyon Satırı | Tekil Çalışma (`nctId`) | Not |
| --- | ---: | ---: | --- |
| `Turkey (Türkiye)` | 43.955 | **27.588** | ClinicalTrials.gov'daki standart Türkiye yazımı |
| `Turkmenistan` | 1 | 1 | `"Turk"` alt dizesi nedeniyle eşleşti (Türkiye **değil**) |

- **En az bir lokasyonu Türkiye (`Turkey (Türkiye)`) olan tekil çalışma sayısı:** `27.588`
- **Alt dize eşleşmesi toplamı (`Turk`/`Türk`):** `27.589` (`Turkmenistan` dâhil)
- **Not:** Adım 2 (Silver) ve sonraki Türkiye analizlerinde tam eşleşme olarak `country == "Turkey (Türkiye)"` kullanılmalıdır.

---

### g) Rastgele 1 Kaydın `protocolSection` Anahtar Ağacı (`nctId = NCT03661983`, en fazla 3 seviye)

```text
- identificationModule
  - nctId
  - orgStudyIdInfo
    - id
  - secondaryIdInfos[]
    - id
    - type
  - organization
    - fullName
    - class
  - briefTitle
  - officialTitle
- statusModule
  - statusVerifiedDate
  - overallStatus
  - whyStopped
  - expandedAccessInfo
    - hasExpandedAccess
  - startDateStruct
    - date
    - type
  - primaryCompletionDateStruct
    - date
    - type
  - completionDateStruct
    - date
    - type
  - studyFirstSubmitDate
  - studyFirstSubmitQcDate
  - studyFirstPostDateStruct
    - date
    - type
  - resultsFirstSubmitDate
  - resultsFirstSubmitQcDate
  - resultsFirstPostDateStruct
    - date
    - type
  - lastUpdateSubmitDate
  - lastUpdatePostDateStruct
    - date
    - type
- sponsorCollaboratorsModule
  - responsibleParty
    - type
  - leadSponsor
    - name
    - class
- oversightModule
  - oversightHasDmc
  - isFdaRegulatedDrug
  - isFdaRegulatedDevice
- descriptionModule
  - briefSummary
  - detailedDescription
- conditionsModule
  - conditions[]
  - keywords[]
- designModule
  - studyType
  - phases[]
  - designInfo
    - allocation
    - interventionModel
    - primaryPurpose
    - maskingInfo (alt alanlar > 3. seviye)
  - enrollmentInfo
    - count
    - type
- armsInterventionsModule
  - armGroups[]
    - label
    - type
    - description
    - interventionNames (alt alanlar > 3. seviye)
  - interventions[]
    - type
    - name
    - description
    - armGroupLabels (alt alanlar > 3. seviye)
    - otherNames (alt alanlar > 3. seviye)
- outcomesModule
  - primaryOutcomes[]
    - measure
    - description
    - timeFrame
- eligibilityModule
  - eligibilityCriteria
  - healthyVolunteers
  - sex
  - minimumAge
  - maximumAge
  - stdAges[]
- contactsLocationsModule
  - overallOfficials[]
    - name
    - affiliation
    - role
  - locations[]
    - facility
    - city
    - state
    - zip
    - country
    - geoPoint (alt alanlar > 3. seviye)
- ipdSharingStatementModule
  - ipdSharing
  - description
  - infoTypes[]
  - timeFrame
  - accessCriteria
  - url
```

---

## 3. Karşılaşılan Hatalar ve Çözümleri

- Veri çekimi (`scripts/01_veri_cek.py`) ve akış kontrolü (`scripts/01b_ham_veri_kontrol.py`) sırasında hiçbir HTTP hatası, zaman aşımı, 429 hız sınırı hatası veya JSON ayrıştırma hatası yaşanmadı.
- `Turkmenistan` kaydının `"Turk"` alt dizesi ile yakalanması tespit edilip raporlandı; Adım 2'de yalnızca `Turkey (Türkiye)` eşleşmesi kullanılacak.

---

## 4. Git Durumu

- `git config user.name` (`hayrettinES`) ve `user.email` (`efeakpolat1352@gmail.com`) ayarlıdır.
- `.gitignore` ile `data/`, `.venv/`, `models/`, `tools/hadoop/` dışlanmış olup ilk commit (`Adım 0-1: ortam kurulumu ve ham veri çekimi`) atıldı.
