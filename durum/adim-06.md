# Adım 6 Raporu — Spark MLlib Modelleme, Sızıntı Ablasyonu ve Adalet Denetimi

**Tarih:** 2026-12-01  
**Betik:** `scripts/06a_mllib_model.py`  
**Çıktılar:** `models/mllib_en_iyi` (Spark `PipelineModel`, S2 GBT), `data/delta/tahmin_test_mllib`, `data/delta/_adim06_mllib.json`, `reports/figures/10..14_*.png`

---

## 1. Veri Bölümü ve Metodoloji

- **Ana evren (`gold_features`, `etiket IS NOT NULL`):** Toplam **213.739** olgun girişimsel çalışma.
  - **Eğitim (2008–2016):** `125.026`
  - **Doğrulama (2017–2018):** `32.407`
  - **Test (2019–2023):** `56.306` (`47.533` kayboldu = `%84,42`, `8.773` bildirildi = `%15,58`)
- **Sızıntısız doğrulama protokolü:** Hiperparametre seçimi ve dengeli doğruluğu maksimize eden karar eşiği (`τ`) yalnızca `egitim` → `dogrulama` üzerinde yapılmıştır. Seçilen hiperparametrelerle model `egitim + dogrulama` birleşiminde yeniden eğitilip `test` üzerinde **tek sefer** değerlendirilmiştir.
- **Özellik setleri:**
  - **S1** (`13` kat + `62` sayısal): Yalnız kayıt anında bilinen güvenli özellikler (sponsor geçmişi hariç).
  - **S2** (`13` kat + `65` sayısal): S1 + katı zamansal sponsor geçmişi (`sponsor_onceki_calisma`, `sponsor_onceki_bildirme_orani`, `sponsor_gecmis_yok`).
  - **S3** (`16` kat + `70` sayısal): S2 + kayıt sonrası sızıntılı `sz_*` alanları (ablasyon için).
  - **S4** (`3` kat + `5` sayısal): Yalnızca sızıntılı `sz_*` alanları.

---

## 2. Model × Özellik Seti Performans Tablosu (Test Seti, N = 56.306)

| Özellik Seti | Model | Doğrulama ROC-AUC | Test ROC-AUC | PR-AUC (kayboldu) | PR-AUC (bildirildi) | Dengeli Doğruluk | F1 (kayboldu) | F1 (bildirildi) | Brier | Eşik (`τ`) | Seçilen Hiperparametreler | Süre (sn) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Taban | Çoğunluk | — | 0,5000 | 0,8442 | 0,1558 | 0,5000 | 0,9155 | 0,0000 | 0,1420 | 0,50 | sabit `p = 0,7409` | — |
| **S1** | LR | 0,8247 | 0,8441 | 0,9630 | 0,4933 | 0,7458 | 0,8933 | 0,5300 | 0,1016 | 0,71 | `regParam=0.01, elasticNet=0.5` | 61,81 |
| **S1** | RF | 0,8421 | 0,8593 | 0,9678 | 0,5368 | 0,7648 | 0,8794 | 0,5328 | 0,0990 | 0,73 | `numTrees=200, maxDepth=12` | 222,38 |
| **S1** | **GBT** | 0,8430 | **0,8677** | 0,9690 | 0,5524 | 0,7898 | 0,8762 | 0,5517 | 0,0950 | 0,79 | `maxIter=100, maxDepth=5` | 572,88 |
| **S2** | LR | 0,8393 | 0,8645 | 0,9686 | 0,5337 | 0,7644 | 0,9005 | 0,5580 | 0,0958 | 0,72 | `regParam=0.01, elasticNet=0.5` | 114,42 |
| **S2** | RF | 0,8545 | 0,8755 | 0,9717 | 0,5710 | 0,7803 | 0,8995 | 0,5719 | 0,0950 | 0,70 | `numTrees=100, maxDepth=12` | 211,22 |
| **S2** | **GBT (En İyi Güvenli)** | **0,8550** | **0,8812** | **0,9723** | **0,5815** | **0,8143** | 0,8851 | **0,5823** | **0,0914** | 0,80 | `maxIter=100, maxDepth=5` | 737,89 |
| **S3** | LR | 0,8712 | 0,8908 | 0,9760 | 0,6101 | 0,7946 | 0,9110 | 0,6025 | 0,0869 | 0,71 | `regParam=0.01, elasticNet=0.5` (S2) | 130,64 |
| **S3** | RF | 0,8829 | 0,9033 | 0,9787 | 0,6490 | 0,8201 | 0,9112 | 0,6247 | 0,0879 | 0,68 | `numTrees=100, maxDepth=12` (S2) | 184,92 |
| **S3** | **GBT** | 0,9010 | **0,9173** | 0,9819 | **0,6929** | 0,8465 | 0,8914 | 0,6153 | 0,0830 | 0,73 | `maxIter=100, maxDepth=5` (S2) | 455,12 |
| **S4** | **LR** | 0,7449 | **0,7398** | 0,9335 | 0,3771 | 0,6719 | 0,7672 | 0,3877 | 0,1447 | 0,67 | `regParam=0.01, elasticNet=0.5` (S2) | 31,66 |
| **S4** | RF | 0,7086 | 0,7379 | 0,9320 | 0,3907 | 0,6273 | 0,8609 | 0,3630 | 0,1389 | 0,68 | `numTrees=100, maxDepth=12` (S2) | 63,81 |
| **S4** | GBT | 0,7157 | 0,7077 | 0,9205 | 0,3804 | 0,6566 | 0,8422 | 0,3935 | 0,1473 | 0,64 | `maxIter=100, maxDepth=5` (S2) | 318,05 |

- **En iyi sızıntısız model (S2 GBT) karışıklık matrisi:** `TN = 7.074`, `FP = 1.699`, `FN = 8.449`, `TP = 39.084` (`FPR = 0,1937`).

### Sızıntı Ablasyonu Yorumu
1. **Sponsor geçmişinin gerçek katkısı (S1 → S2):** Katı zamansal kuralla (yalnız önceki kayıt ve bildirimler) hesaplanan 3 sponsor geçmişi özelliği eklendiğinde GBT test ROC-AUC `0,8677 → 0,8812` (`+0,0135`), azınlık sınıf PR-AUC (bildirildi) `0,5524 → 0,5815` (`+0,0291`), dengeli doğruluk `0,7898 → 0,8143` (`+0,0245`) yükselmiştir.
2. **Sızıntılı alanların yapay şişirmesi (S2 → S3):** Kayıt sonrasında güncellenen `sz_*` alanları (`sz_enrollment_count/type`, `sz_n_locations`, `sz_last_update_yil` vb.) modele katıldığında GBT ROC-AUC `0,8812 → 0,9173` (`+0,0361`), PR-AUC (bildirildi) ise `0,5815 → 0,6929` (`+0,1114`) sıçramaktadır. Bu artış gerçek bir erken uyarı gücü değil, çalışma tamamlandıktan veya durdurulduktan sonra oluşan kayıt izlerinin hedefi sızdırmasıdır.
3. **Yalnızca sızıntı (S4):** Sadece 8 `sz_*` alanı bile tek başına `0,7398` ROC-AUC ve `0,3907` PR-AUC (bildirildi) üretebilmektedir; bu da bu alanların kayıt anı tahmin modelinden dışlanması gerektiğini nicel olarak kanıtlar.

---

## 3. Ek Deneyler ve Duyarlılık Analizleri (S2 GBT Üzerinde)

### 3.1. Sınıf Ağırlığı (`weightCol`) Karşılaştırması

| Kurulum | Test ROC-AUC | PR-AUC (kayboldu) | PR-AUC (bildirildi) | Dengeli Doğruluk | F1 (bildirildi) | Brier | Eşik (`τ`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ağırlıksız (Ana S2 GBT) | **0,8812** | **0,9723** | **0,5815** | **0,8143** | **0,5823** | **0,0914** | 0,80 |
| Dengeli Sınıf Ağırlıklı | 0,8800 | 0,9722 | 0,5771 | 0,8101 | 0,5782 | 0,1220 | 0,57 |

- Ters frekanslı sınıf ağırlıklandırması sıralama veya dengeli doğrulukta kazanç sağlamamış, buna karşılık olasılık kalibrasyonunu belirgin biçimde bozmuştur (Brier `0,0914 → 0,1220`). Bu nedenle ana model olarak **ağırlıksız S2 GBT + doğrulama eşiği ayarı (`τ = 0,80`)** seçilmiştir.

### 3.2. Zamansal Bölme vs Rastgele %70/%30 Bölme

| Bölme Yöntemi | Test N | Test Bildirildi Taban Oranı | Test ROC-AUC | PR-AUC (kayboldu) | PR-AUC (bildirildi) | Dengeli Doğruluk | Brier |
|---|---:|---:|---:|---:|---:|---:|---:|
| Zamansal (2019–2023 Test) | 56.306 | `%15,58` | 0,8812 | 0,9723 | 0,5815 | 0,8143 | 0,0914 |
| Rastgele %70/%30 (2008–2023) | 63.893 | `%23,18` | 0,8759 | 0,9547 | 0,6854 | 0,8049 | 0,1118 |

- **Taban oran farkı açıklaması:** İki bölmede ROC-AUC değerleri birbirine çok yakındır (`0,8812` vs `0,8759`); yani modelin sıralama gücü zamansal kaymaya karşı oldukça dayanıklıdır. Buna karşın rastgele bölmede `PR-AUC (bildirildi)` değerinin `0,5815` yerine `0,6854` görünmesi, modelin daha iyi öğrenmesinden değil, rastgele test kümesinde eski yılların (2008–2018) yüksek bildirme oranı nedeniyle `bildirildi` taban oranının `%15,58`'den `%23,18`'e çıkmasından kaynaklanmaktadır (aynı nedenle `PR-AUC (kayboldu)` da `%84,42` → `%76,82` taban değişimiyle `0,9723`'ten `0,9547`'ye inmiştir).

### 3.3. Üç Sınıflı Model (`etiket_uclu`, S2, Test N = 56.306)

| Model | Makro-F1 | Bildirildi (0, N=8.773) P / R / F1 | Erken Sonlanma (1, N=7.441) P / R / F1 | Sonuçsuz Tamamlanma (2, N=40.092) P / R / F1 |
|---|---:|---|---|---|
| `LR_multinomial` | **0,5273** | 0,5450 / 0,5406 / 0,5428 | 0,5326 / 0,0923 / **0,1574** | 0,8225 / 0,9501 / 0,8817 |
| `RF_uclu` | 0,4967 | 0,5434 / 0,5610 / 0,5521 | 0,8341 / 0,0257 / **0,0498** | 0,8228 / 0,9650 / 0,8882 |

- **Bulgu:** `sonucsuz_tamamlanma` (F1 `0,88–0,89`) ve `bildirildi` (F1 `0,54–0,55`) sınıfları makul ölçüde ayrılabilirken, `erken_sonlanma` sınıfının duyarlılığı çok düşüktür (`%9,2` LR, `%2,6` RF; F1 en çok `0,1574`). Erken sonlanmalar büyük ölçüde çalışma başladıktan sonraki öngörülemez olaylardan (hasta bulamama, ara güvenlik durdurması, fon kesintisi) doğduğu için kayıt anı yapısal özellikleriyle önceden ayırt edilmesi güçtür.

### 3.4. Duyarlılık Analizi (`etiket_unknown_dahil`, S2 GBT)

- `UNKNOWN` durumundaki çalışmalar "kayboldu = 1" olarak dahil edildiğinde test kümesi `75.301` çalışmaya çıkmaktadır (`TN = 6.957, FP = 1.816, FN = 8.650, TP = 57.878`).
- **Metrikler:** Test ROC-AUC = **`0,9018`**, PR-AUC (kayboldu) = **`0,9834`**, PR-AUC (bildirildi) = **`0,5667`**, Dengeli Doğruluk = **`0,8315`**, Brier = **`0,0699`** (`τ = 0,80`).
- `UNKNOWN` çalışmaları çoğunlukla ABD dışı ve düşük bildirimli profilde olduğundan sınıflandırma ayrımı daha da yükselmekte, ancak `bildirildi` PR-AUC değeri (`0,5815 → 0,5667`) kararlı kalmaktadır; ana sonuçlar `UNKNOWN` tanımına duyarlı değildir.

---

## 4. Alt Grup Performansı ve Adalet Denetimi (S2 GBT, Test Seti, τ = 0,80)

| Boyut | Alt Grup | N | Gerçek Kayboldu (%) | Test ROC-AUC | PR-AUC (bildirildi) | Yanlış Pozitif Oranı (FPR) | Dengeli Doğruluk |
|---|---|---:|---:|---:|---:|---:|---:|
| `has_tr_site` | `True` (Türkiye merkezli) | 4.451 | 96,07 | 0,9179 | 0,6165 | 0,2686 | 0,8568 |
| `has_tr_site` | `False` | 51.855 | 83,42 | 0,8735 | 0,5796 | 0,1921 | 0,8071 |
| `has_us_site` | `True` (ABD merkezli) | 17.714 | 62,82 | 0,7553 | 0,6303 | **0,1023** | 0,6590 |
| `has_us_site` | `False` (ABD dışı) | 38.592 | 94,33 | 0,8401 | 0,3922 | **0,4687** | 0,7382 |
| `lead_sponsor_class` | `INDUSTRY` | 14.564 | 71,79 | 0,8321 | 0,6499 | 0,1074 | 0,7456 |
| `lead_sponsor_class` | `OTHER` (Akademi/Hastane) | 39.724 | 88,99 | 0,8828 | 0,5022 | 0,2762 | 0,8046 |
| `lead_sponsor_class` | `OTHER_GOV` (Kamu) | 1.269 | 97,32 | **0,6449** | **0,0788** | **0,9412** | 0,5229 |
| `ana_alan` | `Nervous System Diseases` | 5.455 | 84,67 | 0,8858 | 0,5634 | 0,1854 | 0,8238 |
| `ana_alan` | `Neoplasms` | 5.032 | 85,83 | 0,8323 | 0,4276 | 0,2104 | 0,7746 |
| `ana_alan` | `Infections` | 4.979 | 76,90 | 0,8457 | 0,6222 | 0,1574 | 0,7809 |
| `ana_alan` | `Cardiovascular Diseases` | 3.786 | 85,97 | 0,8644 | 0,5493 | 0,2580 | 0,7942 |
| `ana_alan` | `Mental Disorders` | 3.339 | 79,75 | 0,8744 | 0,5920 | 0,1805 | 0,8065 |
| `ana_alan` | `Pathological Conditions...` | 3.315 | 89,68 | 0,9043 | 0,5957 | 0,2339 | 0,8333 |

### Adalet ve Etik Yorumu
- **Aşırı damgalama riski (FPR eşitsizliği):** Tek bir küresel eşik (`τ = 0,80`) kullanıldığında, **gerçekte sonuç bildirecek** çalışmaların "kaybolur" diye yanlış işaretlenme oranı (FPR) alt gruplar arasında keskin biçimde açılmaktadır:
  - **ABD içi (`has_us_site=True`) FPR = `0,1023`** iken **ABD dışı (`has_us_site=False`) FPR = `0,4687`** (4,6 kat yüksek).
  - **`OTHER_GOV` (ABD dışı kamu kurumları) FPR = `0,9412`** (`ROC-AUC = 0,6449`, `PR-AUC bildirildi = 0,0788`); yani sonuç bildirecek kamu çalışmalarının `%94`'ü yanlışlıkla "kaybolur" sınıfına atılmaktadır.
  - Benzer biçimde `OTHER` (akademi) grubunda FPR `0,2762`, `INDUSTRY` grubunda ise `0,1074`'tür.
- **Sonuç:** Model, FDAAA yasal zorunluluğu nedeniyle yüksek bildirim gösteren ABD/endüstri örüntülerini güçlü biçimde öğrendiğinden, ABD dışı ve kamu çalışmalarını sistematik olarak yüksek riskli görmektedir. Bu nedenle model **yaptırım veya bireysel kurum puanlama** amacıyla değil, yalnızca **destek/hatırlatma önceliklendirmesi** için ve alt grup bazlı kalibrasyon uyarısıyla kullanılmalıdır.

---

## 5. Yorumlanabilirlik (S2 GBT Özellik Önemi ve S2 LR Odds Oranları)

### 5.1. S2 GBT İlk 20 Özellik Önemi (Gain Payı)

| Sıra | Özellik | Önem | Sıra | Özellik | Önem |
|---:|---|---:|---:|---|---:|
| 1 | `has_us_site_d` | 0,08909 | 11 | `ipd_sharing=YES` | 0,02474 |
| 2 | `kayit_yili` | 0,08755 | 12 | `n_collaborators` | 0,02465 |
| 3 | `sponsor_onceki_calisma` | 0,06719 | 13 | `responsible_party_type=BILINMIYOR` | 0,02375 |
| 4 | `n_primary_outcomes` | 0,06244 | 14 | `ipd_sharing=BILINMIYOR` | 0,02311 |
| 5 | `sponsor_onceki_bildirme_orani` | 0,06028 | 15 | `faz_3` | 0,02049 |
| 6 | `n_secondary_outcomes` | 0,05365 | 16 | `mt_DEVICE` | 0,02038 |
| 7 | `lead_sponsor_class=INDUSTRY` | 0,03592 | 17 | `n_arm_groups` | 0,01843 |
| 8 | `lead_sponsor_class=FED` | 0,03348 | 18 | `is_fda_regulated_drug=true` | 0,01570 |
| 9 | `mt_DRUG` | 0,02971 | 19 | `uygunluk_uzunlugu` | 0,01544 |
| 10 | `faz_1` | 0,02529 | 20 | `faz_2` | 0,01266 |

### 5.2. S2 Lojistik Regresyon En Güçlü Katsayılar (Standardize Özellikler, `exp(β)` = Odds Oranı)

**Kaybolma riskini en çok ARTIRAN 20 özellik (`OR > 1`):**

| Sıra | Özellik | Katsayı (`β`) | Odds Oranı | Sıra | Özellik | Katsayı (`β`) | Odds Oranı |
|---:|---|---:|---:|---:|---|---:|---:|
| 1 | `faz_1` | +0,3525 | 1,4226 | 11 | `primaryPurpose=DEVICE_FEASIBILITY` | +0,0314 | 1,0319 |
| 2 | `kayit_yili` | +0,3130 | 1,3675 | 12 | `is_fda_regulated_drug=false` | +0,0239 | 1,0242 |
| 3 | `responsible_party_type=BILINMIYOR` | +0,2562 | 1,2920 | 13 | `geriye_donuk_kayit` | +0,0225 | 1,0227 |
| 4 | `lead_sponsor_class=OTHER` | +0,1028 | 1,1082 | 14 | `primaryPurpose=BILINMIYOR` | +0,0218 | 1,0220 |
| 5 | `faz_erken1` | +0,0785 | 1,0816 | 15 | `ozet_uzunlugu` | +0,0187 | 1,0189 |
| 6 | `mt_PROCEDURE` | +0,0537 | 1,0552 | 16 | `ana_alan=Neoplasms` | +0,0158 | 1,0159 |
| 7 | `ipd_sharing=BILINMIYOR` | +0,0514 | 1,0527 | 17 | `ha_neoplasms` | +0,0158 | 1,0159 |
| 8 | `lead_sponsor_class=OTHER_GOV` | +0,0467 | 1,0478 | 18 | `sponsor_gecmis_yok` | +0,0075 | 1,0075 |
| 9 | `mt_DIETARY_SUPPLEMENT` | +0,0424 | 1,0433 | 19 | `baslangic_bos` | +0,0049 | 1,0049 |
| 10 | `mt_OTHER` | +0,0319 | 1,0324 | 20 | `masking=BILINMIYOR` | +0,0028 | 1,0028 |

**Kaybolma riskini en çok AZALTAN 20 özellik (`OR < 1`, yani bildirmeyi artıranlar):**

| Sıra | Özellik | Katsayı (`β`) | Odds Oranı | Sıra | Özellik | Katsayı (`β`) | Odds Oranı |
|---:|---|---:|---:|---:|---|---:|---:|
| 1 | `has_us_site_d` | -0,6070 | 0,5450 | 11 | `sponsor_onceki_calisma` | -0,1121 | 0,8940 |
| 2 | `sponsor_onceki_bildirme_orani` | -0,2581 | 0,7725 | 12 | `ipd_sharing=NO` | -0,1063 | 0,8992 |
| 3 | `mt_DRUG` | -0,2543 | 0,7754 | 13 | `faz_4` | -0,0979 | 0,9068 |
| 4 | `mt_DEVICE` | -0,1849 | 0,8312 | 14 | `mt_BIOLOGICAL` | -0,0965 | 0,9080 |
| 5 | `lead_sponsor_class=INDUSTRY` | -0,1622 | 0,8503 | 15 | `is_fda_regulated_device=true` | -0,0961 | 0,9084 |
| 6 | `faz_3` | -0,1454 | 0,8647 | 16 | `is_fda_regulated_drug=true` | -0,0854 | 0,9181 |
| 7 | `faz_2` | -0,1304 | 0,8778 | 17 | `lead_sponsor_class=FED` | -0,0641 | 0,9380 |
| 8 | `ipd_sharing=YES` | -0,1285 | 0,8795 | 18 | `uygunluk_uzunlugu` | -0,0514 | 0,9499 |
| 9 | `n_secondary_outcomes` | -0,1197 | 0,8872 | 19 | `n_collaborators` | -0,0326 | 0,9679 |
| 10 | `n_primary_outcomes` | -0,1152 | 0,8912 | 20 | `n_arm_groups` | -0,0285 | 0,9719 |

---

## 6. Üretilen Grafikler

1. `reports/figures/10_roc_pr_egrileri.png` — Test ROC ve azınlık sınıfı (`bildirildi`) PR eğrileri (S1–S4 en iyi modeller).
2. `reports/figures/11_ozellik_onemi.png` — S2 GBT ilk 20 özellik önemi (Gain payı).
3. `reports/figures/12_sizinti_ablasyonu.png` — S1, S2, S3 ve S4 için Test ROC-AUC ve PR-AUC (`bildirildi`) ablasyon çubuk grafiği.
4. `reports/figures/13_kalibrasyon.png` — S1, S2 ve S3 güvenilirlik (kalibrasyon) eğrileri (10 kova, Brier skorları).
5. `reports/figures/14_alt_grup_performans.png` — Alt gruplara göre Test ROC-AUC ve Yanlış Pozitif Oranı (FPR) adalet denetimi.

---

## 7. Çalışma Notları

- **Eşzamanlı Spark geçici dizin çakışması ve düzeltme:** İlk koşularda yaşanan beklenmedik çöküşlerin nedeninin `scripts/spark_oturum.py` içindeki `eski_spark_tmp_temizle()` fonksiyonunun aktif çalışan başka bir Spark işinin `data/_spark_tmp/spark-*` klasörünü silmesi olduğu tespit edildi. Claude bu fonksiyonu yalnızca **6 saatten eski** `spark-*` klasörlerini silecek şekilde düzeltti; ayrıca proje kuralı olarak bir Spark işi çalışırken ikinci bir Spark betiği başlatılmaması benimsendi.
- **Checkpoint ve devam ettirilebilirlik:** `scripts/06a_mllib_model.py` model ve deney bazlı checkpoint (`data/delta/_adim06_ckpt/`) + `nctId` sıralı deterministik test olasılığı kaydıyla güncellendi; toplam son koşu `1.437,17 sn` sürdü ve Claude tarafından `sklearn` ile bağımsız doğrulandı.
- **S3 ve S4 ablasyon hiperparametreleri:** S3 ve S4 ablasyon setleri için ayrı ızgara araması yapılmamış, her model ailesi S2'de seçilen en iyi hiperparametrelerle (LR: `regParam=0.01, elasticNetParam=0.5`; RF: `numTrees=100, maxDepth=12`; GBT: `maxIter=100, maxDepth=5`) eğitilmiştir. Bu tercih hem gereksiz hesaplama süresini önlemek hem de özellik seti etkisini aynı model kapasitesi altında adil biçimde ölçmek içindir.
