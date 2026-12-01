# Adım 9 Raporu — PubMedBERT İnce Ayarı, TF-IDF Tabanı ve Metin Füzyonu

**Tarih:** 2026-12-01  
**Betikler:** `scripts/09a_metin_hazirla.py`, `scripts/09b_tfidf_taban.py`, `scripts/09c_pubmedbert.py`, `scripts/09d_birlesim.py`  
**Model:** `microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext` (PyTorch CUDA `fp16`, RTX 4050 Laptop GPU 6 GB)  
**Çıktılar:** `models/pubmedbert_kayip`, `data/delta/tahmin_test_tfidf`, `data/delta/tahmin_test_bert`, `reports/figures/20_metin_ablasyonu.png`, `reports/figures/21_metin_sizinti_kaliplari.png`

---

## 1. Ana Soruya Net Yanıt: Yapılandırılmış Alanlara Metin Eklemek Kazandırır mı?

**Evet — yapılandırılmış özelliklere metin eklemek istatistiksel olarak anlamlı (`p < 0,001`) ancak mütevazı bir kazanç sağlamaktadır.**  
Aynı eğitim dönemi (`2008–2016`, `egitim`) üzerinde adil biçimde karşılaştırıldığında, yalnızca yapılandırılmış özelliklerle eğitilen `S2 GBT (yalnız eğitim)` modeline (`ROC-AUC = 0,8598`, `PR-AUC bildirildi = 0,5357`, `Brier = 0,1023`) geç füzyon (late fusion) ile **PubMedBERT (`metin_maskeli`)** eklendiğinde test performansı **`ROC-AUC = 0,8676`** (`Δ = +0,0078`, `%95 GA [+0,0066; +0,0091]`, `p < 0,001`), **`PR-AUC(bildirildi) = 0,5500`** (`Δ = +0,0143`, `%95 GA [+0,0111; +0,0175]`, `p < 0,001`), dengeli doğruluk `0,7811 → 0,7913` ve Brier `0,1023 → 0,0961` düzeyine yükselmektedir. **TF-IDF** füzyonu da daha küçük ama anlamlı bir katkı sunar (`ΔROC = +0,0030`, `ΔPR = +0,0059`, `p < 0,001`); PubMedBERT hem tek başına (`0,8253` vs `0,7566`) hem füzyonda (`ΔROC = +0,0049`, `ΔPR = +0,0084`) TF-IDF'den anlamlı biçimde üstündür.

Pratik perspektiften bakıldığında ise önemli bir karşıt bulgu dikkat çeker: Adım 6'da `egitim + dogrulama` (`2008–2018`, `+32.407` daha güncel çalışma) ile eğitilen yapısal `S2 GBT (eg+dog)` modeli tek başına **`0,8812` ROC-AUC** ve **`0,5815` PR-AUC(bildirildi)** değerine ulaşmaktadır. Yani **yapısal modele 2 yıl daha güncel eğitim verisi eklemek (`+0,0214` ROC-AUC), 40.000 çalışmalık PubMedBERT metin füzyonundan (`+0,0078` ROC-AUC) daha büyük kazanç sağlamaktadır**. Metin faydalı bir tamamlayıcı sinyal üretmekte, ancak birincil belirleyici yapısal/kurumsal/zamansal özellikler olmaya devam etmektedir.

---

## 2. Örneklem Boyutları, Eğitim Süreleri ve GPU Bellek Kullanımı

| Bileşen | Eğitim N | Doğrulama N | Test N | Süre | Tepe GPU VRAM |
|---|---:|---:|---:|---:|---:|
| `09a_metin_hazirla.py` (Spark) | 125.026 (→ 40.000 örn.) | 32.407 (→ 6.000 örn.) | 56.306 (tamamı) | 139,3 sn | — |
| `09b_tfidf_taban.py` (Spark MLlib, 2 model) | 125.026 (tam) | 32.407 (tam) | 56.306 (tamamı) | 507,9 sn | — |
| `09c_pubmedbert.py` — **Maskeli (ANA, 2 epoch)** | 40.000 (`%73,27` kayb.) | 6.000 (`%77,60` kayb.) | 56.306 (`%84,42` kayb.) | Ep1: 1.628,2 sn · Ep2: 813,0 sn · İnf: 306,0 sn (Top: **2.819,9 sn**) | **4.329,5 MB** |
| `09c_pubmedbert.py` — **Maskesiz (1 epoch)** | 40.000 | 6.000 | 56.306 | Ep1: 810,7 sn · İnf: 390,0 sn (Top: **1.205,1 sn**) | **4.329,8 MB** |
| `09d_birlesim.py` (Spark GBT + Bootstrap) | 125.026 | 32.407 / 6.000 | 56.306 | 578,8 sn | — |

- **Zaman bütçesi denetimi:** `metin_maskeli` ilk 200 adım `82,8 sn` sürdü → tahmini 1 epoch `17,26 dk < 30 dk` olduğundan eğitim örneklemi `25.000`'e düşürülmeden tam **`40.000`** ile eğitildi.
- **Erken durdurma:** `metin_maskeli` Epoch 1'de `val_ROC = 0,8089` (loss `0,4961`), Epoch 2'de `val_ROC = 0,8089` (loss `0,4289`) verdi; doğrulama ROC-AUC artmadığı için **Epoch 1** en iyi model olarak `models/pubmedbert_kayip` altına kaydedildi.

---

## 3. Metin Sızıntısı Denetimi ve Maskeleme Etkisi (`N = 213.739`)

Metin birleşimi: `briefTitle + " [SEP] " + brief_summary + " [SEP] " + eligibility_criteria`. Tüm 213.739 etiketli çalışmada (`kayboldu=1: 164.293`, `kayboldu=0: 49.446`) şüpheli kalıpların görülme oranları:

| Kalıp | Kayboldu = 1 (`n`, `%`) | Bildirildi = 0 (`n`, `%`) | Fark (`1 − 0`, yp) | Oran (`1 / 0`) |
|---|---:|---:|---:|---:|
| `results` | 31.548 (`%19,202`) | 10.720 (`%21,680`) | −2,478 | 0,89× |
| `completed` | 7.458 (`%4,539`) | 4.133 (`%8,359`) | −3,820 | 0,54× |
| `participants were` | 1.035 (`%0,630`) | 266 (`%0,538`) | +0,092 | 1,17× |
| `withdrawn` | 915 (`%0,557`) | 620 (`%1,254`) | −0,697 | 0,44× |
| `were enrolled` | 523 (`%0,318`) | 137 (`%0,277`) | +0,041 | 1,15× |
| `terminated` | 360 (`%0,219`) | 114 (`%0,231`) | −0,012 | 0,95× |
| `enrolled patients` | 207 (`%0,126`) | 71 (`%0,144`) | −0,018 | 0,88× |
| `suspended` | 123 (`%0,075`) | 36 (`%0,073`) | +0,002 | 1,03× |
| `was stopped` | 54 (`%0,033`) | 41 (`%0,083`) | −0,050 | 0,40× |
| `stopped early` | 6 (`%0,004`) | 3 (`%0,006`) | −0,002 | 0,67× |
| `study was halted` | 0 (`%0,000`) | 1 (`%0,002`) | −0,002 | 0,00× |

- **Maskeleme kapsamı ve etkisi:** Durum/durdurma ve gerçekleşen katılımcı ifadeleri `[MASK]` ile değiştirildiğinde toplam **`4.655` çalışma (`%2,18`)** maskelenmiştir (`kayboldu=1: %2,03`, `kayboldu=0: %2,66`). Hem TF-IDF (`0,7566` vs `0,7566`) hem PubMedBERT (`0,8253` maskeli vs `0,8239` maskesiz) maskeleme ile performans kaybetmemiştir; bu da metin modellerinin sonradan yazılmış durum kalıplarından değil, tasarım/hastalık/uygunluk dilinden gerçek sinyal öğrendiğini gösterir.

---

## 4. Ablasyon Tablosu (Tüm Test Seti, `N = 56.306`, Aynı `nctId`'ler)

| Model | Test ROC-AUC (`%95 GA`) | PR-AUC Bildirildi (`%95 GA`) | PR-AUC Kayboldu | Dengeli Doğruluk | F1 (bildirildi) | Brier | Eşik (`τ`) |
|---|---|---|---|---:|---:|---:|---:|
| **S2 GBT (eg+dog, Adım 6)** | **0,8812** `[0,8775; 0,8846]` | **0,5815** `[0,5697; 0,5934]` | 0,9723 | 0,8143 | 0,5823 | 0,0914 | 0,80 |
| **S2 GBT (yalnız eğitim)** | **0,8598** `[0,8559; 0,8636]` | **0,5357** `[0,5240; 0,5474]` | 0,9673 | 0,7811 | 0,5296 | 0,1023 | 0,77 |
| TF-IDF (maskeli, eg+dog) | 0,7566 `[0,7505; 0,7616]` | 0,3843 `[0,3734; 0,3949]` | 0,9325 | 0,6995 | 0,4308 | 0,1274 | 0,78 |
| TF-IDF (maskesiz, eg+dog) | 0,7566 `[0,7506; 0,7617]` | 0,3844 `[0,3734; 0,3949]` | 0,9325 | 0,6999 | 0,4312 | 0,1274 | 0,78 |
| **PubMedBERT (maskeli)** | **0,8253** `[0,8210; 0,8295]` | **0,4485** `[0,4370; 0,4596]` | 0,9591 | 0,7501 | 0,4808 | 0,1179 | 0,73 |
| PubMedBERT (maskesiz, 1 ep.) | 0,8239 `[0,8195; 0,8281]` | 0,4484 `[0,4354; 0,4595]` | 0,9592 | 0,7463 | 0,4756 | 0,1115 | 0,77 |
| **GBT (eg) + TF-IDF Füzyon** | **0,8627** `[0,8587; 0,8668]` | **0,5417** `[0,5298; 0,5529]` | 0,9678 | 0,7879 | 0,5194 | 0,0975 | 0,84 |
| **GBT (eg) + PubMedBERT Füzyon** | **0,8676** `[0,8636; 0,8714]` | **0,5500** `[0,5382; 0,5617]` | 0,9697 | 0,7913 | 0,5413 | 0,0961 | 0,81 |

- **Geç füzyon katsayıları (doğrulama setinde öğrenilen lojistik regresyon):**
  - `GBT + TF-IDF` (`N=32.407`): `w_gbt = 0,9136`, `w_tfidf = 0,1590`, `sabit = 0,0968` (`val_ROC = 0,8562`).
  - `GBT + PubMedBERT` (`N=6.000`): `w_gbt = 0,7568`, `w_bert = 0,3862`, `sabit = 0,1631` (`val_ROC = 0,8567`).

---

## 5. Eşleştirilmiş Bootstrap (`1.000` Tekrar) ve Türkiye Alt Grubu

### 5.1. Eşleştirilmiş Bootstrap Fark Testleri (Test Seti, `N = 56.306`)

| Karşılaştırma | `Δ ROC-AUC` (`%95 GA`) | `p` | `Δ PR-AUC Bildirildi` (`%95 GA`) | `p` |
|---|---|---:|---|---:|
| **GBT + PubMedBERT − S2 GBT (yalnız eğ.)** | **+0,0078** `[+0,0066; +0,0091]` | `< 0,001` | **+0,0143** `[+0,0111; +0,0175]` | `< 0,001` |
| **GBT + TF-IDF − S2 GBT (yalnız eğ.)** | **+0,0030** `[+0,0020; +0,0039]` | `< 0,001` | **+0,0059** `[+0,0030; +0,0089]` | `< 0,001` |
| **GBT + PubMedBERT − GBT + TF-IDF** | **+0,0049** `[+0,0037; +0,0061]` | `< 0,001` | **+0,0084** `[+0,0050; +0,0121]` | `< 0,001` |

### 5.2. Türkiye Alt Grubu (`has_tr_site == True`, Test `N = 4.451`)

| Model | Test ROC-AUC | PR-AUC (bildirildi) | Dengeli Doğruluk | F1 (bildirildi) | Brier |
|---|---:|---:|---:|---:|---:|
| S2 GBT (eg+dog, Adım 6) | 0,9179 | 0,6165 | 0,8568 | 0,6755 | 0,0216 |
| S2 GBT (yalnız eğitim) | **0,9113** | 0,5862 | 0,8495 | 0,5525 | 0,0273 |
| PubMedBERT (maskeli) | 0,8680 | 0,5689 | 0,8519 | 0,6081 | 0,0272 |
| GBT + TF-IDF Füzyon | 0,9074 | **0,5980** | 0,8518 | 0,5497 | 0,0241 |
| **GBT + PubMedBERT Füzyon** | 0,9078 | **0,5936** | **0,8537** | **0,6305** | **0,0225** |

- Türkiye alt grubunda füzyon, ROC-AUC'de küçük bir gerilemeye (`0,9113 → 0,9078`) karşılık azınlık sınıf `bildirildi` için PR-AUC (`0,5862 → 0,5936`), F1 (`0,5525 → 0,6305`) ve kalibrasyonu (`Brier 0,0273 → 0,0225`) iyileştirmiştir.

---

## 6. Sınırlılıklar

1. **Örneklem boyutu:** GPU zaman bütçesi nedeniyle PubMedBERT `125.026` eğitim çalışmasının tamamı yerine tabakalı `40.000` örneklemi (`%32`) ve `6.000` doğrulama örneklemi üzerinde eğitilmiştir.
2. **Token kesmesi (`max_length = 384`):** Uzun uygunluk kriterlerinin (eligibility criteria) son bölümü 384 token sınırında kesilmektedir; başlık + özet önce yerleştiği için birincil klinik bağlam korunmuştur.
3. **Tek tohum (`seed = 42`):** Tüm ince ayar ve örnekleme tek rastgele tohumla yapılmıştır; çoklu tohum varyansı ölçülmemiştir.
4. **Füzyon eğitimi dönemi:** Geç füzyon doğrulama setinde öğrenildiği için adil karşılaştırma `yalnız eğitim` (2008–2016) GBT'si ile yapılmıştır; `eg+dog` (2008–2018) üzerine out-of-fold PubMedBERT füzyonu kurulması halinde mutlak skorun `0,8812`'nin üzerine çıkması olasıdır ancak bu çalışma zaman bütçesi dışında bırakılmıştır.

---

## 7. Üretilen Grafikler

1. `reports/figures/20_metin_ablasyonu.png` — Yapısal (S2 GBT), metin (TF-IDF / PubMedBERT) ve geç füzyon modelleri için Test ROC-AUC ve PR-AUC(bildirildi) çubuk grafiği (%95 bootstrap GA'lı).
2. `reports/figures/21_metin_sizinti_kaliplari.png` — 11 şüpheli sızıntı kalıbının `kayboldu=1` vs `bildirildi=0` sınıflarındaki görülme oranları.
