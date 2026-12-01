# Adım 7 Raporu — Çürütme Denemesi: "Endüstri Destekli Çalışmalar Sonucu Daha Çok Saklar"

**Tarih:** 2026-12-01  
**Betik:** `scripts/07a_curutme.py`  
**Veri Kaynağı:** `data/delta/gold_features` (`259.009` toplam, `213.739` etiketli çalışma)  
**Çıktılar:** `data/delta/_adim07_curutme.json`, `reports/figures/15_curutme_forest.png`, `reports/figures/16_tabaka_farki.png`

---

## 1. İddia, Evren ve Dışlanan Sponsor Sınıfları

- **Sınanan iddia:** *"Endüstri destekli klinik araştırmalar sonuçlarını akademik/hastane destekli çalışmalara göre daha çok saklar (bildirmez)."*
- **Karşılaştırma grupları (`etiket IS NOT NULL`):**
  - `INDUSTRY` (`industry = 1`): **`64.698`** çalışma
  - `OTHER` (akademi/hastane/araştırma merkezi, `industry = 0`): **`139.251`** çalışma
  - **Analiz toplamı:** **`203.949`** çalışma
- **Dışlanan sponsor sınıfları (`9.790` çalışma, `%4,58`):** `OTHER_GOV` (`4.032`), `NIH` (`2.184`), `FED` (`2.082`), `NETWORK` (`1.208`), `INDIV` (`252`), `UNKNOWN` (`30`), `AMBIG` (`2`).

---

## 2. Ham Oranlar (`INDUSTRY` vs `OTHER`, %95 Wilson GA)

| Sponsor Sınıfı | N | Kayboldu (`%`, [%95 GA]) | Erken Sonlanma (`%`, [%95 GA]) | Sonuçsuz Tamamlanma (`%`, [%95 GA]) |
|---|---:|---|---|---|
| **INDUSTRY** | 64.698 | **%62,99** `[62,61; 63,36]` (40.751) | **%15,23** `[14,96; 15,51]` (9.855) | **%47,75** `[47,37; 48,14]` (30.896) |
| **OTHER** | 139.251 | **%83,61** `[83,42; 83,81]` (116.432) | **%14,81** `[14,63; 15,00]` (20.628) | **%68,80** `[68,56; 69,04]` (95.804) |
| **Fark (IND − OTH)** | — | **−20,62 yp** | **+0,42 yp** | **−21,05 yp** |

- Ham veride endüstrinin toplam kaybolma oranı akademiden **20,62 yüzde puan daha düşüktür** (`%62,99` vs `%83,61`). Farkın tamamı `sonucsuz_tamamlanma` bileşeninden (`%47,75` vs `%68,80`) kaynaklanmakta; ham `erken_sonlanma` oranları ise neredeyse eşittir (`%15,23` vs `%14,81`).

---

## 3. Tabakalı Analiz (`faz × ana_alan`, Her İki Grupta `n ≥ 30`)

- **Geçerli tabaka sayısı:** `116` (`ERKEN1, 1, 1/2, 2, 2/3, 3, 4, YOK` × MeSH `ana_alan`).
- **Mantel–Haenszel birleşik odds oranı:** **`OR = 0,3599`** (`%95 GA [0,3506; 0,3694]`, `p < 1e-300`).
- **Breslow–Day homojenlik testi:** `χ² = 1.791,19` (`p < 1e-300`) — etki yönü ezici çoğunlukla `OR < 1` olmakla birlikte tabakalar arasında belirgin büyüklük heterojenliği vardır (ör. Faz 3 tabakalarında `−34` ile `−58` yp arasında çok büyük farklar görülürken Faz 1 ve Faz 1/2 tabakalarında fark daralmaktadır).

### Simpson Paradoksu Kontrolü: Endüstrinin Daha Kötü (`fark > 0`) Olduğu Tabakalar
116 geçerli tabakanın **108'inde** endüstrinin kaybolma oranı akademiden daha düşük (1 tabakada `0,00` yp eşit), yalnızca **8 tabakada (`%6,9`)** endüstri daha yüksek kaybolma oranına sahiptir. Bunların 7'si erken faz (`1`, `1/2`, `ERKEN1`) çalışmalarıdır:

| Faz | Ana Hastalık Alanı | N (IND) | N (OTH) | IND Kayboldu (%) | OTH Kayboldu (%) | Fark (IND − OTH, yp) | Tabaka OR |
|---|---|---:|---:|---:|---:|---:|---:|
| `1/2` | Skin and Connective Tissue Diseases | 42 | 43 | 78,57 | 62,79 | +15,78 | 2,1728 |
| `1/2` | Mental Disorders | 42 | 202 | 71,43 | 59,41 | +12,02 | 1,7083 |
| `1` | Infections | 1.411 | 637 | 81,01 | 77,24 | +3,77 | 1,2569 |
| `ERKEN1` | BILINMIYOR | 75 | 507 | 89,33 | 85,80 | +3,53 | 1,3862 |
| `1/2` | Immune System Diseases | 84 | 66 | 65,48 | 62,12 | +3,36 | 1,1564 |
| `1/2` | Digestive System Diseases | 44 | 94 | 84,09 | 80,85 | +3,24 | 1,2519 |
| `2` | Mental Disorders | 441 | 845 | 52,83 | 51,83 | +1,00 | 1,0409 |
| `1/2` | Cardiovascular Diseases | 110 | 269 | 69,09 | 68,77 | +0,32 | 1,0149 |

- **Yorum:** Genel sonuç bir Simpson paradoksu ürünü değildir; tersine Faz 2/3/4 ve "YOK" tabakalarının neredeyse tamamında endüstri belirgin biçimde daha fazla sonuç bildirmektedir.

---

## 4. Artan Kontrol Setli Lojistik Regresyon (`M0`–`M5`, `statsmodels Logit`)

| Model | Kontrol Değişkenleri | N | Industry OR | %95 GA | p değeri | Pseudo-R² | Karar |
|---|---|---:|---:|---|---:|---:|---|
| **M0** | Yalnız `industry` | 203.949 | **0,3335** | `[0,3265; 0,3407]` | `< 1e-300` | 0,0461 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M1** | `+ C(faz)` | 203.949 | **0,3473** | `[0,3387; 0,3561]` | `< 1e-300` | 0,0913 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M2** | `+ C(faz) + C(ana_alan)` | 203.949 | **0,3499** | `[0,3411; 0,3590]` | `< 1e-300` | 0,0957 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M3** | `+ C(kayit_donemi)` | 203.949 | **0,3478** | `[0,3389; 0,3569]` | `< 1e-300` | 0,1009 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M4 (Ana)** | `+ has_us_site + FDA ilaç/cihaz` | 203.949 | **0,4065** | `[0,3954; 0,4180]` | `< 1e-300` | **0,2075** | **iddia bu veriyle ÇÜRÜTÜLDÜ** |
| **M5 (ABD dışı)** | `M4 + industry × has_us_site` (`US=0`) | 203.949 | **0,1666** | `[0,1598; 0,1735]` | `< 1e-300` | 0,2240 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M5 (ABD içi)** | `M4 + industry × has_us_site` (`US=1`) | 203.949 | **0,7581** | `[0,7327; 0,7844]` | `< 1e-300` | 0,2240 | iddia bu veriyle ÇÜRÜTÜLDÜ |

- **Yasal yükümlülük ve etkileşim bulgusu (M4 & M5):** ABD merkezi ve FDA düzenlemesi kontrolleri eklendiğinde modelin açıklayıcılığı iki katına çıkmakta (`pseudo-R²: 0,1009 → 0,2075`), endüstri OR değeri `0,3478`'den `0,4065`'e yaklaşmaktadır. M5'teki `industry × has_us_site` etkileşimi son derece anlamlıdır (`OR_etkileşim = 4,5517`, `p < 1e-300`):
  - **ABD dışında (`has_us_site = 0`):** Endüstrinin kaybolmama avantajı çok büyüktür (`OR = 0,1666`), çünkü ABD dışı akademik çalışmaların büyük çoğunluğu ClinicalTrials.gov'a sonuç girmezken uluslararası endüstri sponsorları kurumsal uyum politikalarıyla sonuç girmektedir.
  - **ABD içinde (`has_us_site = 1`):** FDAAA yasal zorunluluğu akademik merkezleri de sonuç bildirmeye yönlendirdiği için makas ciddi ölçüde daralır (`OR = 0,7581`, `[0,7327; 0,7844]`), ancak **ABD içinde bile endüstri istatistiksel olarak anlamlı biçimde daha az kaybetmektedir**.

---

## 5. Sonuç Tanımı Duyarlılığı (`M4` Kontrollü) ve Karar Tablosu

| Sonuç Tanımı | Evren (N) | Industry OR | %95 GA | p değeri | Pseudo-R² | Karar Kuralı Sonucu |
|---|---:|---:|---|---:|---:|---|
| **(a) `kayboldu` (Ana M4)** | 203.949 | **0,4065** | `[0,3954; 0,4180]` | `< 1e-300` | 0,2075 | **iddia bu veriyle ÇÜRÜTÜLDÜ** |
| **(b) Yalnız `erken_sonlanma`** | 203.949 | **0,8133** | `[0,7884; 0,8389]` | `8,06e-39` | 0,0560 | **iddia bu veriyle ÇÜRÜTÜLDÜ** |
| **(c) Yalnız `sonucsuz_tamamlanma` (`COMPLETED`)** | 173.466 | **0,3707** | `[0,3592; 0,3825]` | `< 1e-300` | 0,2875 | **iddia bu veriyle ÇÜRÜTÜLDÜ** |
| **(d) `etiket_unknown_dahil`** | 246.301 | **0,3738** | `[0,3638; 0,3841]` | `< 1e-300` | 0,2318 | **iddia bu veriyle ÇÜRÜTÜLDÜ** |

- **Önemli ayrıntı:** Ham veride endüstrinin erken sonlanma oranı akademiden hafifçe yüksek görünmesine (`%15,23` vs `%14,81`) karşın, faz + hastalık alanı + dönem + ABD/FDA kontrol edildiğinde (`b`) endüstri erken sonlanma açısından da anlamlı biçimde daha düşük olasılığa (`OR = 0,8133`) sahiptir. Her dört sonuç tanımında da karar değişmeden **"iddia bu veriyle ÇÜRÜTÜLDÜ"** çıkmıştır.

---

## 6. Türkiye Alt Kümesi (`has_tr_site == True`)

- **Evren:** `N = 6.231` (`INDUSTRY = 1.323`, `OTHER = 4.908`).
- **Ham kayboldu oranları:** `INDUSTRY` **`%27,36`** `[25,03; 29,83]` vs `OTHER` **`%98,08`** `[97,66; 98,43]`.
- **Kontrol sadeleştirmesi:** Türkiye alt kümesinde nadir kategorilerde tam ayrışmayı önlemek için `n < 50` fazlar `DIGER_FAZ` (`4` ana faz kaldı) ve `n < 100` hastalık alanları `DIGER` (`15` ana alan kaldı) altında gruplanmıştır.

| Türkiye Modeli | Kontroller | N | Industry OR | %95 GA | p değeri | Pseudo-R² | Karar |
|---|---|---:|---:|---|---:|---:|---|
| **M0_tr** | Yalnız `industry` | 6.231 | **0,0074** | `[0,0058; 0,0093]` | `< 1e-300` | 0,5620 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M2_tr** | `+ C(faz_tr) + C(ana_alan_tr)` | 6.231 | **0,0431** | `[0,0281; 0,0660]` | `1,92e-47` | 0,5869 | iddia bu veriyle ÇÜRÜTÜLDÜ |
| **M4_tr_us** | `+ C(kayit_donemi) + has_us_site` | 6.231 | **0,0683** | `[0,0440; 0,1061]` | `6,31e-33` | 0,6019 | iddia bu veriyle ÇÜRÜTÜLDÜ |

- Türkiye'deki endüstri çalışmalarının çok büyük bölümü çok-ülkeli Faz 3 ilaç çalışmaları olduğundan, faz, alan, dönem ve ABD merkezi kontrol edilse bile endüstri ile akademik çalışmalar arasındaki makas devasa düzeyde (`OR = 0,043–0,068`) korunmaktadır.

---

## 7. Sınırlılıklar (Zorunlu Kapsam Uyarısı)

Bu analizdeki `hasResults` değişkeni yalnızca **ClinicalTrials.gov kayıt sistemine (registry) yapısal sonuç tablosu girişini** ölçmektedir. Endüstrinin olumsuz veya istatistiksel olarak anlamsız çıkan klinik araştırma sonuçlarını hakemli tıp dergilerinde yayımlamama (**yayın yanlılığı / publication bias**), seçici sonlanım raporlama veya olumlu sonuçları öne çıkarma davranışlarını bu veri seti **ÖLÇEMEZ**. Benzer biçimde, akademik araştırmacılar sonuçlarını ClinicalTrials.gov yerine doğrudan hakemli dergilerde yayımlamış olabilirler (bu olasılık Adım 8'de OpenAlex NCT eşleştirmesi ile incelenecektir). Dolayısıyla bu adımdaki çürütme kararı yalnızca **"ClinicalTrials.gov kayıt sisteminde sonuç bildirme"** davranışı için geçerlidir; "sonucu saklama"nın tüm biçimleri için genellenemez.

---

## 8. Üretilen Grafikler ve Çalışma Notları

1. `reports/figures/15_curutme_forest.png` — M0–M5, MH birleşik OR, dört sonuç tanımı duyarlılığı ve Türkiye M2 için log ölçekli forest grafiği (`OR = 1` referans çizgisiyle).
2. `reports/figures/16_tabaka_farki.png` — İlk 14 hastalık alanı × 8 faz tabakasında `INDUSTRY − OTHER` kayboldu farkı (yüzde puan) ısı haritası (`n < 30` hücreler gri).

- **Süre:** Toplam çalışma süresi `37,0 sn` (Spark'tan tek seferde `toPandas()` çekimi + tüm `statsmodels` regresyonları ve 2 grafik); tüm modeller yakınsamıştır (`yakinsadi = true`).
