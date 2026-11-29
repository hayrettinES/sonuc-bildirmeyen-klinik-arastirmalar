# Adım 4 Durum Raporu — Adım 3 Düzeltmeleri, Betimsel Analiz ve HyperLogLog

- **Tarih:** 2026-11-29
- **Genel Durum:** **TAMAMLANDI**
- **Bölüm A (Adım 3 Revizyon 1):** Katı sponsor geçmişi (`03d_sponsor_dogrulama.py` ile 3.000 rastgele çalışmada **0 uyuşmazlık**), `study_first_submit_date <= 2023-11-27` filtresi (`259.009` satır) ve `geriye_donuk_kayit` / `baslangic_bos` bayrakları tamamlanıp `durum/adim-03.md` güncellendi.
- **Bölüm B (Adım 4):** 6 grafik (`reports/figures/*.png`, 150 dpi), 8 Delta özet tablosu (`data/delta/ozet_*`) ve 3,57 milyon lokasyon satırı üzerinde HyperLogLog doğruluk/hız kıyaslaması üretildi.

---

## 1. Betimsel Analiz Grafikleri ve Bulgular (`scripts/04a_betimsel.py`, 47,53 sn)

Tüm grafikler `gold_features` etiketli evreni ($N = 213.739$) üzerinden üretilmiş ve her grafiğin özet verisi `data/delta/ozet_*` olarak kaydedilmiştir.

| # | Grafik Dosyası | Delta Özet Tablosu | Temel Bulgu |
| --- | --- | --- | --- |
| 1 | `reports/figures/01_kayit_yili_kayboldu.png` | `ozet_kayit_yili` | Tüm dünyada kayboldu oranı 2008'de `%70,4` iken 2023'te `%93,2`'ye yükselmiştir; ABD merkezli çalışmalar uzun süre `%57–59` bandında yatay seyredip son yıllarda `%71,6`'ya çıkmıştır. Türkiye ise 2008–2012'de çok merkezli endüstri çalışmaları ağırlığıyla `%37–42` bandındayken, 2017 sonrası yerli akademik kayıtların hızla artmasıyla 2022–2023'te `%98,8–99,5`'e sıçramıştır. |
| 2 | `reports/figures/02_etiket_uclu_bolge.png` | `ozet_bolge_etiket_uclu` | ABD merkezli çalışmalarda bildirim oranı `%41,1` iken (`erken sonlanma %19,7`, `sonuçsuz tamamlanma %39,2`), Türkiye merkezli çalışmalarda bildirim `%16,3`, sonuçsuz tamamlanma `%79,5` ve erken sonlanma yalnızca `%4,2`'dir. Ne Türkiye ne ABD merkezi olan çalışmalarda bildirim `%11,4`'te kalmaktadır (TR∩ABD çok merkezli ortak: `989` çalışma). |
| 3 | `reports/figures/03_sponsor_sinifi_kayboldu.png` | `ozet_sponsor_sinifi` | ≥ 1.000 çalışmalı sınıflarda en yüksek kayboldu oranı `OTHER_GOV` (`%95,8`, $N=4.032$) ve `OTHER` (`%83,6`, $N=139.251$) sınıflarındadır. En düşük oranlar ABD kamu kurumları `FED` (`%47,7`) ve `NIH` (`%53,7`) ile `INDUSTRY` (`%63,0`, $N=64.698$) sınıflarındadır. |
| 4 | `reports/figures/04_faz_kayboldu.png` | `ozet_faz` | En yüksek bildirim (en düşük kayboldu) `Faz 3` (`%55,4` kayboldu) ve `Faz 2` (`%61,4`) çalışmalarındadır — FDAAA kapsamındaki doğrulayıcı ilaç çalışmaları. `ERKEN1` (`%87,1`), `Faz 1` (`%84,6`) ve faz belirtilmemiş `YOK` (`%84,5`, $N=105.652$) gruplarında sonuç bildirmeme oranı çok yüksektir. |
| 5 | `reports/figures/05_ana_alan_kayboldu.png` | `ozet_ana_alan` | En sık 12 tıbbi alan arasında kayboldu oranı `Nutritional and Metabolic Diseases` (`%81,6`), `Musculoskeletal Diseases` (`%81,5`) ve `Pathological Conditions, Signs and Symptoms` (`%81,1`) alanlarında en yüksektir. `Infections` (`%71,2`), `Respiratory Tract Diseases` (`%71,9`) ve `Mental Disorders` (`%72,2`) nispeten daha yüksek bildirim oranına sahiptir. |
| 6 | `reports/figures/06_erken_sonlanma_nedenleri.png` | `ozet_erken_sonlanma_nedenleri` | Dünyada ($N=31.923$) erken sonlanmanın en belirgin somut nedeni `KATILIMCI_YETERSIZ` (`%29,3`, ardından `FINANSMAN` `%6,4` ve `COVID` `%6,3`) iken Türkiye'de ($N=272$) `ETKINLIK_GUVENLIK` (`%22,4`, dünyanın 4,1 katı) ve `SPONSOR_KARARI` (`%12,9`, dünyanın 2,7 katı) öne çıkmaktadır. Bu fark, Türkiye'de erken sonlanan kayıtların ağırlıklı olarak çok merkezli ilaç çalışmaları olmasından kaynaklanmaktadır. |

### Türkiye İçinde `lead_sponsor_class` Dağılımı (`ozet_tr_sponsor_sinifi`, $N = 6.509$)

| Destekleyici Sınıfı | Çalışma Sayısı | Türkiye Payı (%) | Kayboldu Sayısı | Kayboldu Oranı (%) |
| --- | ---: | ---: | ---: | ---: |
| `OTHER` (Üniversite / Hastane) | 4.908 | 75,40% | 4.814 | **98,08%** |
| `INDUSTRY` (Endüstri) | 1.323 | 20,33% | 362 | **27,36%** |
| `OTHER_GOV` | 270 | 4,15% | 265 | **98,15%** |
| `NETWORK` | 5 | 0,08% | 4 | 80,00% |
| `UNKNOWN` | 2 | 0,03% | 2 | 100,00% |
| `INDIV` | 1 | 0,02% | 1 | 100,00% |

> **Öne Çıkan Bulgu:** Türkiye merkezli çalışmalarda `INDUSTRY` sınıfının kayboldu oranı yalnızca **%27,36** (yani `%72,64` sonuç bildirme!) iken, yerli akademik/hastane (`OTHER`) çalışmalarında bu oran **%98,08**'dir. Türkiye'nin genel `%83,70` kayboldu ortalaması bu iki uç grubun bileşiminden oluşmaktadır.

---

## 2. HyperLogLog Deneyi (`scripts/04b_hll.py`, 79,22 sn)

`silver_sites ⨝ silver_studies` birleşimi (**3.569.640** lokasyon satırı) bellekte önbelleğe alınarak 1 ısınma + 3 tekrar ortalaması ölçüldü.

### a) `ülke × faz × kayıt_yılı` Kırılımında Tekil Çalışma Sayısı (`16.167` Hücre)

| Yöntem | `rsd` | Ort. Süre (sn) | Tekrar Süreleri (sn) | Ort. Göreli Hata (%) | Maks. Göreli Hata (%) | Hatası >%5 Hücre (%) |
| --- | :---: | ---: | --- | ---: | ---: | ---: |
| **Kesin (`countDistinct`)** | — | **1,2397** | `1,235 / 1,234 / 1,250` | 0,0000% | 0,0000% | 0,0000% |
| `HLL (approx_count_distinct)` | `0,05` | 1,4947 | `1,422 / 1,500 / 1,562` | 1,0226% | 50,0000% | 5,9195% |
| `HLL (approx_count_distinct)` | `0,02` | 2,4167 | `2,453 / 2,391 / 2,406` | 0,2143% | 28,5714% | 0,4021% |
| `HLL (approx_count_distinct)` | `0,01` | 5,3123 | `5,265 / 5,360 / 5,312` | 0,0736% | 20,0000% | 0,1175% |

### b) Ülke Başına Tekil Merkez (`facility`) Sayısı — İlk 20 Ülke (Türkiye 12. Sırada)

| Sıra | Ülke | Toplam Lokasyon | Kesin Tekil Merkez | HLL (`rsd=0,02`) | Hata (`0,02`) | HLL (`rsd=0,05`) | Hata (`0,05`) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | United States | 1.423.537 | 249.132 | 251.718 | 1,04% | 261.374 | 4,91% |
| 2 | France | 194.447 | 57.212 | 56.690 | 0,91% | 59.898 | 4,69% |
| 3 | Germany | 159.819 | 53.905 | 53.637 | 0,50% | 51.522 | 4,42% |
| 4 | Italy | 103.937 | 39.899 | 40.770 | 2,18% | 40.016 | 0,29% |
| 5 | China | 174.863 | 37.540 | 37.221 | 0,85% | 39.790 | 5,99% |
| 6 | Japan | 98.568 | 28.660 | 28.517 | 0,50% | 30.170 | 5,27% |
| 7 | Spain | 112.654 | 27.404 | 27.722 | 1,16% | 26.928 | 1,74% |
| 8 | Canada | 99.481 | 24.783 | 23.872 | 3,68% | 24.436 | 1,40% |
| 9 | United Kingdom | 95.158 | 23.645 | 23.801 | 0,66% | 23.403 | 1,02% |
| 10 | Poland | 54.753 | 21.483 | 22.010 | 2,45% | 23.060 | 7,34% |
| 11 | Russia | 40.182 | 18.199 | 17.823 | 2,07% | 17.191 | 5,54% |
| **12** | **Turkey (Türkiye)** | **43.017** | **14.640** | **14.602** | **0,26%** | **15.366** | **4,96%** |
| 13 | Brazil | 36.940 | 13.411 | 13.406 | 0,04% | 12.851 | 4,18% |
| 14 | Belgium | 40.299 | 10.921 | 10.861 | 0,55% | 11.052 | 1,20% |
| 15 | Australia | 47.303 | 10.918 | 11.088 | 1,56% | 11.357 | 4,02% |
| 16 | South Korea | 55.540 | 9.892 | 9.892 | 0,00% | 10.005 | 1,14% |
| 17 | Czechia | 25.787 | 9.422 | 9.398 | 0,25% | 9.815 | 4,17% |
| 18 | India | 27.957 | 9.317 | 8.938 | 4,07% | 9.324 | 0,08% |
| 19 | Ukraine | 16.826 | 9.011 | 8.833 | 1,98% | 9.714 | 7,80% |
| 20 | Hungary | 23.237 | 8.531 | 8.574 | 0,50% | 8.810 | 3,27% |

> **Not:** Türkiye'de ham `facility` metinlerinde `14.640` farklı yazım olması (toplam `43.017` lokasyon satırı içinde) aynı hastanelerin onlarca farklı biçimde yazıldığını göstermekte olup Adım 5'teki MinHash-LSH kurum eşleştirmesinin gerekliliğini doğrudan ortaya koymaktadır.

### c) `GROUPING SETS` ile Tek Geçişli HLL Küpü (`data/delta/ozet_hll_kup`)

- **Toplam satır:** `17.637` (`ulke`: `226`, `ulke_faz`: `1.244`, `ulke_faz_yil`: `16.167`)
- **Ölçütler:** Tek geçişte hem `approx_count_distinct(nctId, 0.02)` hem `approx_count_distinct(facility_norm, 0.02)` + `count(*)`
- **Süre:** `6,92 sn` (Delta yazımı dâhil)

### d) Dürüst HLL Yorumu: Hız Kazancı Var mı?

**Hayır — bu veri boyutunda (3,57 milyon satır, 16.167 hücre) HLL hız kazancı sağlamamaktadır; aksine kesin `countDistinct`'ten daha yavaştır** (`1,24 sn` vs `1,49 sn` [`rsd=0,05`], `2,42 sn` [`rsd=0,02`], `5,31 sn` [`rsd=0,01`]).

**Nedenleri:**
1. **Sabit register maliyeti:** Spark'ın `HyperLogLogPlusPlus` algoritması her grup hücresi için sabit boyutta bir register dizisi oluşturur (`rsd=0,05` için $2^{10}=1.024$, `rsd=0,02` için $2^{12}=4.096$, `rsd=0,01` için $2^{14}=16.384$ register). `16.167` hücrenin büyük çoğunluğunda yalnızca 1–20 tekil çalışma bulunurken, HLL her hücre için binlerce register ayırıp shuffle sırasında birleştirme (`merge`) maliyeti öder.
2. **Düşük kardinalite ve tek makine RAM'i:** `613.799` tekil `nctId` yerel 8 GB driver belleğine rahatça sığdığından Spark'ın iki aşamalı kesin hash-aggregate (`countDistinct`) planı çok hızlıdır.
3. **HLL nerede kazandırır?** Yalnızca **çok yüksek kardinaliteli** (on milyonlarca/milyarlarca tekil anahtar) ve kesin hash kümesinin belleğe sığmayıp diske taştığı büyük ölçekli akış/dağıtık sistemlerde **sabit $O(1)$ bellek** avantajı sağlar; ayrıca bu deneydeki `GROUPING SETS` küpünde olduğu gibi aynı sorguda **birden fazla farklı sütun** (`nctId` + `facility_norm`) üzerinde tek geçişli çoklu seviye özet üretmek istendiğinde (kesin `countDistinct`'in `Expand` planını patlattığı durumlarda) pratik avantaj sunar.

---

## 3. Çalışma Süreleri ve Karşılaşılan Hatalar

| Betik | Süre (sn) |
| --- | ---: |
| `scripts/04a_betimsel.py` | 47,53 |
| `scripts/04b_hll.py` | 79,22 |
| **Toplam (Bölüm B)** | **126,75** |

- Bölüm A (`03a`, `03d`, `03b`, `03c`) ve Bölüm B (`04a`, `04b`) betiklerinin tamamı ilk çalıştırmada hatasız tamamlandı.
