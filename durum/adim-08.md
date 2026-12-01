# Adım 8 Raporu — Türkiye Köprüsü: Türkiye'de Oran Gerçekten Farklı mı?

**Tarih:** 2026-12-01  
**Betikler:** `scripts/08a_yayin_baglantisi.py`, `scripts/08b_europepmc_orneklem.py`, `scripts/08c_turkiye_karsilastirma.py`  
**Çıktılar:** `data/delta/silver_references`, `data/delta/gold_yayin`, `data/etiket/europepmc_orneklem.csv`, `data/titck/titck_yillik_basvurular.csv`, `reports/figures/17..19_*.png`

---

## 1. Ana Soruya Net Yanıt: Türkiye'de Oran Gerçekten Farklı mı?

**Ham fark bileşimden kaynaklanmaktadır; 2016 öncesi Türkiye aynı özellikli dünya çalışmalarından daha iyi performans göstermiş, 2020 sonrası ise olasılık ölçeğinde dünyayla neredeyse aynı (yalnız `+1,43` yüzde puan fark, `O/E = 1,015`), odds ölçeğinde yüksek (`OR = 2,89`) bir konuma gelmiştir.**  

Ham veride Türkiye merkezli çalışmaların kaybolma oranı **`%83,70`** (`[%82,78; %84,58]`), dünyanın geri kalanınınki **`%76,65`** (`[%76,47; %76,83]`) olup aradaki `+7,05` yüzde puanlık fark ilk bakışta Türkiye'nin belirgin biçimde geride olduğunu düşündürür. Ancak **sponsor türü, ABD merkezi (FDAAA yasal yükümlülüğü), faz, hastalık alanı ve kayıt dönemi** kontrol edildiğinde genel (2008–2023) fark **ortadan kalkmaktadır**: dolaylı standardizasyon Gözlenen/Beklenen oranı **`O/E = 0,9859`** (`[%95 GA: 0,9789; 0,9928]`; gözlenen `%83,70` vs beklenen `%84,89`), kontrollü lojistik regresyonda ise `has_tr_site` **`OR = 1,0618`** (`[0,9707; 1,1615]`, `p = 0,190`, istatistiksel olarak anlamsız).

Dönem etkileşimi açıldığında üç ayrı dönem görülür: **2008–2015** arasında Türkiye aynı özellikli dünya çalışmalarından **anlamlı biçimde daha iyi** iken (`O/E = 0,8114`; kontrollü `OR = 0,53–0,62`), **2016–2019**'da dünya ortalamasıyla eşitlenmiştir (`O/E = 0,9958`; `OR = 1,11`, `p = 0,231`). **2020–2023** döneminde ise kontrollü odds oranı **`OR = 2,8890`** (`[2,3104; 3,6126]`, `p < 1e-300`) olmakla birlikte, olasılık ölçeğinde Türkiye dünyayla neredeyse aynıdır (`gözlenen %97,51` vs `beklenen %96,08`, `O/E = 1,0149`, fark `+1,43` yüzde puan). Öte yandan tamamlanmış (`COMPLETED`) çalışmalarda PubMed yayın bağlantısı (`DERIVED`/`RESULT`) dikkate alındığında Türkiye'nin tam kayıp oranı kontrollü modelde de yüksektir (`OR = 1,1320`, `2016–2019 OR = 1,3812`, `2020–2023 OR = 1,1854`), ve Europe PMC tam-metin örneklemesi bunu doğrulamaktadır (düzeltilmiş gerçek tam kayıp: Türkiye **`%52,43`** vs Dünya **`%38,48`**). Farkın başlıca kaynağı 2016 sonrasında Türkiye'de hızla artan tek merkezli, ilaç dışı akademik kayıtların kayıttan sonra hiç güncellenmemesi (`< 30 gün` güncellenmemiş oranı Türkiye'de `%38,52` vs Dünya `%19,24`) ve ne registry'de ne de uluslararası indekslenmiş dergilerde sonuç bildirmemesidir.

> [!NOTE]
> **Odds Oranı (`OR`) ve Tavan Etkisi:** Lojistik regresyondaki `OR = 2,89` bir **olasılık oranı değil, odds oranıdır** ($\text{odds} = p / (1 - p)$). 2020–2023 döneminde karşılaştırılabilir dünya çalışmalarının kaybolma olasılığı zaten tavana yakın (`%96,08`, $\text{odds} \approx 24,5$) olduğundan, Türkiye'nin `%97,51` ($\text{odds} \approx 39,2$) düzeyine çıkması olasılık ölçeğinde yalnızca **`~1,4–1,5` yüzde puanlık** (`O/E = 1,015`) bir farka, ancak bildiren azınlık payı `%3,9`'dan `%2,5`'e düştüğü için odds ölçeğinde büyük bir orana (`OR = 2,89`) karşılık gelmektedir. Bu nedenle 2020–2023 farkı "2,89 kat olasılık" olarak değil, tavan etkisi altındaki `O/E = 1,015` ile birlikte yorumlanmalıdır.

---

## 2. Yayın Bağlantıları (`silver_references` & `gold_yayin`) ve Ham Karşılaştırma

- **`silver_references`:** `bronze_studies` içindeki `referencesModule.references[]` patlatılarak **`1.162.245`** referans satırı üretildi (`BACKGROUND = 793.045`, `DERIVED = 204.552`, `RESULT = 164.648`). `BACKGROUND` yayın sayılmadı (`yayin_var = yayin_derived OR yayin_result`).
- **`gold_yayin`:** `259.009` çalışma (`213.739` etiketli, `181.816` COMPLETED).

### 2.1. Türkiye vs Dünya — Ham Oranlar ve 4'lü Yayın Sınıflandırması (%95 Wilson GA)

| Gösterge | Türkiye (`has_tr_site=True`) | Dünya (`has_tr_site=False`) | Fark (TR − Dünya) |
|---|---:|---:|---:|
| **Etiketli Evren (N)** | **6.509** | **207.230** | — |
| Kayboldu (`etiket=1`) | **%83,70** `[82,78; 84,58]` | **%76,65** `[76,47; 76,83]` | **+7,05 yp** |
| — Bildirildi (`etiket_uclu=0`) | %16,30 `[15,42; 17,22]` | %23,35 `[23,17; 23,53]` | −7,05 yp |
| — Erken Sonlanma (`etiket_uclu=1`) | %3,63 `[3,20; 4,11]` | %15,15 `[15,00; 15,31]` | **−11,52 yp** |
| — Sonuçsuz Tamamlanma (`etiket_uclu=2`) | %80,07 `[79,09; 81,03]` | %61,50 `[61,29; 61,71]` | **+18,57 yp** |
| **4'lü Yayın Sınıfı (Tüm Etiketli)** | | | |
| — `TAM_BILDIRIM` (Registry + Yayın) | %14,07 `[13,25; 14,94]` | %11,83 `[11,69; 11,97]` | +2,24 yp |
| — `YALNIZ_REGISTRY` | %4,93 `[4,43; 5,48]` | %15,93 `[15,77; 16,09]` | −11,00 yp |
| — `YALNIZ_YAYIN` | %24,70 `[23,67; 25,77]` | %24,33 `[24,15; 24,52]` | +0,37 yp |
| — `TAM_KAYIP` | %56,29 `[55,08; 57,49]` | %47,91 `[47,69; 48,12]` | +8,38 yp |
| **4'lü Yayın Sınıfı (Yalnız COMPLETED)** | **N = 6.273** | **N = 175.543** | |
| — `TAM_BILDIRIM` | %13,07 `[12,26; 13,93]` | %12,92 `[12,76; 13,07]` | +0,15 yp |
| — `YALNIZ_REGISTRY` | %3,94 `[3,48; 4,45]` | %14,64 `[14,48; 14,81]` | −10,70 yp |
| — `YALNIZ_YAYIN` | **%25,59** `[24,52; 26,68]` | **%27,18** `[26,98; 27,39]` | −1,59 yp |
| — `TAM_KAYIP` | **%57,40** `[56,18; 58,62]` | **%45,26** `[45,03; 45,49]` | **+12,14 yp** |

- Tamamlanmış çalışmaların yaklaşık dörtte biri hem Türkiye'de (`%25,59`) hem dünyada (`%27,18`) ClinicalTrials.gov'a sonuç girmeyip yalnızca hakemli dergide (`YALNIZ_YAYIN`) yayımlanmaktadır; buna rağmen hiçbir yerde sonuç izi olmayan `TAM_KAYIP` oranı Türkiye'de `+12,14` yp daha yüksektir.

---

## 3. Dolaylı Standardizasyon (`O/E` ve %95 Bootstrap GA)

Dünya (`has_tr_site=False`) tabaka oranları (`sponsor_grup × has_us_site × kayit_donemi × faz`) Türkiye'nin tabaka dağılımına uygulanmış, `1.000` tekrarlı bootstrap ile `%95 GA` hesaplanmıştır:

| Dönem | Türkiye N | Gözlenen Kayboldu (%) | Beklenen Kayboldu (%) | Fark (G − B, yp) | O/E Oranı | %95 Bootstrap GA |
|---|---:|---:|---:|---:|---:|---|
| **Genel (2008–2023)** | 6.509 | 83,70 | 84,89 | −1,19 | **0,9859** | `[0,9789; 0,9928]` |
| **2008–2015** | 1.196 | 46,07 | 56,78 | −10,71 | **0,8114** | `[0,7722; 0,8496]` |
| **2016–2019** | 1.451 | 77,95 | 78,27 | −0,32 | **0,9958** | `[0,9787; 1,0141]` |
| **2020–2023** | 3.862 | 97,51 | 96,08 | +1,43 | **1,0149** | `[1,0111; 1,0190]` |

---

## 4. Kontrollü Lojistik Regresyonlar (`kayboldu` ve `TAM_KAYIP`)

Kontroller: `industry + C(faz) + C(ana_alan) + C(kayit_donemi) + has_us_site + C(is_fda_regulated_drug) + C(is_fda_regulated_device)`.

| Hedef Değişken & Evren | Model / Dönem | N | `has_tr_site` OR | %95 GA | p değeri | Pseudo-R² |
|---|---|---:|---:|---|---:|---:|
| **`kayboldu` (Tüm Etiketli)** | Ana Model (Genel) | 213.739 | **1,0618** | `[0,9707; 1,1615]` | `0,1901` | 0,2081 |
| | Etkileşim: `2008–2011` | 213.739 | **0,5272** | `[0,4232; 0,6568]` | `1,14e-08` | 0,2089 |
| | Etkileşim: `2012–2015` | 213.739 | **0,6158** | `[0,5115; 0,7412]` | `2,98e-07` | 0,2089 |
| | Etkileşim: `2016–2019` | 213.739 | **1,1094** | `[0,9361; 1,3148]` | `0,2309` | 0,2089 |
| | Etkileşim: `2020–2023` | 213.739 | **2,8890** | `[2,3104; 3,6126]` | `< 1e-300` | 0,2089 |
| **`TAM_KAYIP` (Yalnız COMPLETED)** | Ana Model (Genel) | 181.816 | **1,1320** | `[1,0696; 1,1980]` | `1,80e-05` | 0,0859 |
| | Etkileşim: `2008–2011` | 181.816 | **0,5412** | `[0,4200; 0,6973]` | `2,04e-06` | 0,0862 |
| | Etkileşim: `2012–2015` | 181.816 | **0,8519** | `[0,7114; 1,0202]` | `0,0814` | 0,0862 |
| | Etkileşim: `2016–2019` | 181.816 | **1,3812** | `[1,2274; 1,5543]` | `8,25e-08` | 0,0862 |
| | Etkileşim: `2020–2023` | 181.816 | **1,1854** | `[1,1011; 1,2761]` | `6,24e-06` | 0,0862 |

- **Yayın vs Registry Sorusu:** Türkiye **yalnız registry'de değil, PubMed yayın bağlantısında da** 2016 sonrası dönemlerde geridedir (`TAM_KAYIP` genel `OR = 1,1320`, `2016–2019 OR = 1,3812`, `2020–2023 OR = 1,1854`).

---

## 5. Erken Sonlanma Gizlemesi Kanıtları (Betimleme, Tüm `gold_yayin` N = 259.009)

Türkiye'de `TERMINATED/WITHDRAWN/SUSPENDED` oranı ham veride dünyanın dörtte birinden azdır (`%3,63` vs `%15,15`). Bunun "erken sonlanmanın gerçekten az olmasından" çok **kayıt güncellenmemesinden** kaynaklandığını sınamak için `UNKNOWN` oranı ve kayıttan sonra hiç güncellenmemiş (`last_update_post_date − study_first_post_date < 30 gün`) çalışma oranı karşılaştırılmıştır:

| Gösterge | Türkiye (`N = 7.584`) | Dünya (`N = 251.425`) | Oran (TR / Dünya) |
|---|---:|---:|---:|
| `UNKNOWN` durumu oranı | %14,17 `[13,41; 14,98]` | %17,58 `[17,43; 17,73]` | 0,81× |
| Hiç güncellenmemiş (`< 30 gün`, tüm çalışmalar) | **%38,52** `[37,43; 39,62]` | **%19,24** `[19,09; 19,40]` | **2,00×** |
| Hiç güncellenmemiş (`< 30 gün`, yalnız `COMPLETED`) | **%34,73** `[33,57; 35,92]` | **%13,43** `[13,27; 13,59]` | **2,59×** |
| Hiç güncellenmemiş (`< 30 gün`, yalnız `UNKNOWN`) | %61,02 `[58,07; 63,90]` | %40,42 `[39,96; 40,87]` | 1,51× |

- Türkiye'de `COMPLETED` kayıtlarının **üçte birinden fazlası (`%34,73`)** ilk kayıt sonrası 30 gün içinde bir daha hiç güncellenmemiştir (dünyada `%13,43`). Bu örüntü, geriye dönük tek seferlik kayıtların yaygınlığını ve yarım kalan/erken sonlanan çalışmaların sisteme `TERMINATED` olarak işlenmediğini güçlü biçimde destekler.

---

## 6. Europe PMC Örneklem Doğrulaması ve Gerçek Tam Kayıp Düzeltmesi

### Kaynak Değişikliği Notu
Proje kartında PubMed dışı yayın taraması için OpenAlex önerilmişti. Ancak 2026-12-01'de yapılan denemede OpenAlex'in anahtarsız (anonim) istekleri IP başına ortak günlük bütçeyle sınırlandırdığı ve 20 NCT pilotu (`%70,0` duyarlılık) sonrasında bütçenin tükendiği (`HTTP 429: Insufficient budget, $0 remaining; resets at midnight UTC`) görüldü. Anahtar gerektirmeyen açık API olarak **Europe PMC REST API** (`resultType=core`, `pageSize=25`, `query="NCT..."`, `<= 4,5 istek/sn`, `0` hata) kullanıldı.

### Pilot (Duyarlılık) ve İlk 30 İsabetin Elle İncelenmesi (Kesinlik)
- **Duyarlılık Pilotu (`20` bilinen `DERIVED` çalışma):** Ham bulunma `19/20` (**`%95,0`**), yanlış pozitif filtresi sonrası bulunma **`19/20` (`%95,0`)**, protokol `0`.
- **Yanlış pozitif filtresi:** (a) `pubTypeList` içinde `Review`, `Systematic Review`, `Meta-Analysis` olanlar dışlandı; (b) `pubYear < start_year` olanlar dışlandı; (c) başlığında `"protocol"` geçenler sonuç yayını sayılmayıp ayrı sütuna (`protokol_sayisi`) alındı.
- **İlk 30 filtreli isabetin elle incelemesi (`15` TR + `15` Dünya):**
  - **Türkiye (`10 / 15 = %66,7` kesinlik):** 10 gerçek sonuç makalesi (aralarında *Türk Göğüs Kalp Damar Cerrahisi Dergisi* ve *Turkish Journal of Medical Sciences* da var); 5 yanlış pozitif (2 preklinik/arka plan atfı, 1 `pubType`'ı `research-article` etiketli meta-analiz, 1 başka ilaç tartışma atfı, 1 ConsEuro kongre özeti).
  - **Dünya (`8 / 15 = %53,3` kesinlik):** 8 gerçek sonuç veya ikincil analiz yayını; 7 yanlış pozitif (2 `review-article` tireli etiketli derleme, 1 `case-report`, 1 hesaplamalı ağ atfı, 3 farklı çalışma/genel derleme atfı).
  - **Toplam kesinlik:** **`18 / 30 = %60,0`**.

### Ana Örneklem (`600` TR + `600` Dünya, `TAM_KAYIP + COMPLETED`, `seed=42`) ve Düzeltme

| Grup | N | Ham Bulunma (`%`, [GA]) | Filtreli Bulunma (`%`, [GA]) | Yalnız Protokol (%) | Elle Kesinlik | Düzeltilmiş Yayın Payı (`p × K / D`) | Ham `TAM_KAYIP` (%) | **Düzeltilmiş Gerçek Tam Kayıp (%)** |
|---|---:|---|---|---|---|---:|---:|---:|
| **Türkiye** | 600 | %19,83 `[16,84; 23,21]` (119) | **%12,33** `[9,94; 15,21]` (74) | %0,17 (1) | %66,7 (10/15) | %8,65 | %57,40 | **%52,43** |
| **Dünya** | 600 | %41,33 `[37,46; 45,32]` (248) | **%26,67** `[23,28; 30,35]` (160) | %0,33 (2) | %53,3 (8/15) | %14,97 | %45,26 | **%38,48** |

- **Düzeltme formülü:** Filtreli isabetlerin yalnızca `kesinlik` (`K`) kadarı gerçek sonuç makalesidir; buna karşın Europe PMC gerçek yayınların `duyarlılık` (`D = 0,95`) kadarını yakalayabilmektedir. Dolayısıyla `TAM_KAYIP` havuzundaki gerçek yayımlanmış çalışma payı `p_gerçek = p_filtreli × (K / D)` ve düzeltilmiş gerçek tam kayıp oranı:
  $$\text{Gerçek TAM\_KAYIP} = \text{Ham TAM\_KAYIP} \times \left(1 - \frac{p_{\text{filtreli}} \times K}{D}\right)$$
  (Grup bazlı kesinlik yerine ortak `%60,0` kesinlik kullanıldığında da sonuç neredeyse aynıdır: Türkiye `%52,93` vs Dünya `%37,64`.)

---

## 7. TİTCK Resmi Faaliyet Raporları Karşılaştırması (2019–2025)

- **Önemli kapsam notu:** TİTCK İdare Faaliyet Raporlarındaki sayılar kesinleşmiş **"izin/onay" sayısı değil**, Klinik Araştırmalar Dairesi Başkanlığı tarafından ilgili yıl içinde **değerlendirilen ilk başvuru sayılarıdır** (ilaç, biyolojik ürün, BY/BE, gözlemsel/düşük riskli ve sağlık beyanlı ürün klinik araştırmalarını kapsar; tıbbi cihaz ve ilaç dışı akademik/davranışsal/cerrahi/fizyoterapi/hemşirelik çalışmalarını içermez).
- **Kaynak PDF'ler (TİTCK `https://www.titck.gov.tr/kurumsal/faaliyetraporu`, özet CSV: `data/titck/titck_yillik_basvurular.csv`):**
  - **2019** (Sayfa 94, Tablo 40): `https://titck.gov.tr/storage/Archive/2020/dynamicModulesAttachment/dareFaaliyetRaporu2019_ff2cc850-3c5c-481f-b9d0-fa0697088549.pdf`
  - **2020** (Sayfa 104): `https://titck.gov.tr/storage/Archive/2021/dynamicModulesAttachment/2020YldareFaaliyetRaporu_980a63d4-f7fa-4329-900e-05d5e4d13192.pdf`
  - **2021** (Sayfa 108–109, Tablo 41): `https://titck.gov.tr/storage/Archive/2022/dynamicModulesAttachment/faaliyetraporu2021_a9be4672-e872-4488-9283-39f9094cd7f5.pdf`
  - **2022** (Sayfa 102, Tablo 32): `https://titck.gov.tr/storage/Archive/2023/dynamicModulesAttachment/2022YldareFaaliyetRaporu_af544826-2287-482e-89ef-8ff0bedec552.pdf`
  - **2023** (Sayfa 113, Tablo 31): `https://titck.gov.tr/storage/Archive/2024/dynamicModulesAttachment/dareFaaliyetRaporu2023_d5c6d906-bdae-448f-bc12-2e0849582d6a.pdf`
  - **2024** (Sayfa 140, Tablo 31): `https://titck.gov.tr/storage/Archive/2025/dynamicModulesAttachment/2024YldareFaaliyetRaporu_b592decc-259a-4529-95cd-973a1b949a0f.pdf`
  - **2025** (Sayfa 137 [basılı 127], Tablo 31): `https://titck.gov.tr/storage/Archive/2026/dynamicModulesAttachment/TTCK2025YldareFaaliyetRaporu_732161db-3fd3-4697-b469-935524cb4424.pdf`

| Yıl | TİTCK Toplam İlk Başvuru | TİTCK Girişimsel (Gözlemsel/Düşük Riskli Hariç) | TİTCK Faz III İlk Başvuru | CT.gov TR Girişimsel (Toplam) | CT.gov Yalnız Türkiye | CT.gov Çok Uluslu | CT.gov / TİTCK Girişimsel Oranı |
|---:|---:|---:|---:|---:|---:|---:|---:|
| **2019** | 469 | 385 | 134 | 769 | 586 | 183 | 2,00× |
| **2020** | 477 | 382 | 161 | 1.009 | 832 | 177 | 2,64× |
| **2021** | 577 | 474 | 187 | 1.421 | 1.208 | 213 | 3,00× |
| **2022** | 643 | 541 | 174 | 1.787 | 1.612 | 175 | 3,30× |
| **2023** | 618 | 551 | 196 | 2.152 | 1.942 | 210 | 3,91× |
| **2024** | 594 | 501 | 164 | 2.659 | 2.471 | 188 | 5,31× |
| **2025** | 340 | 337 | 189 | 3.273 | 3.106 | 167 | 9,71× |

- **Yorum:** ClinicalTrials.gov'daki Türkiye girişimsel kayıtlarının TİTCK başvurularının 2×'ten 9,7×'e çıkması "kayıt kapsaması > %100" anlamına değil, iki farklı evrenin ayrışmasına işaret eder: (1) **Çok uluslu** CT.gov çalışmaları (`167–213/yıl`) TİTCK'nın **Faz III** ilaç başvurularıyla (`134–196/yıl`) neredeyse birebir örtüşmektedir; (2) buna karşın **yalnız Türkiye'de yürütülen** CT.gov kayıtları 2019'dan 2025'e **5,3 kat (`586 → 3.106`)** patlamıştır. Bu patlama TİTCK ilaç ruhsat/izin sürecine tabi olmayan (yalnız yerel etik kurul onaylı) fizyoterapi, hemşirelik, diş hekimliği, davranışsal ve cerrahi/uzmanlık tezi girişimsel çalışmalarının dergi yayını şartı nedeniyle ClinicalTrials.gov'a yoğun biçimde kaydedilmesinden kaynaklanmaktadır.

---

## 8. Sınırlılıklar

1. **`has_tr_site` tanımı:** `has_tr_site == True` yalnızca Türkiye'de yürütülen çalışmaları değil, Türkiye'nin bir merkez olarak katıldığı çok-ülkeli küresel endüstri çalışmalarını da içerir (özellikle 2008–2015 dönemindeki yüksek bildirme performansı büyük ölçüde bu çok-ülkeli çalışmalardan beslenmektedir).
2. **Europe PMC kapsam yanlılığı:** Europe PMC ağırlıklı olarak PubMed/PMC ve uluslararası İngilizce biyomedikal dergileri indeksler; **ulusal Türkçe dergileri (TR Dizin vb.) OpenAlex'e göre daha az kapsar**. Dolayısıyla Türkiye'deki ulusal dergilerde yayımlanmış ancak NCT numarası Europe PMC'ye yansımamış makaleler "gerçek tam kayıp" tahminini Türkiye aleyhine bir miktar yukarı çekebilir.
3. **Europe PMC kesinlik ve duyarlılık:** Pilot duyarlılığı `%95` yüksek olsa da, tam-metin araması `review-article` etiketi veya arka plan atıfları nedeniyle `%40` yanlış pozitif üretmektedir (`18/30` kesinlik); bu hata düzeltme formülüne yansıtılmıştır ancak `N = 30` elle örneklemin istatistiksel belirsizliği akılda tutulmalıdır.
4. **`DERIVED` bağlantısının PubMed bağımlılığı:** `gold_yayin` içindeki otomatik `DERIVED` bağlantısı yalnızca PubMed'de indekslenen ve özet/metadata alanında NCT numarasını açıkça belirten makaleleri yakalar.

---

## 9. Üretilen Grafikler ve Çalışma Notları

1. `reports/figures/17_tr_dunya_yayin_siniflari.png` — Türkiye vs Dünya 4'lü bildirim ve yayın sınıflandırması (tüm etiketli ve yalnız `COMPLETED`).
2. `reports/figures/18_tr_oe_donem.png` — Dolaylı standardizasyon `O/E` oranı ve `%95` bootstrap güven aralıkları (genel ve dönem bazlı).
3. `reports/figures/19_tr_or_donem.png` — Dönem bazında kontrollü Türkiye odds oranları (log ölçek; `kayboldu` ve `TAM_KAYIP`).

- **Çalışma süreleri:** `08a_yayin_baglantisi.py` `31,70 sn`, `08b_europepmc_orneklem.py` `1.632,38 sn` (`1.238` istek, `118` yeniden deneme, `0` hata), `08c_turkiye_karsilastirma.py` `~30 sn`.
