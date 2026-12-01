# Adım 5 Durum Raporu — MinHash-LSH Kurum Eşleştirme ve Kurum Türü Analizi

- **Tarih:** 2026-11-29
- **Genel Durum:** **TAMAMLANDI**
- **Ön Düzeltme:** `reports/figures/01_kayit_yili_kayboldu.png` grafiği `y = 20..105` ekseni ve Türkiye serisi için `%95` Wilson güven aralığı gölge bandıyla yeniden üretildi (`scripts/04a_betimsel.py` güncellendi).
- **Etik Kural:** Rapor ve grafiklerde kurum adıyla kaybetme oranı sıralaması **yapılmadı**; tüm performans/oran bulguları yalnızca `kurum_turu` düzeyinde sunuldu. Kişi adları dışarıda bırakıldı.

---

## 1. MinHash-LSH Kurum Eşleştirme (`scripts/05a_kurum_eslestirme.py`, 277,09 sn)

### a) Ad Havuzu, Özellik ve Vektörleştirme Seçimi

- **Ad havuzu:** `silver_sites` (`country == "Turkey (Türkiye)"` `facility` adları) + `silver_studies` (`has_tr_site == True` `lead_sponsor_name` adları).
- **Toplam ham tekil ad:** `17.446` → normalizasyon sonrası **`14.650`** tekil `norm_ad` → **`6.794`** karakter 3-gram sözlüğü.
- **Neden `CountVectorizer(binary=True)`?** `HashingTF`'in sabit boyutlu hash çarpışmalarından kaçınmak ve ~15 bin kurum adında tam 3-gram kümesi üzerinden kesin Jaccard mesafesi elde etmek için `CountVectorizer(binary=True, minDF=1)` + `MinHashLSH(numHashTables=10)` seçildi.
- **Neden Union-Find driver'da (Python)?** Türkiye havuzunun kenar listesi (`369.950` ham / `31.290` korumalı kenar) birkaç MB boyutundadır; Spark/GraphFrames üzerinde yinelemeli Pregel shuffle'ları yerine driver'da yol sıkıştırmalı Union-Find `< 0,2 sn` içinde tamamlanır.

### b) Altın Küme (`data/etiket/kurum_altin_kume.csv`, $N = 200$ Çift, 38 Pozitif / 162 Negatif) Eşik Taraması

| Jaccard Eşiği | TP | FP | FN | TN | Kesinlik (Precision) | Duyarlılık (Recall) | F1 Skoru |
| :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `≤ 0,3` | 15 | 35 | 23 | 127 | **0,3000** | 0,3947 | 0,3409 |
| `≤ 0,4` | 27 | 75 | 11 | 87 | 0,2647 | 0,7105 | 0,3857 |
| **`≤ 0,5`** | **37** | **116** | **1** | **46** | **0,2418** | **0,9737** | **0,3874** |
| `≤ 0,6` | 38 | 162 | 0 | 0 | 0,1900 | 1,0000 | 0,3193 |

**Eşik Seçimi ve Korumalı Birleştirme Gerekçesi:**
- Altın kümede en yüksek ham F1 skoru **`0,5`** (`F1 = 0,3874`, `0,4`'te `0,3857`) çıktı.
- Ancak `0,5` eşiğindeki **korumasız** LSH kenarları (`369.950` kenar) doğrudan Union-Find ile birleştirildiğinde şiddetli **zincirleme (chaining)** oluştu (`11.428` ham ad tek mega-bileşende birleşti — aşağıda Bölüm 1c).
- Bu nedenle `silver_tr_kurum_eslesme` tablosu üretilirken:
  1. `kurum_turu` her `norm_ad` için **tekil** olarak atandı (zincirlemeden etkilenmez).
  2. Union-Find sırasında **zincirleme koruması** uygulandı (`jaccard_mesafe ≤ 0,35` + aynı `kurum_turu` + farklı Türkiye şehir adı çelişkisini engelleme + farklı `"X university"` kökü çelişkisini engelleme + maskeli `"Local Institution"` / `"Investigational Site"` yer tutucularını birleştirmeme).
- **Azalma Oranı:** `17.446` ham tekil ad → **`8.404`** korumalı kanonik kurum (**`%51,83`** azalma; korumasız `0,5` LSH ile `4.515` bileşen / `%74,12` azalma).

### c) Zincirleme (Chaining) Riski Bulguları (>30 Ham Ad İçeren Bileşenler)

| Yaklaşım | >30 Adlı Bileşen | En Büyük Bileşen | Gözlenen Zincirleme Örnekleri |
| --- | ---: | ---: | --- |
| **Korumasız LSH (`≤ 0,5`)** | 7 | **11.428 ham ad** | Tek bileşende **81 farklı il** ve **250+ farklı üniversite** (`Hacettepe`, `Istanbul`, `Marmara`, `Gazi`, `Ataturk`, `Ankara City Hospital Bilkent`...) `"university faculty of medicine"` ve `"training and research hospital"` ortak kalıpları üzerinden zincirlendi. Ayrıca `Local Institution - 00XX` (`229` ad), `Research Site` (`85` ad), `* Therapeutics` (`51` ad), `* Pharmaceuticals` (`49` ad: `Novartis`, `Regeneron`, `Alexion`...) tek bileşende toplandı. |
| **Korumalı LSH (`≤ 0,35` + kurallar)** | 11 | **3.093 ham ad** | Kurum türleri birbirine karışmaktan tamamen kurtuldu ve maskeli yer tutucular ayrıldı. Buna karşın şehir/üniversite kökü içermeyen köprü adlar (ör. `"University"`, `"Faculty of Health Sciences Department of Physiotherapy and Rehabilitation"`) nedeniyle `UNIVERSITE` (`3.093` ad) ve `EGITIM_ARASTIRMA` (`1.295` ad) içinde kısmi zincirleme sürdü. Üretim düzeyinde çözüm: şablon kelimelerin (`university`, `training and research hospital`, `faculty of medicine`, `department of ...`) 3-gram öncesinde temizlenmesi (stopword/boilerplate çıkarma) ve şehir+kök bloklamasıdır. |

### d) 10 Örnek Eşleşme Bileşeni (Yalnız Kurum Adları)

| `kurum_id` | Kanonik Ad | Kurum Türü | Ham Ad Sayısı | Örnek Ham Yazımlar |
| --- | --- | --- | ---: | --- |
| `K00005` | `Marmara University` | `UNIVERSITE` | 4 | `Marmara University`, `Marmara Üniversitesi`, `Marmara üniversitesi`, `Marmara University/ Maltepe` |
| `K00006` | `Gazi University` | `UNIVERSITE` | 6 | `Gazi University`, `Gazı University`, `Gazi Universitesi`, `Gazi Üniversitesi`, `Gazi University MF`, `Gazi Unıversity` |
| `K00008` | `Ataturk University` | `UNIVERSITE` | 7 | `Ataturk University`, `Atatürk University`, `Atatürk Üniversitesi`, `Ataturk Unıversity`, `Atatürk Unıversıty`, `Ataturk Üniversity` |
| `K00010` | `Bezmialem Vakif University` | `UNIVERSITE` | 24 | `Bezmialem Vakif University`, `Bezmialem Vakıf University`, `Bezmialem Vakif University Hospital`, `Bezmialem Vakıf Üniversitesi` |
| `K00003` | `Ankara City Hospital Bilkent` | `SEHIR_HASTANESI` | 138 | `Ankara City Hospital Bilkent`, `Ankara Bilkent City Hospital`, `Ankara Bilkent Sehir Hastanesi`, `Ankara City Hospital`, `Etlik City Hospital` *(aynı ilde iki şehir hastanesi zincirlemesi)* |
| — | `Goztepe Prof. Dr. Suleyman Yalcin City Hospital` | `SEHIR_HASTANESI` | 128 | `TC Saglik Bakanligi Goztepe Prof. Dr. Suleyman Yalcin Sehir Hastanesi`, `Goztepe Prof. Dr. Suleyman Yalcin City Hospital`, `Göztepe Prof. Dr. Süleyman Yalçın City Hospital` |
| `K00007` | `Ege University` | `UNIVERSITE` | 19 | `Ege University`, `Ege Üniversitesi`, `Ege Universitesi T.F.`, `Koç University` *(köprü `"University"` üzerinden birleşme)* |
| `K00009` | `Hacettepe University Faculty of Physical Therapy and Rehabilitation` | `UNIVERSITE` | 208 | `Hacettepe University Faculty of Physical Therapy...`, `Marmara University... Physical Medicine...`, `Gazi University... Physiotherapy...` *(bölüm kalıbı zincirlemesi)* |
| `K00002` | `Kanuni Sultan Suleyman Training and Research Hospital` | `EGITIM_ARASTIRMA` | 1.295 | `Kanuni Sultan Suleyman Training and Research Hospital`, `Antalya Training and Research Hospital`, `Fatih Sultan Mehmet Training and Research Hospital` *(EAH kalıbı zincirlemesi)* |
| `K00001` | `Hacettepe University` | `UNIVERSITE` | 3.093 | `Hacettepe University`, `Istanbul University - Cerrahpasa`, `Istanbul University`, `Saglik Bilimleri Universitesi` *(köprü adlar üzerinden üniversite zincirlemesi)* |

---

## 2. Türkiye Kurum Türü Analizi (`scripts/05b_kurum_analizi.py`, 1.465,08 sn)

### a) Genel Kurum Türü Dağılımı (Etiketli Türkiye Çalışmaları, $N = 6.509$)

| Kurum Türü | Çalışma ($N$) | Pay (%) | Bildirildi | Erken Sonl. | Sonuçsuz Tam. | Kayboldu (%) | %95 Wilson GA | Tek Merkezli (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | :---: | ---: |
| `UNIVERSITE` | 3.992 | 61,33% | 66 | 34 | 3.892 | **98,35%** | `[97,90 – 98,70]` | 94,69% |
| `ENDUSTRI` | 1.323 | 20,33% | 961 | 209 | 153 | **27,36%** | `[25,03 – 29,83]` | 3,25% |
| `DIGER` | 781 | 12,00% | 20 | 22 | 739 | **97,44%** | `[96,08 – 98,34]` | 89,88% |
| `EGITIM_ARASTIRMA` | 346 | 5,32% | 13 | 6 | 327 | **96,24%** | `[93,68 – 97,79]` | 93,93% |
| `SEHIR_HASTANESI` | 52 | 0,80% | 0 | 0 | 52 | **100,00%** | `[93,12 – 100,00]` | 92,31% |
| `OZEL` | 15 | 0,23% | 1 | 1 | 13 | **93,33%** | `[70,18 – 98,81]` | 73,33% |

### b) Dönem Bazında Kompozisyon ve Tek Merkezlilik Hipotezi Testi

| Dönem | Toplam ($N$) | Kayboldu (%) | Tek Merkezli (%) | `UNIVERSITE + EAH` Payı (%) | Tek Merkezli `UNI + EAH` Payı (%) | `ENDUSTRI` Payı (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `2008–2015` | 1.196 | **46,07%** | 32,02% | 21,82% | 20,65% | **66,22%** |
| `2016–2019` | 1.451 | **77,95%** | 67,75% | 60,72% | 56,72% | 27,98% |
| `2020–2023` | 3.862 | **97,51%** | **91,74%** | **82,76%** | **78,59%** | **3,24%** |

### c) Dönem × Kurum Türü Kırılımı

| Dönem | Kurum Türü | $N$ | Dönem Payı (%) | Kayboldu (%) | %95 Wilson GA | Tek Merkezli (%) |
| --- | --- | ---: | ---: | ---: | :---: | ---: |
| `2008–2015` | `ENDUSTRI` | 792 | 66,22% | 23,36% | `[20,54 – 26,43]` | 1,77% |
| `2008–2015` | `UNIVERSITE` | 234 | 19,57% | 91,45% | `[87,17 – 94,40]` | 94,02% |
| `2008–2015` | `DIGER` | 138 | 11,54% | 90,58% | `[84,55 – 94,41]` | 86,23% |
| `2008–2015` | `EGITIM_ARASTIRMA` | 27 | 2,26% | 85,19% | `[67,52 – 94,08]` | 100,00% |
| `2008–2015` | `OZEL` | 5 | 0,42% | 80,00% | `[37,55 – 96,38]` | 60,00% |
| `2016–2019` | `UNIVERSITE` | 777 | 53,55% | 97,30% | `[95,90 – 98,23]` | 93,69% |
| `2016–2019` | `ENDUSTRI` | 406 | 27,98% | 28,82% | `[24,63 – 33,41]` | 4,19% |
| `2016–2019` | `DIGER` | 161 | 11,10% | 96,89% | `[92,94 – 98,67]` | 86,96% |
| `2016–2019` | `EGITIM_ARASTIRMA` | 104 | 7,17% | 95,19% | `[89,24 – 97,93]` | 91,35% |
| `2016–2019` | `OZEL` | 3 | 0,21% | 100,00% | `[43,85 – 100,00]` | 100,00% |
| `2020–2023` | `UNIVERSITE` | 2.981 | 77,19% | 99,16% | `[98,76 – 99,43]` | 95,00% |
| `2020–2023` | `DIGER` | 482 | 12,48% | 99,59% | `[98,50 – 99,89]` | 91,91% |
| `2020–2023` | `EGITIM_ARASTIRMA` | 215 | 5,57% | 98,14% | `[95,31 – 99,27]` | 94,42% |
| `2020–2023` | `ENDUSTRI` | 125 | 3,24% | 48,00% | `[39,43 – 56,69]` | 9,60% |
| `2020–2023` | `SEHIR_HASTANESI` | 52 | 1,35% | 100,00% | `[93,12 – 100,00]` | 92,31% |
| `2020–2023` | `OZEL` | 7 | 0,18% | 100,00% | `[64,57 – 100,00]` | 71,43% |

### d) Doğrudan Standardizasyon (Kompozisyon Etkisi vs Kurum İçi Artış)

| Ölçüt | Değer |
| --- | ---: |
| Ham `2008–2015` Türkiye kayboldu oranı | **46,07%** |
| Ham `2020–2023` Türkiye kayboldu oranı | **97,51%** |
| Toplam ham artış (`2020–2023 − 2008–2015`) | **+51,44 yüzde puan** |
| **Standardize `2020–2023` oranı** (`2008–2015` kurum türü ağırlıklarıyla) | **65,31%** |
| **Kompozisyon etkisi** (`97,51 − 65,31`) | **+32,20 yüzde puan (%62,6)** |
| **Kurum içi artış etkisi** (`65,31 − 46,07`) | **+19,24 yüzde puan (%37,4)** |

**Yorum:** Hipotez güçlü biçimde doğrulanmıştır. 2008–2015 döneminde Türkiye kayıtlarının `%66,2`'si çok merkezli `ENDUSTRI` çalışmaları iken, 2020–2023'te bu pay `%3,2`'ye gerilemiş; `UNIVERSITE + EGITIM_ARASTIRMA` kaynaklı tek merkezli çalışmaların payı `%20,7`'den **`%78,6`'ya** sıçramıştır. Kurum türü dağılımı sabit tutulsaydı 2020–2023 kayboldu oranı `%97,5` yerine **`%65,3`** olacaktı — yani `+51,44` puanlık sıçramanın **`%62,6`'sı** doğrudan kompozisyon değişiminden (akademik tek merkezli kayıt patlamasından) kaynaklanmaktadır.

---

## 3. MinHash-LSH Ölçeklenebilirlik Deneyi (Dünya `facility`, `numHashTables=3`, Jaccard ≤ `0,4`)

| Tekil Merkez Boyutu ($N$) | Süre (sn) | Eşleşen Çift Sayısı | 10k'ya Göre Süre Katı |
| ---: | ---: | ---: | ---: |
| `10.000` | 19,31 | 73.244 | `1,0×` |
| `50.000` | 308,97 | 1.939.390 | `16,0×` |
| `100.000` | 1.053,61 | 7.573.319 | `54,6×` |

**Yorum:** Girdi 10 kat artarken eşleşen çift sayısı ~103 kat (`73k → 7,57M`), süre ise ~55 kat artmıştır. Bunun temel nedeni küresel hastane adlarında `"hospital"`, `"medical center"`, `"university"` gibi çok yaygın şablon kelimelerin yoğun LSH kovaları oluşturması ve çıktı çift sayısının kendisinin $O(N^2)$ büyümesidir.

---

## 4. Üretilen Grafikler ve Delta Tabloları

- **Grafikler (`reports/figures/`):**
  - `01_kayit_yili_kayboldu.png` (güncellendi: `y=20..105` + Türkiye %95 Wilson GA)
  - `07_kurum_turu_kayboldu.png`
  - `08_lsh_esik_f1.png`
  - `09_lsh_olceklenme.png`
- **Delta Tabloları (`data/delta/`):**
  - `silver_tr_kurum_eslesme` (`17.446` satır)
  - `gold_tr_kurum` (yalnız iç kullanım)
- **Altın Küme:** `data/etiket/kurum_altin_kume.csv` (`200` elle etiketlenmiş çift)

---

## 5. Karşılaşılan Hatalar ve Çözümleri

1. **`05a_kurum_eslestirme.py` ilk çalıştırmasında `0,5` eşiği zincirlemesinin `kurum_turu`'nu bozması:** İlk çalıştırmada `kurum_turu` bileşen bazında atanınca, `11.428` adlık zincirlenmiş bileşenin tamamı `"city hospital"` içerdiği için `SEHIR_HASTANESI` olarak etiketlendi. **Çözüm:** `kurum_turu` her `norm_ad` için tekil olarak atanacak şekilde düzeltildi; hem korumasız `0,5` zincirleme denetimi hem de korumalı Union-Find (`≤ 0,35` + aynı kurum türü + şehir/üniversite kökü çelişki engeli) birlikte raporlandı.
2. **`05b_kurum_analizi.py` ölçeklenme testinde `limit()` kaynaklı tek-çekirdek darboğazı:** `dunya_fac.limit(boyut)` Spark'ta veriyi 1 bölüme (single partition) düşürdüğü için LSH tek çekirdekte takıldı. **Çözüm:** `limit(boyut).repartition(64)` eklenerek 20 çekirdeğe yayıldı ve 10k/50k/100k deneyi hatasız tamamlandı.

---

## 6. Revizyon 1 — LSH Kalite Düzeltmesi (Maskeleme + Jenerik/Bölüm Kelimesi Temizleme)

> **Değişiklik Özeti:** Kimliksiz yer tutucular `MASKELI` olarak eşleştirmeden çıkarıldı; belge sıklığı `>%2` olan jenerik kalıplar, rakam dizileri, `site`/`id` ve bölüm/uzmanlık adları (şehir adları, `"city"` ve kurum özel adları korunarak) shingle öncesinde temizlendi. `07_kurum_turu_kayboldu.png` (lejant alta alındı, `veri yok` ve `n=` etiketleri eklendi), `08_lsh_esik_f1.png` (ham vs temizlenmiş) ve `09_lsh_olceklenme.png` (ham vs temizlenmiş) güncellendi.

### a) Maskeleme (A1) ve Jenerik Kelime Çıkarma (A2)

- **Maskelenen (eşleştirmeye sokulmayan) ham ad sayısı:** **`1.014`** (`Local Institution - XXXX`, `Investigational Site Number ...`, `Research Site ...`, `Site Reference ID ...`, `Clinical Trial Site ...`, yalnız rakamlar vb.).
- **Aktif eşleştirme havuzu:** `17.446 − 1.014 = 16.432` ham ad → `8.635` temiz tekil ad → **`6.561`** kanonik kurum (**`%60,07`** azalma).
- **LSH süresi ve kenar sayısı (`≤ 0,5`):** `369.950` kenar (`277 sn`) → **`8.106` kenar (`8,38 sn`, 33× hızlanma)**; korumalı kabul edilen kenar: **`4.855`**.
- **Veriden türetilen `>%2` belge sıklığı listesi (`14.650` tekil `norm_ad` üzerinden):**
  - *Silinenler:* `university` (%37,3), `hospital` (%31,7), `of` (%24,4), `and` (%20,7), `faculty` (%19,1), `research` (%14,8), `medicine` (%14,6), `site` (%12,9), `training` (%10,3), `department` (%8,9), `health` (%8,9), `sciences` (%5,9), `medical` (%4,0), `center` (%3,7), `dr` (%3,5), `oncology` (%3,3), `id` (%3,0), `rehabilitation` (%2,9), `investigational` (%2,5), `education` (%2,3), `dentistry` (%2,1) + ek şirket/kurum kalıpları (`inc`, `llc`, `pharmaceuticals`, `therapeutics`, `ministry`, `saglik`, `bakanligi` vb.) ve bölüm/uzmanlık adları (`neurology`, `cardiology`, `pediatrics`, `bolumu`, `klinigi`, `anabilim`, `dali` vb.).
  - *Elle gözden geçirilip KORUNANLAR:* `istanbul` (%6,5), `ankara` (%5,7), diğer tüm 81 il adı, `city` (%4,1), `hacettepe` (%2,4), `ege` (%2,1).

### b) Altın Küme Karşılaştırması (A3 & A4 — Aynı `kurum_altin_kume.csv`, $N = 200$)

| Yöntem | Eşik | TP | FP | FN | TN | Kesinlik (P) | Duyarlılık (R) | F1 Skoru |
| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Ham LSH | `≤ 0,3` | 15 | 35 | 23 | 127 | 0,3000 | 0,3947 | 0,3409 |
| Ham LSH | `≤ 0,4` | 27 | 75 | 11 | 87 | 0,2647 | 0,7105 | 0,3857 |
| Ham LSH | `≤ 0,5` | 37 | 116 | 1 | 46 | 0,2418 | 0,9737 | 0,3874 |
| Ham LSH | `≤ 0,6` | 38 | 162 | 0 | 0 | 0,1900 | 1,0000 | 0,3193 |
| Temizlenmiş + Maskeli | `≤ 0,3` | 29 | 1 | 9 | 161 | 0,9667 | 0,7632 | 0,8529 |
| Temizlenmiş + Maskeli | `≤ 0,4` | 30 | 1 | 8 | 161 | 0,9677 | 0,7895 | 0,8696 |
| **Temizlenmiş + Maskeli** | **`≤ 0,5`** | **34** | **2** | **4** | **160** | **0,9444** | **0,8947** | **0,9189** |
| Temizlenmiş + Maskeli | `≤ 0,6` | 35 | 4 | 3 | 158 | 0,8974 | 0,9211 | 0,9091 |
| **Nihai Korumalı Pipeline (`kurum_id` eşleşmesi, A4)** | **`≤ 0,5` + koruma** | **33** | **1** | **5** | **161** | **0,9706** | **0,8684** | **0,9167** |

> **Sonuç:** Jenerik/bölüm temizleme + maskeleme ile altın küme F1 skoru **`0,3874` → `0,9189`** (nihai korumalı pipeline'da **`0,9167`**, kesinlik **`%97,06`**, yalnız **1** yanlış pozitif!) düzeyine yükselmiştir. Temizlenen bileşenlerde `Ege University` (`229` ad), `Gazi University` (`131` ad), `Istanbul University - Cerrahpasa` (`307` ad), `Ondokuz Mayıs University` (`123` ad), `Dokuz Eylül University` (`117` ad) ve `Istanbul Medipol University Hospital` (`107` ad) saf kurum kümeleri olarak ayrışmıştır.

### c) Ölçeklenebilirlik Karşılaştırması: Ham vs Temizlenmiş Dünya `facility` (A5, `numHashTables=3`, `≤ 0,4`)

| Boyut ($N$) | Ham Süre (sn) | Temiz Süre (sn) | Hızlanma | Ham Eşleşen Çift | Temiz Eşleşen Çift |
| ---: | ---: | ---: | :---: | ---: | ---: |
| `10.000` | 19,31 | **11,08** | `1,7×` | 73.244 | **461** |
| `50.000` | 308,97 | **70,51** | **`4,4×`** | 1.939.390 | **12.275** |
| `100.000` | 1.053,61 | **257,30** | **`4,1×`** | 7.573.319 | **49.335** |

(`50k` süresi `70,51 sn < 120 sn` olduğundan `100k` da çalıştırılmıştır; temizleme eşleşen gürültülü çift sayısını ~155 kat azaltmıştır.)
