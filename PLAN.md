# Dönem Projesi 049 — Sonuç Bildirmeyen Klinik Araştırmalar · Çalışma Planı

Roller: **Claude** = planlama, prompt, kontrol/test · **Gemini (Antigravity)** = geliştirme · **Kullanıcı** = son testler.
Her adımın sonunda Gemini `durum/adim-XX.md` dosyasına özet yazar; Claude kontrol eder, onaylarsa sonraki prompt verilir.

## Sabit kararlar
- Ortam: yerel Windows · Python 3.11 (.venv) · PySpark 3.5.3 + delta-spark 3.2.1 · Java 17 · PyTorch CUDA (RTX 4050 6 GB)
- Dil: Türkçe (kod yorumları, rapor, sunum) · Rapor: Word (.docx) · Sunum: PowerPoint (.pptx) · Demo: Streamlit · GitHub'a yüklenecek
- Veri: ClinicalTrials.gov API v2, `fields=protocolSection,derivedSection,hasResults` (resultsSection çekilmez → disk küçük)

## Hedef değişken
- `kayboldu = 1`: overallStatus ∈ {TERMINATED, WITHDRAWN, SUSPENDED} **veya** (COMPLETED ve hasResults = false)
- `kayboldu = 0`: COMPLETED ve hasResults = true
- Üç sınıflı alternatif: {erken_sonlanma, sonuçsuz_tamamlanma, bildirildi}
- **Olgunluk filtresi:** birincil tamamlanma tarihi ≤ bugün − 3 yıl (sağ sansür önlemi); yalnız INTERVENTIONAL çalışmalar

### Adım 1 sonrası bulgular (Claude doğrulaması, veri 2026-11-27)
- Olgun (birincil tamamlanma ≤ 2023-11) girişimsel çalışmalar: erken sonlanma 35.956 · sonuçsuz tamamlanma 151.989 · sonuçlu tamamlanma 57.167 · UNKNOWN 46.149
- **Sınıf dengesi tersine:** "kayboldu" çoğunluk (~%77). Metrik olarak PR-AUC + ROC-AUC + dengeli doğruluk.
- **UNKNOWN** (durumu 2+ yıldır doğrulanmamış): ana modelde dışarıda; duyarlılık analizinde "kayboldu"ya dahil edilerek tekrar.
- **Yasal yükümlülük karıştırıcısı:** hasResults = CT.gov'a sonuç girişi; bu esas olarak ABD FDAAA kapsamındaki (ABD merkezli / FDA düzenlemeli) çalışmalar için zorunlu. Türkiye ve endüstri karşılaştırmalarında `has_us_site`, `isFdaRegulatedDrug/Device` kontrol değişkeni olmalı; aksi hâlde "Türkiye daha çok kaybediyor" sonucu yanıltıcı olur.
- Türkiye tam eşleşme: `country == "Turkey (Türkiye)"` → 27.588 çalışma.

### Adım 2 sonrası bulgular
- API'de `browseBranches` yok (Claude canlı API'de de doğruladı); hastalık alanı = MeSH `ancestors` içinden üst düzey C/F03 kategorileri (çoklu bayrak + tek "ana_alan").
- Uç değerler: start_date 1900/2099 yer tutucuları, max_age 200 yıl, enrollment 188 milyon → Gold'da kırpma/eksik kabul.
- Konum listesi zamanla güncellenir → `n_locations`, `n_countries` şüpheli sızıntı; Adım 3'te WITHDRAWN vs COMPLETED karşılaştırmasıyla sınanacak.

### Adım 3 sonrası bulgular (Claude doğrulaması)
- Evren/etiket sayıları bağımsız sorguyla birebir (263.342; 49.545 / 31.991 / 136.471 / UNKNOWN 45.335).
- Sponsor geçmişi: kaba kuvvet self-join ile 3.000 örneklemde %99,3 uyumlu; ancak tanım, değerlendirilen çalışmanın kayıt anında henüz kayıtlı olmayan (geriye dönük kaydedilmiş) çalışmaları da sayıyordu → katı tanıma geçilecek (j'nin olayları max(olay, kayit_j) gününe kaydırılır).
- Geriye dönük kayıt: 2024–2026'da kaydedilen 4.007 çalışma %97–99 "kayboldu" → kayıttan sonra da 3 yıl gerekir: evrene `study_first_submit_date ≤ 2023-11-27` eklenecek; `geriye_donuk_kayit` (kayıt > başlangıç) güvenli özellik olarak eklenecek.
- Merkez sızıntısı doğrulandı: WITHDRAWN'ların %33,7'sinde 0 merkez (COMPLETED %7,1).
- Ham oranlar: TR %86,0 kayboldu (erken sonlanma yalnız %3,6!), dünya %77,0; ABD merkezli %59,0, ABD dışı %89,2 → Türkiye farkının büyük kısmı ABD yükümlülüğünden gelebilir; Adım 8'de kontrol edilecek.
- Endüstri ham oranı %63,2, OTHER (akademi) %84,0 → "endüstri daha çok saklar" ham veride bile ters yönde.

### Adım 4 sonrası bulgular
- Katı sponsor geçmişi: Claude'un bağımsız kaba kuvvet testinde de 0 gerçek uyuşmazlık. Evren 259.009.
- Türkiye kayıt yılına göre kayboldu: ~%40–53 (2008–2015) → %99,5 (2023); dünya %70 → %93. Türkiye'de 2016 sonrası patlama (olası neden: uzmanlık tezi / tek merkezli akademik kayıtlar).
- Türkiye içinde INDUSTRY %27,4 vs OTHER %98,1 kayboldu.
- HLL bu ölçekte kesin sayımdan hızlı değil (1,24 sn vs 1,49+ sn); avantajı sabit bellek + tek geçişli GROUPING SETS. Raporda dürüstçe böyle yazılacak.
- Etik kararı: kurum düzeyinde "kaybetme oranı" sıralaması yayımlanmaz; yalnız kurum türü düzeyinde raporlanır.

### Adım 5 sonrası bulgular
- Altın küme (200 çift) etiketleri Claude örneklemesinde (40 çift) doğru.
- Ham LSH F1 ≈ 0,39: nedeni jenerik kelimeler ("training and research hospital", "university faculty of medicine") ve maskeli yer tutucular ("Local Institution - 0403", "Investigational Site Number ...") → Adım 6A'da jenerik kelime çıkarma + maskeleme ile yeniden değerlendirilecek.
- **Ana Türkiye bulgusu:** TR kayboldu 2008–15 %46,1 → 2020–23 %97,5. Kurum türü ağırlıkları sabitlenince 2020–23 = %65,3 → artışın %62,6'sı kompozisyon (endüstri payı %66 → %3; akademik tek merkezli pay %21 → %79), %37,4'ü kurum içi kötüleşme.

### Adım 6 sonrası bulgular (Claude sklearn ile bağımsız doğruladı)
- Çöküş nedeni: `eski_spark_tmp_temizle()` canlı Spark işlerinin geçici klasörünü siliyordu → yalnız 6 saatten eski klasörleri silecek şekilde düzeltildi. KURAL: Spark işi çalışırken ikinci bir Spark betiği başlatılmaz.
- S3/S4 ablasyonu S2'nin hiperparametreleriyle (ızgara yok) — hem hız hem adil karşılaştırma.
- Test (2019+, N=56.306) ROC-AUC: S1 0,868 · S2 0,881 (GBT, en iyi) · S3 (+sızıntı) 0,917 · S4 (yalnız sızıntı) 0,740. PR-AUC(bildirildi): 0,552 / 0,582 / 0,693 / 0,391.
- Sınıf ağırlığı kazanç sağlamadı (Brier kötüleşti). Rastgele bölme ROC 0,876 ~ zamansal; PR farkı taban oran farkından.
- Üç sınıf: erken sonlanma F1 yalnız 0,16 → erken sonlanma kayıt anından zor tahmin edilir.
- UNKNOWN dahil: ROC 0,902.
- Adalet: OTHER_GOV yanlış pozitif oranı 0,94; ABD dışı 0,47 vs ABD 0,10 → model "ABD dışı / kamu" çalışmalarını aşırı damgalıyor; raporda etik bölümünde.
- En önemli özellikler: has_us_site, kayit_yili, sponsor_onceki_calisma, n_primary_outcomes, sponsor_onceki_bildirme_orani.

### Adım 7 sonrası bulgular (Claude bağımsız Logit ile birebir doğruladı)
- INDUSTRY vs OTHER (N=203.949): ham OR 0,334 → M4 (faz, alan, dönem, ABD, FDA kontrollü) OR 0,407 [0,395; 0,418]. Kontroller avantajı biraz küçültüyor ama kaybettirmiyor → **iddia registry'de sonuç bildirme için çürütüldü**. Sürekli yıl ile de 0,412.
- ABD dışı OR 0,167, ABD içi OR 0,758 → yasal yükümlülük farkı büyük ölçüde kapatıyor.
- MH OR 0,360; 116 tabakanın 8'inde (çoğu erken faz) endüstri daha kötü.
- Türkiye: INDUSTRY %27,4 vs OTHER %98,1 kayboldu.
- Adım 8 için: referencesModule (DERIVED = PubMed'in NCT ile otomatik bağladığı yayın, RESULT = sonuç yayını) ham veride mevcut → "dergide yayımlanmış mı?" sorusu tüm 600 bin çalışma için API'siz cevaplanabilir.

### Adım 8 sonrası bulgular (Claude O/E'yi bağımsız birebir doğruladı)
- Türkiye genel: ham %83,7 vs dünya %76,7; tabaka bileşimiyle beklenen %84,9 → O/E 0,986; kontrollü OR 1,06 (anlamsız). **Ham fark tamamen bileşimden.**
- Dönem: 2008–15 O/E 0,81 (TR daha iyi) · 2016–19 O/E 1,00 · 2020–23 O/E 1,015 ama OR 2,89. Bu çelişki değil, tavan etkisi: %96–97'lik tabanda odds oranı büyük, olasılık farkı ~1,5 puan. "2,89 kat olasılık" ifadesi YANLIŞ → düzeltilecek.
- TAM_KAYIP (registry + PubMed): TR %57,4 vs dünya %45,3; kontrollü OR 1,13. Europe PMC düzeltmesiyle gerçek tam kayıp TR %52,4 vs dünya %38,5.
- Hiç güncellenmemiş kayıt (<30 gün): TR %38,5 vs dünya %19,2 → erken sonlanmanın kayda geçmemesinin olası açıklaması.
- TİTCK: çok uluslu CT.gov kayıtları (~170–210/yıl) ≈ TİTCK Faz III başvuruları; yalnız TR kayıtları 586 → 3.106 (TİTCK kapsamı dışındaki akademik/tez çalışmaları).

## Sızıntı kuralı (zorlu görev)
Yasak alanlar: overallStatus, whyStopped, lastUpdatePostDate, resultsFirstPostDate, gerçekleşen (ACTUAL) tarih ve katılımcı sayıları, referencesModule.
Dikkat: API **güncel** kaydı verir, kayıt anını değil. `enrollmentInfo.count` WITHDRAWN için ACTUAL=0 → ağır sızıntı; yalnız ESTIMATED tipinde kullanılabilir ya da hiç kullanılmaz. Eğitim/test ayrımı zamansal (kayıt yılına göre).

## Adımlar
| # | Adım | Çıktı |
|---|---|---|
| 0 | Ortam kurulumu + duman testi + git init | .venv, requirements.txt, scripts/00_ortam_testi.py |
| 1 | Veri alma (sayfalı, devam ettirilebilir) | data/raw/*.jsonl.gz, sayım = API countTotal |
| 2 | Bronze → Silver Delta (studies, sites, interventions, conditions, sponsors) | data/delta/*, veri kalite raporu |
| 3 | Etiket + olgunluk + sızıntısız özellik tablosu (Gold) | data/delta/gold_features |
| 4 | Betimsel analiz + HLL (ülke×faz×yıl, approx_count_distinct) | reports/figures |
| 5 | MinHash-LSH kurum eşleştirme (Türkiye merkezleri) | kurum_eslesme tablosu, örnek doğrulama |
| 6 | MLlib sınıflandırma, zamansal ayrım, sızıntılı vs sızıntısız karşılaştırma | metrikler (ROC-AUC, PR-AUC) |
| 7 | Çürütme: "endüstri sonucu daha çok saklar" — faz + hastalık alanı kontrollü | tabakalı oranlar, kontrollü regresyon |
| 8 | Türkiye köprüsü: TR vs dünya, OpenAlex NCT eşleştirmesi, TİTCK (en iyi çaba) | TR raporu |
| 9 | PubMedBERT ince ayar (30–50 bin örneklem) + ablasyon (yapısal / yapısal+metin) | models/, ablasyon tablosu |
| 10 | Streamlit demo | app/ |
| 11 | Word rapor, PowerPoint sunum, README, GitHub | docs/ |

## Klasör yapısı
```
donem-projesi-049/
  scripts/   data/raw  data/delta   models/   reports/figures   app/   docs/   durum/
```
