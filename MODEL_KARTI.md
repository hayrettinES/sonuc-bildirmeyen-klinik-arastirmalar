# Model Kartı: Sonuç Bildirmeme Riski (S2 GBT)

## Model

| Alan | Değer |
| :--- | :--- |
| Ad | S2 GBT, `models/s2_gbt_pipeline` (Spark MLlib `PipelineModel`) |
| Tür | Gradient Boosted Trees ikili sınıflandırıcı, `maxIter=100`, `maxDepth=5` |
| Hedef | `kayboldu = 1`: çalışma erken sonlandı ya da tamamlanıp ClinicalTrials.gov'a sonuç girilmedi |
| Girdiler | Yalnız kayıt anında bilinen 75 alan (13 kategorik, 62 sayısal) ve zaman güvenli sponsor geçmişi |
| Hazırlayan | Hayrettin Efe Akpolat, BMU1417 dönem projesi (No 49), Aralık 2026 |
| Kod | `scripts/06a_mllib_model.py` |

## Amaç ve sınırlar

- **Amaç:** Bir çalışmanın sonuç bildirmeden kaybolma riskini kayıt anında tahmin edip etik kurul ya da kayıt yöneticisine erken hatırlatma önceliği vermek.
- **Kullanılmamalı:** Bir çalışmayı, araştırmacıyı ya da kurumu suçlamak, yaptırım uygulamak veya sıralamak için. Sonuç girilmemiş olması suistimal anlamına gelmez; bildirim zorunluluğu ağırlıkla ABD'deki FDAAA kapsamındaki çalışmalar içindir.

## Veri

- **Kaynak:** ClinicalTrials.gov API v2, anlık görüntü 27.11.2026 (613.799 çalışma).
- **Evren:** 2008 ve sonrası kaydedilen, sonuç bildirmek için en az 3 yılı olmuş girişimsel çalışmalar. Etiketli olanlar 213.739; durumu bilinmeyen 45.270 çalışma ana modelin dışında.
- **Zamansal bölme:** Eğitim 2008–2016 (125.026), doğrulama 2017–2018 (32.407), test 2019–2023 (56.306). Hiperparametre ve eşik yalnız doğrulamada seçildi, model eğitim+doğrulamayla yeniden eğitilip testte bir kez değerlendirildi.
- **Sızıntı önlemi:** Kayıt sonrasında güncellenen alanlar (gerçekleşen katılımcı sayısı, merkez sayısı vb.) çıkarıldı. Bu alanlar eklendiğinde ROC-AUC yapay olarak 0,917'ye çıkıyor.

## Başarım (test, N = 56.306)

| Ölçüt | Değer |
| :--- | :---: |
| ROC-AUC | 0,881 |
| PR-AUC (bildirildi, azınlık sınıf) | 0,582 |
| Dengeli doğruluk (eşik 0,80) | 0,814 |
| Brier skoru | 0,091 |
| Yanlış pozitif oranı (FPR) | 0,194 |

Taban çizgisi (hep çoğunluk sınıfı): ROC-AUC 0,500, PR-AUC (bildirildi) 0,156.

## Alt grup sonuçları (test, eşik 0,80)

Yanlış pozitif: sonucunu bildirmiş bir çalışmanın yanlışlıkla riskli sayılması.

| Alt grup | N | Gerçek kayboldu oranı | ROC-AUC | Yanlış pozitif oranı |
| :--- | ---: | ---: | :---: | :---: |
| ABD merkezli | 17.714 | %62,8 | 0,755 | 0,102 |
| ABD dışı | 38.592 | %94,3 | 0,840 | 0,469 |
| Türkiye merkezli | 4.451 | %96,1 | 0,918 | 0,269 |
| Türkiye dışı | 51.855 | %83,4 | 0,874 | 0,192 |
| Sponsor: endüstri | 14.564 | %71,8 | 0,832 | 0,107 |
| Sponsor: akademik (OTHER) | 39.724 | %89,0 | 0,883 | 0,276 |
| Sponsor: kamu (OTHER_GOV) | 1.269 | %97,3 | 0,645 | 0,941 |
| Alan: kanser | 5.032 | %85,8 | 0,832 | 0,210 |
| Alan: sinir sistemi | 5.455 | %84,7 | 0,886 | 0,185 |

**Uyarı:** Tek bir küresel eşik, ABD dışındaki ve kamu sponsorlu çalışmalarda yanlış pozitifi çok artırıyor. Bu gruplarda modelin çıktısı tek başına karar için kullanılmamalı; gerekirse gruba özgü eşik seçilmeli.

## Etik notlar

- Araştırmacı adları Silver katmanından itibaren işlenmedi; kurumlar kaybolma oranına göre sıralanmadı.
- Demo ve raporda her tahminin yanında "risk tahminidir, yargı değildir" uyarısı bulunur.
- Kaynak veri ABD hükümetinin kamuya açık kaydıdır; model ve türetilmiş özet veri kişisel veri içermez.

## Bilinen sınırlılıklar

- Erken sonlanma sınıfı kayıt anından zor öngörülüyor (üç sınıflı modelde F1 0,16).
- Model ClinicalTrials.gov'a sonuç girişini ölçer; dergide yayın yanlılığını ölçmez.
- Zaman içinde kayma var: Türkiye'de 2016 sonrası kayıtların yapısı değişti (tek merkezli akademik çalışmaların payı %21'den %79'a çıktı).
