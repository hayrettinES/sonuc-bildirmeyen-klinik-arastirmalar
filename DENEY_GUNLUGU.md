# Deney Günlüğü

Her deneyin tarihi, betiği, ayarı, sonucu ve ham ölçüm dosyası. Makine künyesi: `reports/olcumler/makine_kunyesi.json`. Tüm modeller aynı zamansal ayrımla değerlendirildi: eğitim 2008–2016 (125.026), doğrulama 2017–2018 (32.407), test 2019–2023 (56.306).

| No | Tarih | Deney | Betik | Ayar | Sonuç | Ham ölçüm |
| :-: | :-- | :-- | :-- | :-- | :-- | :-- |
| D1 | 27.11.2026 | Tam veri indirme | `01_veri_cek.py` | Sayfa 1.000 kayıt, istekler arası ≥ 1,3 sn | 613.799 kayıt, 614 dosya, 22,5 dk, 0 hata | `data/raw/_kontrol_ozeti.json`, `reports/olcumler/12d_sha256.csv` |
| D2 | 29.11.2026 | Sızıntı denetimi | `03b_sizinti_denetimi.py` | Kayıt sonrası güncellenen alanlar | WITHDRAWN'da gerçekleşen katılımcı %98,7 sıfır | `data/delta/_adim03_sizinti.json` |
| D3 | 29.11.2026 | Sponsor geçmişi doğrulaması | `03d_sponsor_dogrulama.py` | 3.000 çalışma, kaba kuvvet self-join | 0 uyuşmazlık | `data/delta/_adim03_sponsor_dogrulama.json` |
| D4 | 29.11.2026 | Kesin ve yaklaşık sayım | `04b_hll.py` | rsd 0,05 / 0,02 / 0,01, 3 tekrar | Kesin 1,24 sn; HLL 1,49–5,31 sn, ort. hata %0,07–1,02 | `data/delta/_adim04_hll.json` |
| D5 | 29.11.2026 | MinHash-LSH eşik ve temizlik | `05a_kurum_eslestirme.py` | 3-gram, eşik 0,5, 200 çiftlik altın küme | F1 0,387 → 0,917 | `data/delta/_adim05a_eslestirme.json` |
| D6 | 01.12.2026 | MLlib model × özellik seti | `06a_mllib_model.py` | LR/RF/GBT × S1–S4, ızgara araması doğrulamada | S2 GBT test ROC-AUC 0,881; S3 0,917 (sızıntılı) | `data/delta/_adim06_mllib.json` |
| D7 | 01.12.2026 | Sınıf ağırlığı, rastgele bölme, 3 sınıf, UNKNOWN | `06a_mllib_model.py` | S2 GBT | 0,880 / 0,876 / erken sonlanma F1 0,16 / 0,902 | `data/delta/_adim06_mllib.json` |
| D8 | 01.12.2026 | Çürütme: endüstri iddiası | `07a_curutme.py` | M0–M5 Logit, Mantel–Haenszel 116 tabaka | M4 OR 0,407; MH 0,360 | `data/delta/_adim07_curutme.json` |
| D9 | 01.12.2026 | Türkiye O/E ve dönemler | `08c_turkiye_karsilastirma.py` | Dolaylı standardizasyon, 1.000 bootstrap | O/E 0,986 [0,979; 0,993] | `data/delta/_adim08c_turkiye.json` |
| D10 | 01.12.2026 | Europe PMC yayın taraması | `08b_europepmc_orneklem.py` | 1.200 çalışma, 1.238 istek | Düzeltilmiş tam kayıp TR %52,4, dünya %38,5 | `data/delta/_adim08b_europepmc.json` |
| D11 | 01.12.2026 | TF-IDF tabanı | `09b_tfidf_taban.py` | Spark MLlib TF-IDF + LR, regParam 0,1 | ROC-AUC 0,757 | `data/delta/_adim09b_tfidf.json` |
| D12 | 01.12.2026 | PubMedBERT ince ayarı | `09c_pubmedbert.py` | 40.000 örnek, 384 token, fp16, lr 2e-5, 2 epoch | Maskeli 0,825, maskesiz 0,824 | `data/delta/_adim09c_bert.json` |
| D13 | 01.12.2026 | Geç füzyon ve bootstrap | `09d_birlesim.py` | Doğrulamada LR, 1.000 eşleştirilmiş bootstrap | +0,0078 ROC-AUC [0,0066; 0,0091] | `data/delta/_adim09d_birlesim.json` |
| D14 | 02.12.2026 | Demo ile model eşleşmesi | `10b_demo_dogrula.py` | 1.000 rastgele test satırı | En büyük fark 0 | `data/delta/_adim10_dogrulama.json` |
| D15 | 14.12.2026 | Kalite kuralları ve hata enjeksiyonu | `12a_kalite_karantina.py` | 16 kural; 20.000 satırda 6 hata türü | Karantina %0,17; 6/6 hata yakalandı | `reports/olcumler/12a_kalite_karantina.json` |
| D16 | 14.12.2026 | İdempotent MERGE | `12a_kalite_karantina.py` | Yarı + tam + tam yükleme | 3. yüklemede 0 ekleme, 0 güncelleme | `reports/olcumler/12a_kalite_karantina.json` |
| D17 | 14.12.2026 | Birleştirme iyileştirmesi | `12b_olcek_merdiveni.py` | SortMergeJoin/AQE kapalı/200 bölüm → BroadcastHashJoin/AQE/16 bölüm, 1 ısınma + 3 ölçüm | 3,69 sn → 0,57 sn (6,5×) | `reports/olcumler/12b_olcek_merdiveni.json`, `12b_explain_*.txt` |
| D18 | 14.12.2026 | Ölçek merdiveni Spark ve pandas | `12b_olcek_merdiveni.py` | %1 / %10 / %100 | pandas küçük ölçekte, Spark %100'de hızlı; sonuçlar aynı | `reports/olcumler/12b_olcek_merdiveni.json` |
| D19 | 14.12.2026 | PubMedBERT pandas_udf çıkarımı | `12c_bert_pandas_udf.py` | 4.000 test satırı, 1 ve 2 bölüm | 168–175 satır/sn; en büyük fark 0,00035 | `reports/olcumler/12c_bert_pandas_udf.json` |

## Başarısız ya da yön değiştiren denemeler

- **OpenAlex yayın taraması (01.12.2026):** Anahtarsız günlük kota doldu (HTTP 429); Europe PMC'ye geçildi.
- **İlk LSH denemesi (29.11.2026):** Genel kelimeler ve maskeli adlar yüzünden F1 0,39 kaldı; temizlik eklendi.
- **torch'un Spark işçisinde doğrudan yüklenmesi (14.12.2026):** Windows'ta işçi süreci kapandı; model ayrı GPU sürecinde sunuldu.
- **pandas ile Delta dosyalarını doğrudan okuma (14.12.2026):** Eski Delta sürümlerinin dosyalarını da okuduğu için sayımlar farklı çıktı; ölçek örneklemleri ayrı parquet'e yazıldı.
