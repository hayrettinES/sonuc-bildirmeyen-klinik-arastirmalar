# Çalışma Günlüğü

Proje 49, Sonuç Bildirmeyen Klinik Araştırmalar. Her adımın ayrıntılı çıktısı `durum/adim-XX.md` dosyalarında, kod değişiklikleri git geçmişindedir.

| Tarih | Yapılan | Sorun ve çözüm |
| :--- | :--- | :--- |
| 27.11.2026 | Proje kartı incelendi, araştırma soruları, etiket tanımı ve sızıntı kuralı belirlendi. Yerel PySpark kurulumuna karar verildi. | Disk ve RAM yetecek mi diye bakıldı: 16 GB RAM, 557 GB boş disk yeterli. |
| 27.11.2026 | Ortam kuruldu (Python 3.11, PySpark 3.5.3, Delta 3.2.1, Java 17/21, winutils). ClinicalTrials.gov API v2'den 613.799 çalışma 614 sayfada indirildi (22 dk). | Klasör yolundaki boşluk ve Türkçe karakterler Spark'ı bozdu; Windows kısa yolları (8.3) kullanıldı. |
| 29.11.2026 | Bronze ve 7 Silver Delta tablosu, Gold özellik tablosu ve sızıntı denetimi. | Geriye dönük kaydedilmiş 2024–2026 çalışmaları sahte "kayboldu" etiketi üretiyordu; kayıt tarihi ≤ 27.11.2023 filtresi eklendi. Sponsor geçmişi özelliği sızıntılıydı; katı zaman tanımına geçildi ve 3.000 çalışmada kaba kuvvetle doğrulandı. |
| 29.11.2026 | Betimsel analiz, HyperLogLog deneyi, MinHash-LSH ile Türkiye kurum eşleştirme. | LSH'nin ilk F1'i 0,39 çıktı (genel kelimeler ve maskeli adlar); temizlemeyle 0,92'ye çıktı. |
| 30.11–01.12.2026 | MLlib modelleri (S1–S4), sızıntı ablasyonu, adalet denetimi. | Spark işleri art arda çöktü: geçici klasör temizliği çalışan başka bir işin klasörünü siliyordu. Temizlik yalnız 6 saatten eski klasörlerle sınırlandı; aynı anda tek Spark işi kuralı kondu. |
| 01.12.2026 | Endüstri iddiasının çürütme denemesi (M0–M5, Mantel–Haenszel). Türkiye köprüsü: O/E standardizasyonu, yayın bağlantıları, TİTCK. | OpenAlex günlük ücretsiz kotası doldu; yayın taraması Europe PMC ile yapıldı. Odds oranı ilk yorumda olasılık gibi okunmuştu; tavan etkisi açıklamasıyla düzeltildi. |
| 01.12.2026 | TF-IDF tabanı, PubMedBERT ince ayarı (RTX 4050, 67 dk), geç füzyon ve bootstrap. | — |
| 02.12.2026 | Streamlit demosu, Word raporu, sunum, README. | — |
| 04.12.2026 | GitHub'a yüklendi, demo tarayıcıda denendi. | Demo gerçek açılışta modül adı çakışmasıyla çöküyordu (otomatik test yakalamamıştı); düzeltildi. İlk tahmin 105 sn sürüyordu; Spark çekirdek sayısı sınırlanarak 54 sn'ye indi. |
| 14.12.2026 | Ders şablonundaki eksik kanıtlar tamamlandı: 16 kalite kuralı ve karantina, hata enjeksiyonu, MERGE ile idempotentlik, ölçek merdiveni, explain() ve Spark UI, PubMedBERT'in pandas_udf ile çalıştırılması, SHA-256 erişim kanıtı, açık veri ve DCAT, model kartı. Rapor şablonu dolduruldu. | Spark 3.5'in Arrow kütüphanesi Java 21'de çalışmadı; bu adım Java 17 ile çalıştırıldı. Torch, Spark'ın Windows Python işçisinde süreci kapattığı için model ayrı bir GPU sürecinde sunuldu. Kurallardan biri Türkiye'yi yanlış yazımla arıyordu ("Turkey (Türkiye)"), düzeltildi. |
