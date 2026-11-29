# Adım 0 Durum Raporu — Ortam Kurulumu ve Duman Testi

- **Tarih:** 2026-11-29
- **Çalışma Dizini:** `C:\Users\efeak\Desktop\Yeni klasör\01_Dersler\Büyük Veri\Büyük Veri Bitirme`
- **Genel Durum:** **TAMAMLANDI (7/7 Duman Testi GEÇTİ)**

> **Not (`PLAN.md`):** Çalışma klasörü başlangıçta tamamen boş olduğu için `PLAN.md` dosyası klasörde bulunamadı. Adım 0, verilen görev yönergesindeki tüm maddelere birebir uyularak gerçekleştirildi.

---

## 1. Sistem ve Kurulan Sürümler

| Bileşen | Sürüm / Detay |
| --- | --- |
| Python (kurulan) | `3.11.9` (`C:\Users\efeak\AppData\Local\Programs\Python\Python311\python.exe`) |
| Sanal Ortam | `.venv` (Python `3.11.9`, `pip 26.3`) |
| Java (mevcut) | OpenJDK `17.0.21.1` LTS (Microsoft Build) |
| GPU / CUDA | NVIDIA GeForce RTX 4050 Laptop GPU (6.00 GB VRAM), CUDA `12.4` |
| Hadoop Windows Araçları | `winutils.exe` (119.296 B) + `hadoop.dll` (78.848 B) — `cdarlint/winutils` (`hadoop-3.3.6/bin`) → `tools/hadoop/bin/` |
| Git | `git init` yapıldı, `.gitignore` oluşturuldu (henüz commit atılmadı) |

### Önemli Python Paketleri (`pip freeze`)

| Paket | Sürüm |
| --- | --- |
| `pyspark` | `3.5.3` |
| `delta-spark` | `3.2.1` |
| `py4j` | `0.10.9.7` |
| `torch` | `2.6.0+cu124` (CUDA 12.4 index üzerinden kuruldu) |
| `transformers` | `5.24.1` |
| `datasets` | `5.2.0` |
| `accelerate` | `1.16.0` |
| `tokenizers` | `0.23.3` |
| `pandas` | `3.1.1` |
| `pyarrow` | `26.0.1` |
| `numpy` | `2.4.6` |
| `scipy` | `1.17.1` |
| `scikit-learn` | `1.9.1` |
| `statsmodels` | `0.15.0` |
| `matplotlib` | `3.11.2` |
| `seaborn` | `0.13.2` |
| `requests` | `2.34.2` |
| `tqdm` | `4.70.1` |
| `streamlit` | `1.67.0` |
| `python-docx` | `1.2.0` |
| `python-pptx` | `1.0.2` |

Sabitlenmiş sürüm listesi `requirements.txt` dosyasına kaydedildi.

---

## 2. Duman Testi Sonuçları (`scripts/00_ortam_testi.py`)

| Test | Açıklama | Durum | Özet Çıktı |
| --- | --- | --- | --- |
| **a)** | Spark oturumu | **GEÇTİ** | Spark `3.5.3`, Master `local[*]`, Python `3.11.9` |
| **b)** | Delta Lake yazma / okuma / silme | **GEÇTİ** | `data/delta/_test` altına 4 satır yazıldı, `_delta_log` doğrulandı, 4 satır geri okundu ve klasör silindi |
| **c)** | `MinHashLSH` `approxSimilarityJoin` | **GEÇTİ** | 5 örnek kurumda (karakter 3-gram + `CountVectorizer(binary=True)`) 6 benzer çift bulundu (en yakın: `'Istanbul University Cerrahpasa'` ↔ `'Istanbul Univ. Cerrahpasa Medical Faculty'`, Jaccard mesafesi `0.5652`; `'Hacettepe University'` ↔ `'Hacettepe Univ. Faculty of Medicine'`, Jaccard mesafesi `0.6842`) |
| **d)** | `approx_count_distinct` (HyperLogLog) | **GEÇTİ** | 1.000 satır / 100 kesin tekil değer için HLL tahmini: `104` |
| **e)** | PyTorch CUDA / GPU | **GEÇTİ** | `torch.cuda.is_available() == True`, `NVIDIA GeForce RTX 4050 Laptop GPU` (6.00 GB VRAM), `torch 2.6.0+cu124` |
| **f)** | BiomedBERT tokenizer | **GEÇTİ** | `microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext` indirildi; örnek klinik cümle 20 tokene bölündü: `['[CLS]', 'randomized', 'phase', '3', 'clinical', 'trial', 'evaluating', 'overall', 'survival', 'in', 'patients', 'with', ...]` |
| **g)** | ClinicalTrials.gov API v2 | **GEÇTİ** | HTTP 200; API ve veri sürüm bilgileri başarıyla alındı (aşağıda) |

### ClinicalTrials.gov API v2 Sayıları

- **Toplam çalışma sayısı (`totalCount`):** `613,799`
- **Türkiye çalışma sayısı (`query.locn=Turkey`):** `27,642`
- **API sürümü (`apiVersion`):** `2.0.5`
- **Veri sürüm tarihi (`dataTimestamp`):** `2026-11-27T10:00:05`

---

## 3. Karşılaşılan Hatalar ve Çözümleri

1. **`winget install Python.Python.3.11` çıkış kodu 50 (`Error 0x80070032: Failed to elevate`)**
   - **Neden:** Python kurulum sihirbazı varsayılan olarak `launcher_AllUsers` bileşenini yönetici (UAC) yetkisiyle kurmaya çalıştı.
   - **Çözüm:** Kurulum kullanıcı kapsamına (`InstallAllUsers=0 Include_launcher=0 PrependPath=1`) yönlendirilerek `winget install -e --id Python.Python.3.11 --override "/quiet InstallAllUsers=0 Include_launcher=0 PrependPath=1"` ile yükseltme gerektirmeden tamamlandı ve tam yol ile doğrulandı.

2. **PySpark başlatılırken `ClassNotFoundException: org.apache.spark.deploy.SparkSubmit` ve `Sistem belirtilen yolu bulamıyor`**
   - **Neden:** Proje klasör yolu boşluk ve Türkçe karakter (`Yeni klasör`, `Büyük Veri`, `Büyük Veri Bitirme`) içerdiği için Windows `cmd.exe` / `spark-submit2.cmd` ortam değişkenlerini ve sınıf yolunu bozdu.
   - **Çözüm:** `scripts/spark_oturum.py` içine Windows `GetShortPathNameW` (8.3 kısa yol) yardımcı fonksiyonu (`kisa_yol`) eklendi. `HADOOP_HOME`, `SPARK_HOME`, `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON` ve `spark.local.dir` süreç içinde saf ASCII kısa yollara ayarlandı.

3. **Delta Lake testinde `Path.as_uri()` kaynaklı yüzde kodlama (`%20`, `%c3%b6`) uyumsuzluğu**
   - **Neden:** İlk denemede `test_delta_yolu.as_uri()` ile verilen URL-kodlu yol nedeniyle Hadoop `LocalFileSystem` veriyi `data/delta/_test` yerine masaüstünde yüzde-kodlu (`Yeni%20klas%c3%b6r`) bir klasöre yazdı ve `shutil.rmtree(test_delta_yolu)` `FileNotFoundError` verdi.
   - **Çözüm:** `scripts/spark_oturum.py` içine `delta_yolu(alt_yol)` yardımcısı eklendi (8.3 kısa yol tabanlı saf ASCII yol üretir). `scripts/00_ortam_testi.py` bu yardımcıyı kullanacak şekilde güncellendi, hatalı oluşan geçici klasör temizlendi ve test yeniden çalıştırılarak `data/delta/_test` altında `_delta_log` oluşumu, 4 satır okuma ve temizlik doğrulandı.

4. **Windows'ta Spark kapanışında geçici JAR silme uyarısı (zararsız)**
   - Spark kapanırken `data/_spark_tmp/.../org.antlr_antlr4-runtime-4.9.3.jar` üzerinde Windows dosya kilidi nedeniyle `WARN SparkEnv: Exception while deleting Spark temp dir` uyarısı üretmektedir; test sonuçlarını ve veri bütünlüğünü etkilemez.

---

## 4. Oluşturulan Klasör ve Dosya Yapısı

- Klasörler: `scripts/`, `data/raw/`, `data/delta/`, `data/_spark_tmp/`, `models/`, `reports/figures/`, `app/`, `docs/`, `durum/`, `tools/hadoop/bin/`
- Dosyalar:
  - `.gitignore`
  - `requirements.txt`
  - `scripts/spark_oturum.py`
  - `scripts/00_ortam_testi.py`
  - `durum/adim-00.md`

---

## 5. Disk Kullanımı

- **`.venv` boyutu:** `5,62 GB` (`5.756 MB`)
- **Toplam proje klasörü boyutu:** `5,63 GB` (`5.769 MB`)
- **Git durumu:** Repo başlatıldı (`git init`), `.venv/`, `data/`, `tools/hadoop/` dosyaları `.gitignore` ile dışlandı, henüz commit atılmadı.
