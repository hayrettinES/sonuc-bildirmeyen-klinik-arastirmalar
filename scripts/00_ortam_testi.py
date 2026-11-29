"""
ADIM 0 — Ortam kurulumu ve duman testi (smoke test).
Spark, Delta Lake, MinHashLSH, HyperLogLog, PyTorch CUDA,
BiomedBERT tokenizer ve ClinicalTrials.gov API v2 erişimini doğrular.
"""

from __future__ import annotations

import shutil
import sys
import traceback
from pathlib import Path

# Proje kökünü sys.path'e ekle
PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur


def sonuc_yaz(kod: str, baslik: str, gecti: bool, detay: str) -> tuple[str, str, bool, str]:
    """Test sonucunu standart biçimde ekrana yazdırır."""
    durum = "GEÇTİ" if gecti else "KALDI"
    print(f"\n[{durum}] {kod}) {baslik}")
    for satir in detay.strip().splitlines():
        print(f"    {satir}")
    return (kod, baslik, gecti, detay)


def main() -> int:
    sonuclar: list[tuple[str, str, bool, str]] = []
    spark = None

    # ------------------------------------------------------------------
    # a) Spark oturumu açılması ve sürüm kontrolü
    # ------------------------------------------------------------------
    try:
        spark = spark_oturumu_olustur(uygulama_adi="Adim00_OrtamTesti")
        surum = spark.version
        detay = (
            f"Spark sürümü: {surum}\n"
            f"Master: {spark.sparkContext.master}\n"
            f"Python: {sys.version.split()[0]}"
        )
        sonuclar.append(sonuc_yaz("a", "Spark oturumu", True, detay))
    except Exception:
        sonuclar.append(sonuc_yaz("a", "Spark oturumu", False, traceback.format_exc()))

    # ------------------------------------------------------------------
    # b) Delta Lake yazma, geri okuma, satır doğrulama ve temizlik
    # ------------------------------------------------------------------
    test_delta_yolu = PROJE_KOKU / "data" / "delta" / "_test"
    try:
        if spark is None:
            raise RuntimeError("Spark oturumu açılamadığı için Delta testi çalıştırılamadı.")

        if test_delta_yolu.exists():
            shutil.rmtree(test_delta_yolu)

        ornek_veri = [
            (1, "NCT00000001", "COMPLETED"),
            (2, "NCT00000002", "TERMINATED"),
            (3, "NCT00000003", "COMPLETED"),
            (4, "NCT00000004", "RECRUITING"),
        ]
        df = spark.createDataFrame(ornek_veri, ["id", "nct_id", "durum"])
        delta_hedef = delta_yolu("_test")

        df.write.format("delta").mode("overwrite").save(delta_hedef)
        assert test_delta_yolu.exists() and (test_delta_yolu / "_delta_log").exists(), (
            f"Delta çıktısı beklenen dizinde bulunamadı: {test_delta_yolu}"
        )

        okunan_df = spark.read.format("delta").load(delta_hedef)
        satir_sayisi = okunan_df.count()

        assert satir_sayisi == len(ornek_veri), (
            f"Beklenen satır sayısı {len(ornek_veri)}, okunan {satir_sayisi}"
        )

        # Test dizinini temizle
        shutil.rmtree(test_delta_yolu)
        silindi_mi = not test_delta_yolu.exists()
        assert silindi_mi, "Test Delta klasörü silinemedi."

        detay = (
            f"Yazılan ve geri okunan satır sayısı: {satir_sayisi}\n"
            f"Test dizini ({test_delta_yolu.relative_to(PROJE_KOKU)}) başarıyla temizlendi."
        )
        sonuclar.append(sonuc_yaz("b", "Delta Lake yazma/okuma/silme", True, detay))
    except Exception:
        if test_delta_yolu.exists():
            shutil.rmtree(test_delta_yolu, ignore_errors=True)
        sonuclar.append(
            sonuc_yaz("b", "Delta Lake yazma/okuma/silme", False, traceback.format_exc())
        )

    # ------------------------------------------------------------------
    # c) MinHashLSH ile örnek kurum adlarında approxSimilarityJoin
    # ------------------------------------------------------------------
    try:
        if spark is None:
            raise RuntimeError("Spark oturumu açılamadığı için MinHashLSH testi çalıştırılamadı.")

        from pyspark.ml.feature import CountVectorizer, MinHashLSH
        from pyspark.sql import functions as F

        kurumlar = [
            (1, "Hacettepe University"),
            (2, "Hacettepe Univ. Faculty of Medicine"),
            (3, "Istanbul University Cerrahpasa"),
            (4, "Istanbul Univ. Cerrahpasa Medical Faculty"),
            (5, "Ankara University"),
        ]

        # Karakter 3-gramları üreterek kısaltmalı kurum adlarında da yüksek örtüşme yakala
        def uc_gramlar(metin: str) -> list[str]:
            temiz = " ".join(metin.lower().replace(".", "").split())
            return [temiz[i : i + 3] for i in range(max(1, len(temiz) - 2))]

        kurum_satirlari = [(kid, ad, uc_gramlar(ad)) for kid, ad in kurumlar]
        df_kurum = spark.createDataFrame(kurum_satirlari, ["id", "kurum_adi", "ngramlar"])

        cv = CountVectorizer(inputCol="ngramlar", outputCol="ozellikler", binary=True)
        cv_model = cv.fit(df_kurum)
        df_vektor = cv_model.transform(df_kurum)

        mh = MinHashLSH(inputCol="ozellikler", outputCol="hashler", numHashTables=5, seed=42)
        mh_model = mh.fit(df_vektor)

        benzerler = (
            mh_model.approxSimilarityJoin(df_vektor, df_vektor, 0.85, distCol="jaccard_mesafe")
            .filter(F.col("datasetA.id") < F.col("datasetB.id"))
            .select(
                F.col("datasetA.kurum_adi").alias("kurum_a"),
                F.col("datasetB.kurum_adi").alias("kurum_b"),
                F.round("jaccard_mesafe", 4).alias("jaccard_mesafe"),
            )
            .orderBy("jaccard_mesafe")
            .collect()
        )

        assert len(benzerler) > 0, "MinHashLSH hiçbir benzer kurum çifti döndürmedi."

        satirlar = [f"Bulunan benzer çift sayısı: {len(benzerler)}"]
        for r in benzerler:
            satirlar.append(
                f"  '{r['kurum_a']}' <-> '{r['kurum_b']}' (Jaccard mesafesi: {r['jaccard_mesafe']})"
            )
        sonuclar.append(sonuc_yaz("c", "MinHashLSH approxSimilarityJoin", True, "\n".join(satirlar)))
    except Exception:
        sonuclar.append(
            sonuc_yaz("c", "MinHashLSH approxSimilarityJoin", False, traceback.format_exc())
        )

    # ------------------------------------------------------------------
    # d) approx_count_distinct (HyperLogLog) testi
    # ------------------------------------------------------------------
    try:
        if spark is None:
            raise RuntimeError("Spark oturumu açılamadığı için HyperLogLog testi çalıştırılamadı.")

        from pyspark.sql import functions as F

        # 1000 satır içinde 100 farklı değer
        df_hll = spark.range(0, 1000).withColumn("grup", (F.col("id") % 100).cast("string"))
        sonuc = df_hll.select(
            F.countDistinct("grup").alias("kesin_tekil"),
            F.approx_count_distinct("grup", rsd=0.05).alias("hll_tahmin"),
        ).collect()[0]

        kesin = sonuc["kesin_tekil"]
        tahmin = sonuc["hll_tahmin"]
        assert kesin == 100 and 85 <= tahmin <= 115, (
            f"Beklenmeyen HyperLogLog sonucu: kesin={kesin}, tahmin={tahmin}"
        )

        detay = f"Kesin tekil sayısı: {kesin}, HyperLogLog (approx_count_distinct) tahmini: {tahmin}"
        sonuclar.append(sonuc_yaz("d", "approx_count_distinct (HyperLogLog)", True, detay))
    except Exception:
        sonuclar.append(
            sonuc_yaz("d", "approx_count_distinct (HyperLogLog)", False, traceback.format_exc())
        )

    # Spark oturumunu erken kapatarak bellek boşalt
    if spark is not None:
        try:
            spark.stop()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # e) PyTorch CUDA kontrolü
    # ------------------------------------------------------------------
    try:
        import torch

        cuda_var = torch.cuda.is_available()
        if not cuda_var:
            raise RuntimeError(
                f"torch.cuda.is_available() False döndü (torch={torch.__version__}, cuda={torch.version.cuda})."
            )
        gpu_adi = torch.cuda.get_device_name(0)
        vram_gb = torch.cuda.get_device_properties(0).total_memory / (1024**3)
        detay = (
            f"PyTorch sürümü: {torch.__version__}\n"
            f"CUDA sürümü: {torch.version.cuda}\n"
            f"torch.cuda.is_available(): {cuda_var}\n"
            f"GPU: {gpu_adi} ({vram_gb:.2f} GB VRAM)"
        )
        sonuclar.append(sonuc_yaz("e", "PyTorch CUDA / GPU", True, detay))
    except Exception:
        sonuclar.append(sonuc_yaz("e", "PyTorch CUDA / GPU", False, traceback.format_exc()))

    # ------------------------------------------------------------------
    # f) BiomedBERT tokenizer indirme ve tokenizasyon testi
    # ------------------------------------------------------------------
    try:
        from transformers import AutoTokenizer

        model_adi = "microsoft/BiomedNLP-BiomedBERT-base-uncased-abstract-fulltext"
        tokenizer = AutoTokenizer.from_pretrained(model_adi)
        ornek_cumle = (
            "Randomized phase 3 clinical trial evaluating overall survival in patients "
            "with non-small cell lung cancer."
        )
        cikti = tokenizer(ornek_cumle, return_tensors="pt")
        tokenlar = tokenizer.convert_ids_to_tokens(cikti["input_ids"][0].tolist())
        assert len(tokenlar) > 5, "Token sayısı beklenenden az."

        detay = (
            f"Model: {model_adi}\n"
            f"Örnek cümle: {ornek_cumle}\n"
            f"Token sayısı: {len(tokenlar)}\n"
            f"İlk 12 token: {tokenlar[:12]}"
        )
        sonuclar.append(sonuc_yaz("f", "BiomedBERT tokenizer", True, detay))
    except Exception:
        sonuclar.append(sonuc_yaz("f", "BiomedBERT tokenizer", False, traceback.format_exc()))

    # ------------------------------------------------------------------
    # g) ClinicalTrials.gov API v2 erişimi
    # ------------------------------------------------------------------
    try:
        import requests

        zaman_asimi = 30

        r_tum = requests.get(
            "https://clinicaltrials.gov/api/v2/studies",
            params={"pageSize": 1, "countTotal": "true"},
            timeout=zaman_asimi,
        )
        r_tum.raise_for_status()
        toplam_sayi = r_tum.json().get("totalCount")

        r_tr = requests.get(
            "https://clinicaltrials.gov/api/v2/studies",
            params={"pageSize": 1, "countTotal": "true", "query.locn": "Turkey"},
            timeout=zaman_asimi,
        )
        r_tr.raise_for_status()
        turkiye_sayi = r_tr.json().get("totalCount")

        r_ver = requests.get(
            "https://clinicaltrials.gov/api/v2/version",
            timeout=zaman_asimi,
        )
        r_ver.raise_for_status()
        ver_json = r_ver.json()
        api_surumu = ver_json.get("apiVersion")
        veri_tarihi = ver_json.get("dataTimestamp")

        assert toplam_sayi is not None and turkiye_sayi is not None and veri_tarihi is not None

        detay = (
            f"Toplam çalışma sayısı (totalCount): {toplam_sayi:,}\n"
            f"Türkiye çalışma sayısı (query.locn=Turkey): {turkiye_sayi:,}\n"
            f"API sürümü: {api_surumu}\n"
            f"Veri sürüm tarihi (dataTimestamp): {veri_tarihi}"
        )
        sonuclar.append(sonuc_yaz("g", "ClinicalTrials.gov API v2", True, detay))
    except Exception:
        sonuclar.append(
            sonuc_yaz("g", "ClinicalTrials.gov API v2", False, traceback.format_exc())
        )

    # ------------------------------------------------------------------
    # Özet
    # ------------------------------------------------------------------
    print("\n" + "=" * 60)
    print("ADIM 0 DUMAN TESTİ ÖZETİ")
    print("=" * 60)
    kalan = 0
    for kod, baslik, gecti, _ in sonuclar:
        durum = "GEÇTİ" if gecti else "KALDI"
        if not gecti:
            kalan += 1
        print(f"  {kod}) {baslik:<38} : {durum}")
    print("=" * 60)
    print(f"Toplam: {len(sonuclar) - kalan}/{len(sonuclar)} GEÇTİ")

    return 0 if kalan == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
