"""
ADIM 2a — Bronze Delta tablosunun oluşturulması.
data/raw/*.jsonl.gz dosyalarını PySpark ile okur, şemayı bir kez tüm veri üzerinden
çıkarıp schemas/bronze_schema.json dosyasına kaydeder (sonraki çalışmalarda doğrudan okur)
ve data/delta/bronze_studies Delta tablosunu yazar.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StructType

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, kisa_yol, spark_oturumu_olustur

HAM_DIZIN = PROJE_KOKU / "data" / "raw"
SEMA_DOSYASI = PROJE_KOKU / "schemas" / "bronze_schema.json"
SURE_DOSYASI = PROJE_KOKU / "data" / "delta" / "_adim02_sureler.json"
BEKLENEN_SATIR = 613_799


def sure_kaydet(anahtar: str, sure_sn: float, ekstra: dict | None = None) -> None:
    """Adım 2 betik çalışma sürelerini ortak JSON dosyasına kaydeder."""
    SURE_DOSYASI.parent.mkdir(parents=True, exist_ok=True)
    veri = {}
    if SURE_DOSYASI.exists():
        with SURE_DOSYASI.open("r", encoding="utf-8") as f:
            veri = json.load(f)
    kayit = {"sure_sn": round(sure_sn, 2)}
    if ekstra:
        kayit.update(ekstra)
    veri[anahtar] = kayit
    with SURE_DOSYASI.open("w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=2)


def main() -> int:
    baslangic = time.monotonic()
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim02a_Bronze",
        driver_memory="8g",
        shuffle_partitions=64,
    )

    try:
        ham_desen = str(Path(kisa_yol(HAM_DIZIN)) / "*.jsonl.gz")
        SEMA_DOSYASI.parent.mkdir(parents=True, exist_ok=True)

        if SEMA_DOSYASI.exists():
            print(f"Kayıtlı Bronze şeması okunuyor: {SEMA_DOSYASI}")
            with SEMA_DOSYASI.open("r", encoding="utf-8") as f:
                sema = StructType.fromJson(json.load(f))
            df_ham = spark.read.schema(sema).json(ham_desen)
            sema_kaynagi = "kayitli_dosya"
        else:
            print("Bronze şeması tüm ham veri üzerinden çıkarılıyor (samplingRatio=1.0)...")
            df_ham = spark.read.option("samplingRatio", 1.0).json(ham_desen)
            with SEMA_DOSYASI.open("w", encoding="utf-8") as f:
                json.dump(json.loads(df_ham.schema.json()), f, ensure_ascii=False, indent=2)
            print(f"Bronze şeması kaydedildi: {SEMA_DOSYASI}")
            sema_kaynagi = "tum_veriden_cikarildi"

        # Kaynak dosya adı ve yükleme zamanı meta sütunlarını ekle
        df_bronze = (
            df_ham.withColumn("kaynak_dosya", F.input_file_name())
            .withColumn("yukleme_zamani", F.current_timestamp())
            .coalesce(64)
        )

        hedef_yol = delta_yolu("bronze_studies")
        print(f"Bronze Delta tablosu yazılıyor: {hedef_yol}")
        (
            df_bronze.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(hedef_yol)
        )

        # Yazılan tablodan satır sayısını doğrula
        satir_sayisi = spark.read.format("delta").load(hedef_yol).count()
        gecen_sn = time.monotonic() - baslangic

        print("\n" + "=" * 60)
        print("ADIM 2a — BRONZE ÖZETİ")
        print("=" * 60)
        print(f"  Şema kaynağı    : {sema_kaynagi}")
        print(f"  Satır sayısı    : {satir_sayisi:,}")
        print(f"  Beklenen satır  : {BEKLENEN_SATIR:,}")
        print(f"  Çalışma süresi  : {gecen_sn:.2f} sn ({gecen_sn / 60:.2f} dk)")
        print("=" * 60)

        sure_kaydet(
            "02a_bronze",
            gecen_sn,
            {"satir_sayisi": satir_sayisi, "sema_kaynagi": sema_kaynagi},
        )

        if satir_sayisi != BEKLENEN_SATIR:
            print(
                f"[HATA] Beklenen satır sayısı ({BEKLENEN_SATIR:,}) ile "
                f"okunan ({satir_sayisi:,}) uyuşmuyor!",
                file=sys.stderr,
            )
            return 1

        print("[BAŞARILI] Bronze Delta tablosu doğrulandı.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
