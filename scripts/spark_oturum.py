"""
Ortak SparkSession fabrikası.
Projedeki tüm PySpark ve Delta Lake adımları bu modül üzerinden oturum açar.
"""

from __future__ import annotations

import ctypes
import os
import shutil
import sys
from pathlib import Path
from typing import Optional

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# Proje kök dizini (scripts/ klasörünün bir üstü)
PROJE_KOKU = Path(__file__).resolve().parent.parent
HADOOP_DIZINI = PROJE_KOKU / "tools" / "hadoop"
SPARK_TMP_DIZINI = PROJE_KOKU / "data" / "_spark_tmp"


def kisa_yol(yol: Path | str) -> str:
    """
    Windows'ta boşluk veya Türkçe karakter (ö, ü, ş, vb.) içeren yolların
    cmd.exe / spark-submit.cmd tarafından bozulmasını önlemek için
    8.3 kısa yolunu (pure ASCII) döndürür.
    """
    yol_str = str(yol)
    if os.name != "nt":
        return yol_str
    buf = ctypes.create_unicode_buffer(1024)
    uzunluk = ctypes.windll.kernel32.GetShortPathNameW(yol_str, buf, len(buf))
    if uzunluk > 0:
        return buf.value
    return yol_str


def delta_yolu(alt_yol: str) -> str:
    """
    data/delta/<alt_yol> için Hadoop/Delta ile uyumlu (boşluksuz ve ASCII)
    8.3 tabanlı dosya yolu döndürür.
    """
    delta_kok = PROJE_KOKU / "data" / "delta"
    delta_kok.mkdir(parents=True, exist_ok=True)
    return str(Path(kisa_yol(delta_kok)) / alt_yol)


def ortam_degiskenlerini_ayarla() -> None:
    """
    Windows'ta PySpark ve Hadoop'un sorunsuz çalışması için gerekli
    ortam değişkenlerini yalnızca süreç (process) düzeyinde ayarlar.
    Sistem ortam değişkenlerini değiştirmez.
    """
    hadoop_yolu = kisa_yol(HADOOP_DIZINI)
    hadoop_bin = kisa_yol(HADOOP_DIZINI / "bin")
    python_yolu = kisa_yol(sys.executable)
    spark_home = kisa_yol(Path(pyspark.__file__).resolve().parent)

    os.environ["HADOOP_HOME"] = hadoop_yolu
    os.environ["hadoop.home.dir"] = hadoop_yolu
    os.environ["SPARK_HOME"] = spark_home

    # hadoop.dll ve winutils.exe'nin bulunabilmesi için bin klasörünü PATH başına ekle
    mevcut_path = os.environ.get("PATH", "")
    if hadoop_bin not in mevcut_path.split(os.pathsep):
        os.environ["PATH"] = hadoop_bin + os.pathsep + mevcut_path

    # Spark worker süreçlerinin mevcut .venv Python yorumlayıcısını kullanmasını garantile
    os.environ["PYSPARK_PYTHON"] = python_yolu
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_yolu


def eski_spark_tmp_temizle() -> None:
    """
    Önceki oturumlardan kalan data/_spark_tmp/spark-* geçici klasörlerini
    silmeyi dener; dosya kilidi vb. hatalarda sessizce geçer.
    """
    # DÜZELTME: Önceden TÜM spark-* klasörleri siliniyordu; aynı anda çalışan
    # başka bir Spark işinin canlı geçici klasörü de silinip o iş FileNotFoundError ile
    # çöküyordu. Artık yalnız 6 saatten uzun süredir dokunulmamış klasörler silinir.
    if not SPARK_TMP_DIZINI.exists():
        return
    import time as _time
    esik = _time.time() - 6 * 3600
    for oge in list(SPARK_TMP_DIZINI.glob("spark-*")) + list(SPARK_TMP_DIZINI.glob("blockmgr-*")):
        try:
            if oge.stat().st_mtime > esik:
                continue
            if oge.is_dir():
                shutil.rmtree(oge, ignore_errors=True)
            else:
                oge.unlink(missing_ok=True)
        except Exception:
            pass


def spark_oturumu_olustur(
    uygulama_adi: str = "KlinikArastirmalarBuyukVeri",
    driver_memory: str = "8g",
    shuffle_partitions: int = 64,
    master: str = "local[*]",
    ek_ayarlar: Optional[dict[str, str]] = None,
    delta: bool = True,
) -> SparkSession:
    """
    Delta Lake destekli, UTC saat dilimli ve proje içi geçici dizinli
    SparkSession nesnesi oluşturur veya mevcut olanı döndürür.
    """
    # Geçici Spark dizinini oluştur ve önceki oturumlardan kalan spark-* klasörlerini temizle
    SPARK_TMP_DIZINI.mkdir(parents=True, exist_ok=True)
    eski_spark_tmp_temizle()
    ortam_degiskenlerini_ayarla()

    tmp_kisa = kisa_yol(SPARK_TMP_DIZINI)
    hadoop_bin_kisa = kisa_yol(HADOOP_DIZINI / "bin")

    builder = (
        SparkSession.builder.appName(uygulama_adi)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.local.dir", tmp_kisa)
        # Windows'ta yerel Hadoop kütüphanesinin (hadoop.dll) kullanılması
        .config("spark.hadoop.io.native.lib.available", "true")
        .config("spark.driver.extraLibraryPath", hadoop_bin_kisa)
    )

    if ek_ayarlar:
        for anahtar, deger in ek_ayarlar.items():
            builder = builder.config(anahtar, deger)

    if delta:
        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        # Delta gerektirmeyen işler (demo, testler) Maven'e bağlanmadan, internetsiz açılır.
        spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
