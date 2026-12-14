"""Ortak test ayarları: Delta'sız, internetsiz, küçük yerel Spark oturumu."""

import sys
from pathlib import Path

import pytest

KOK = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(KOK))


@pytest.fixture(scope="session")
def spark():
    from scripts.spark_oturum import spark_oturumu_olustur

    oturum = spark_oturumu_olustur(uygulama_adi="testler", driver_memory="2g", shuffle_partitions=2, master="local[2]", delta=False)
    yield oturum
    oturum.stop()
