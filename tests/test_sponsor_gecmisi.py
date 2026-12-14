"""Sponsor geçmişi özelliğinin zaman sızıntısı içermediğini sınar (Adım 3'ün katı tanımı)."""

import importlib.util
from datetime import date
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("gold", KOK / "scripts" / "03a_gold.py")
gold = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gold)

SEMA = "nctId string, lead_sponsor_name string, study_first_submit_date date, primary_completion_date date, results_first_post_date date"


def test_gelecekteki_bilgi_gecmise_sizmaz(spark):
    satirlar = [
        # A: 2010'da kayıt, 2011'de bitti, 2012'de sonuç girdi
        ("NCT00000001", "Sponsor X", date(2010, 1, 1), date(2011, 1, 1), date(2012, 6, 1)),
        # B: 2012'de kayıt (A olgun ama A'nın sonucu henüz girilmemiş)
        ("NCT00000002", "Sponsor X", date(2012, 3, 1), None, None),
        # C: 2013'te kayıt (A olgun ve sonucu girilmiş)
        ("NCT00000003", "Sponsor X", date(2013, 1, 1), None, None),
        # D: geriye dönük kayıt, 2014'te kaydedildi; B ve C'nin kayıt anında henüz yoktu
        ("NCT00000004", "sponsor x ", date(2014, 1, 1), date(2009, 1, 1), date(2015, 1, 1)),
    ]
    df = spark.createDataFrame(satirlar, SEMA)
    sonuc = {r["nctId"]: r for r in gold.sponsor_gecmisi_hesapla(df).collect()}
    assert sonuc["NCT00000001"]["sponsor_onceki_calisma"] == 0 and sonuc["NCT00000001"]["sponsor_gecmis_yok"] == 1
    assert sonuc["NCT00000002"]["sponsor_onceki_calisma"] == 1
    assert sonuc["NCT00000002"]["sponsor_onceki_bildirme_orani"] == 0.0  # sonuç sonra girildi, sayılmaz
    assert sonuc["NCT00000003"]["sponsor_onceki_bildirme_orani"] == 1.0
    assert sonuc["NCT00000003"]["sponsor_onceki_calisma"] == 2  # D henüz kayıtlı değil
