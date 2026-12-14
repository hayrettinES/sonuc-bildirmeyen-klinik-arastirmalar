"""12a kalite kurallarının her birinin doğru satırı yakaladığını sınar."""

import importlib.util
from datetime import date
from pathlib import Path

import pytest

KOK = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("kalite", KOK / "scripts" / "12a_kalite_karantina.py")
kalite = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(kalite)

SUTUNLAR = ("nctId overallStatus studyType study_first_submit_date kayit_yili start_date_raw start_date "
            "primary_completion_date_raw primary_completion_date enrollment_count min_age_yil max_age_yil hasResults "
            "results_first_post_date last_update_post_date n_locations n_countries lead_sponsor_class has_tr_site").split()


def temiz(**degisiklik):
    satir = dict(
        nctId="NCT01234567", overallStatus="COMPLETED", studyType="INTERVENTIONAL",
        study_first_submit_date=date(2015, 3, 1), kayit_yili=2015, start_date_raw="2015-04", start_date=date(2015, 4, 1),
        primary_completion_date_raw="2017-01", primary_completion_date=date(2017, 1, 1), enrollment_count=120,
        min_age_yil=18.0, max_age_yil=65.0, hasResults=True, results_first_post_date=date(2018, 2, 1),
        last_update_post_date=date(2019, 1, 1), n_locations=3, n_countries=1, lead_sponsor_class="OTHER", has_tr_site=False,
    )
    satir.update(degisiklik)
    return tuple(satir[s] for s in SUTUNLAR)


SEMA = ("nctId string, overallStatus string, studyType string, study_first_submit_date date, kayit_yili int, "
        "start_date_raw string, start_date date, primary_completion_date_raw string, primary_completion_date date, "
        "enrollment_count long, min_age_yil double, max_age_yil double, hasResults boolean, results_first_post_date date, "
        "last_update_post_date date, n_locations int, n_countries int, lead_sponsor_class string, has_tr_site boolean")

DURUMLAR = [
    ("R01", dict(nctId="XX123")),
    ("R03", dict(overallStatus="BITTI")),
    ("R04", dict(studyType=None)),
    ("R05", dict(study_first_submit_date=None, kayit_yili=None)),
    ("R06", dict(study_first_submit_date=date(2031, 1, 1), kayit_yili=2031)),
    ("R07", dict(kayit_yili=2014)),
    ("R08", dict(start_date=None)),
    ("R09", dict(primary_completion_date=None)),
    ("R10", dict(enrollment_count=-3)),
    ("R11", dict(min_age_yil=70.0)),
    ("R12", dict(results_first_post_date=None)),
    ("R13", dict(primary_completion_date=date(2014, 1, 1))),
    ("R14", dict(n_countries=5)),
    ("R15", dict(lead_sponsor_class="BILINMEYEN")),
    ("R16", dict(has_tr_site=True)),
]


def _denetle(spark, satirlar, tr=()):
    df = spark.createDataFrame(satirlar, SEMA)
    tr_df = spark.createDataFrame([(n,) for n in tr], "nctId string")
    return kalite.kurallari_uygula(df, tr_df)


def test_en_az_12_kural_var(spark):
    kodlar = [k[0] for k in kalite.kurallar()]
    assert len(kodlar) >= 12 and len(set(kodlar)) == len(kodlar)


def test_temiz_satir_hicbir_kurali_bozmaz(spark):
    satir = _denetle(spark, [temiz()]).first()
    assert satir["hata_kurallari"] == [] and satir["uyari_kurallari"] == []


@pytest.mark.parametrize("kod, degisiklik", DURUMLAR, ids=[d[0] for d in DURUMLAR])
def test_kural_kendi_hatasini_yakalar(spark, kod, degisiklik):
    satir = _denetle(spark, [temiz(**degisiklik)]).first()
    assert kod in satir["hata_kurallari"] + satir["uyari_kurallari"]


def test_tekrarli_kayitin_yalniz_ikincisi_isaretlenir(spark):
    sonuc = _denetle(spark, [temiz(), temiz(last_update_post_date=date(2018, 1, 1))]).collect()
    isaretli = [r for r in sonuc if "R02" in r["hata_kurallari"]]
    assert len(isaretli) == 1 and isaretli[0]["last_update_post_date"] == date(2018, 1, 1)


def test_turkiye_merkezi_tutarliligi(spark):
    satir = _denetle(spark, [temiz(has_tr_site=True)], tr=["NCT01234567"]).first()
    assert "R16" not in satir["uyari_kurallari"]
