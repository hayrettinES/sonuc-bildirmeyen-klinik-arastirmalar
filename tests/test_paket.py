"""Teslim edilen ölçüm ve açık veri dosyalarının tutarlılığı."""

import csv
import json
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
OLCUM = KOK / "reports" / "olcumler"


def test_sha256_listesi_tam():
    with (OLCUM / "12d_sha256.csv").open(encoding="utf-8") as f:
        satirlar = list(csv.DictReader(f))
    assert len(satirlar) == 614
    assert all(len(s["sha256"]) == 64 and int(s["bayt"]) > 0 for s in satirlar)
    assert sum(int(s["bayt"]) for s in satirlar) > 1e9  # ölçek ölçütü: en az 1 GB


def test_hata_enjeksiyonu_tamami_yakalandi():
    j = json.loads((OLCUM / "12a_kalite_karantina.json").read_text(encoding="utf-8"))
    assert len(j["kurallar"]) >= 12
    assert len(j["hata_enjeksiyonu"]) >= 2 and all(h["yakalandi"] for h in j["hata_enjeksiyonu"])
    assert j["idempotentlik"]["ozetler_ayni"] and j["idempotentlik"]["adimlar"][-1]["eklenen"] == 0


def test_olcek_merdiveni_uc_basamak_ve_ayni_sonuc():
    j = json.loads((OLCUM / "12b_olcek_merdiveni.json").read_text(encoding="utf-8"))
    assert [m["oran_yuzde"] for m in j["olcek_merdiveni"]] == [1, 10, 100]
    assert all(m["sonuclar_ayni"] for m in j["olcek_merdiveni"])
    assert j["iyilestirilmis"]["ortanca_sn"] < j["temel"]["ortanca_sn"]


def test_acik_veri_kisisel_bilgi_icermez_ve_toplam_tutar():
    with (KOK / "acik_veri" / "kaybolan_calismalar_ozet.csv").open(encoding="utf-8") as f:
        satirlar = list(csv.DictReader(f))
    assert sum(int(s["calisma_sayisi"]) for s in satirlar) == 213_739
    assert not any(k in satirlar[0] for k in ("nctId", "lead_sponsor_name", "facility"))
    for s in satirlar:
        assert int(s["sonuc_bildirilen"]) + int(s["erken_sonlanan"]) + int(s["sonucsuz_tamamlanan"]) == int(s["calisma_sayisi"])
