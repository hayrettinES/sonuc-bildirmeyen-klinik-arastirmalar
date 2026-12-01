"""
ADIM 8b — Europe PMC NCT Örneklem Taraması (Spark GEREKMEZ; requests).

Amaç:
  ClinicalTrials.gov/PubMed DERIVED bağlantısının kaçırdığı yayınları Europe PMC
  tam-metin aramasıyla ölçmek ve yanlış pozitif filtresi (derleme/meta-analiz,
  başlangıç yılı öncesi yayın, protokol makalesi ayrımı) uygulayarak "gerçek tam kayıp"
  oranını düzeltmek.

Uç nokta:
  https://www.ebi.ac.uk/europepmc/webservices/rest/search
  Parametreler: query="NCT01234567", format=json, resultType=core, pageSize=25

Çıktılar:
  - data/etiket/europepmc_orneklem.csv (commit'e girer)
  - data/delta/_adim08b_europepmc.json
  - data/delta/_adim08b_ilk30_inceleme.json (elle kesinlik denetimi için ilk 30 isabet)
"""

from __future__ import annotations

import csv
import json
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import requests

PROJE_KOKU = Path(__file__).resolve().parent.parent
HEDEFLER_JSON = PROJE_KOKU / "data" / "delta" / "_adim08_epmc_hedefler.json"
CIKTI_CSV = PROJE_KOKU / "data" / "etiket" / "europepmc_orneklem.csv"
OZET_JSON = PROJE_KOKU / "data" / "delta" / "_adim08b_europepmc.json"
ILK30_JSON = PROJE_KOKU / "data" / "delta" / "_adim08b_ilk30_inceleme.json"

BASE_URL = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
HEADERS = {"User-Agent": "bitirme-projesi-akademik/1.0"}
MIN_ARALIK_SN = 0.22  # <= 4.5 istek / sn (global kilit ile <= 5/sn sınırı)
YASAK_YAYIN_TURLERI = {"review", "systematic review", "meta-analysis"}


def wilson_ga(k: int, n: int, z: float = 1.959963984540054) -> dict[str, Any]:
    if n <= 0:
        return {"k": 0, "n": 0, "oran_pct": 0.0, "ga_alt": 0.0, "ga_ust": 0.0}
    p = k / n
    denom = 1.0 + (z * z) / n
    merkez = (p + (z * z) / (2.0 * n)) / denom
    yari = (z * math.sqrt((p * (1.0 - p) + (z * z) / (4.0 * n)) / n)) / denom
    return {
        "k": int(k),
        "n": int(n),
        "oran_pct": round(100.0 * p, 2),
        "ga_alt": round(100.0 * max(0.0, merkez - yari), 2),
        "ga_ust": round(100.0 * min(1.0, merkez + yari), 2),
    }


def sonucu_filtrele(sonuclar: list[dict[str, Any]], start_year: int) -> dict[str, Any]:
    """
    Europe PMC sonuçlarına yanlış pozitif filtresi uygular:
      (a) pubTypeList içinde Review / Systematic Review / Meta-Analysis OLMAYACAK
      (b) pubYear >= start_year olacak
      (c) başlıkta 'protocol' geçiyorsa protokol_sayisi'na yazılır, sonuç yayını sayılmaz.
    """
    uygun_sonuclar: list[dict[str, Any]] = []
    protokol_sayisi = 0

    for item in sonuclar:
        pt_list = (item.get("pubTypeList") or {}).get("pubType") or []
        if isinstance(pt_list, str):
            pt_list = [pt_list]
        pt_low = {str(x).strip().lower() for x in pt_list}

        # (a) Derleme / sistematik derleme / meta-analiz hariç
        if any(
            (t in YASAK_YAYIN_TURLERI) or ("systematic review" in t) or ("meta-analysis" in t)
            for t in pt_low
        ):
            continue

        # (b) Yayın yılı >= çalışmanın başlangıç yılı
        yil_ham = item.get("pubYear")
        try:
            yil_int = int(str(yil_ham).strip()[:4])
        except (TypeError, ValueError):
            continue
        if yil_int < start_year:
            continue

        # (c) Protokol makalesi ayrı sayılır
        baslik = str(item.get("title") or "").strip()
        if "protocol" in baslik.lower():
            protokol_sayisi += 1
            continue

        uygun_sonuclar.append(item)

    ilk_id = ""
    ilk_yil = ""
    ilk_dergi = ""
    ilk_baslik = ""
    ilk_pt: list[str] = []

    if uygun_sonuclar:
        ilk = uygun_sonuclar[0]
        ilk_id = str(ilk.get("pmid") or ilk.get("pmcid") or ilk.get("id") or "")
        ilk_yil = str(ilk.get("pubYear") or "")
        jinfo = ilk.get("journalInfo") or {}
        journal = jinfo.get("journal") or {}
        ilk_dergi = str(journal.get("title") or ilk.get("bookOrReportDetails", {}).get("publisher") or "")[:200]
        ilk_baslik = str(ilk.get("title") or "")[:300]
        pt_raw = (ilk.get("pubTypeList") or {}).get("pubType") or []
        ilk_pt = [pt_raw] if isinstance(pt_raw, str) else list(pt_raw)

    return {
        "filtreli_sonuc_sayisi": len(uygun_sonuclar),
        "protokol_sayisi": protokol_sayisi,
        "ilk_pmid_veya_id": ilk_id,
        "ilk_yil": ilk_yil,
        "ilk_dergi": ilk_dergi,
        "ilk_baslik": ilk_baslik,
        "ilk_pub_types": ilk_pt,
    }


class EuropePMCIstemci:
    def __init__(self) -> None:
        self._kilit = threading.Lock()
        self._son_istek = 0.0
        self.toplam_istek = 0
        self.tekrar_deneme = 0
        self.hata_sayisi = 0
        self._yerel = threading.local()

    def _oturum_al(self) -> requests.Session:
        s = getattr(self._yerel, "oturum", None)
        if s is None:
            s = requests.Session()
            s.headers.update(HEADERS)
            self._yerel.oturum = s
        return s

    def _hiz_siniri_bekle(self) -> None:
        with self._kilit:
            simdi = time.monotonic()
            bekle = MIN_ARALIK_SN - (simdi - self._son_istek)
            if bekle > 0:
                time.sleep(bekle)
            self._son_istek = time.monotonic()
            self.toplam_istek += 1

    def sorgula(self, nct_id: str, start_year: int) -> dict[str, Any]:
        params = {
            "query": f'"{nct_id}"',
            "format": "json",
            "resultType": "core",
            "pageSize": 25,
        }
        oturum = self._oturum_al()

        for deneme in range(6):
            self._hiz_siniri_bekle()
            try:
                r = oturum.get(BASE_URL, params=params, timeout=45)
                if r.status_code == 200:
                    veri = r.json()
                    ham_sayi = int(veri.get("hitCount", 0))
                    sonuclar = (veri.get("resultList") or {}).get("result") or []
                    filtre = sonucu_filtrele(sonuclar, start_year)
                    return {"ham_sonuc_sayisi": ham_sayi, "hata": None, **filtre}
                if r.status_code in (429, 500, 502, 503, 504):
                    with self._kilit:
                        self.tekrar_deneme += 1
                    time.sleep(min(30.0, (2 ** deneme) * 0.8))
                    continue
                with self._kilit:
                    self.hata_sayisi += 1
                return {
                    "ham_sonuc_sayisi": 0,
                    "filtreli_sonuc_sayisi": 0,
                    "protokol_sayisi": 0,
                    "ilk_pmid_veya_id": "",
                    "ilk_yil": "",
                    "ilk_dergi": "",
                    "ilk_baslik": "",
                    "ilk_pub_types": [],
                    "hata": f"HTTP {r.status_code}",
                }
            except requests.RequestException as exc:
                with self._kilit:
                    self.tekrar_deneme += 1
                if deneme == 5:
                    with self._kilit:
                        self.hata_sayisi += 1
                    return {
                        "ham_sonuc_sayisi": 0,
                        "filtreli_sonuc_sayisi": 0,
                        "protokol_sayisi": 0,
                        "ilk_pmid_veya_id": "",
                        "ilk_yil": "",
                        "ilk_dergi": "",
                        "ilk_baslik": "",
                        "ilk_pub_types": [],
                        "hata": str(exc)[:120],
                    }
                time.sleep(min(30.0, (2 ** deneme) * 0.8))

        with self._kilit:
            self.hata_sayisi += 1
        return {
            "ham_sonuc_sayisi": 0,
            "filtreli_sonuc_sayisi": 0,
            "protokol_sayisi": 0,
            "ilk_pmid_veya_id": "",
            "ilk_yil": "",
            "ilk_dergi": "",
            "ilk_baslik": "",
            "ilk_pub_types": [],
            "hata": "max_retry",
        }


def csv_yaz(satirlar: list[dict[str, Any]]) -> None:
    CIKTI_CSV.parent.mkdir(parents=True, exist_ok=True)
    alanlar = [
        "nctId",
        "grup",
        "ham_sonuc_sayisi",
        "filtreli_sonuc_sayisi",
        "protokol_sayisi",
        "ilk_pmid_veya_id",
        "ilk_yil",
        "ilk_dergi",
    ]
    with CIKTI_CSV.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=alanlar)
        w.writeheader()
        for s in satirlar:
            w.writerow({k: s[k] for k in alanlar})


def main() -> int:
    baslangic = time.monotonic()
    with HEDEFLER_JSON.open("r", encoding="utf-8") as f:
        hedefler = json.load(f)

    meta: dict[str, dict[str, Any]] = hedefler["meta"]
    istemci = EuropePMCIstemci()

    # ------------------------------------------------------------------
    # 1. Pilot: Bilinen DERIVED yayını olan 20 çalışma -> duyarlılık
    # ------------------------------------------------------------------
    print("=== 1. Europe PMC Pilot Testi (20 Bilinen DERIVED Çalışma) ===", flush=True)
    pilot_ids: list[str] = hedefler["pilot_derived_20"]
    pilot_ham = 0
    pilot_filtreli = 0
    pilot_protokol = 0
    pilot_detay = []

    with ThreadPoolExecutor(max_workers=12) as havuz:
        gelecekler = {
            havuz.submit(istemci.sorgula, nid, meta[nid]["start_year"]): nid
            for nid in pilot_ids
        }
        for fut in as_completed(gelecekler):
            nid = gelecekler[fut]
            res = fut.result()
            if res["ham_sonuc_sayisi"] > 0:
                pilot_ham += 1
            if res["filtreli_sonuc_sayisi"] > 0:
                pilot_filtreli += 1
            if res["protokol_sayisi"] > 0:
                pilot_protokol += 1
            pilot_detay.append({"nctId": nid, "start_year": meta[nid]["start_year"], **res})

    pilot_ozet = {
        "n": len(pilot_ids),
        "ham_bulunan": pilot_ham,
        "ham_duyarlilik_pct": round(100.0 * pilot_ham / len(pilot_ids), 1),
        "filtreli_bulunan": pilot_filtreli,
        "filtreli_duyarlilik_pct": round(100.0 * pilot_filtreli / len(pilot_ids), 1),
        "protokol_bulunan": pilot_protokol,
    }
    print(
        f"  Pilot (N={len(pilot_ids)}): ham={pilot_ham}/{len(pilot_ids)} (%{pilot_ozet['ham_duyarlilik_pct']}) | "
        f"filtreli={pilot_filtreli}/{len(pilot_ids)} (%{pilot_ozet['filtreli_duyarlilik_pct']}) | "
        f"protokol={pilot_protokol}",
        flush=True,
    )

    # ------------------------------------------------------------------
    # 2. Ana örneklem: 600 TR + 600 Dünya (TAM_KAYIP + COMPLETED, seed=42)
    # ------------------------------------------------------------------
    gorevler: list[tuple[str, str]] = (
        [(nid, "TR") for nid in hedefler["orneklem_tr_600"]]
        + [(nid, "DUNYA") for nid in hedefler["orneklem_dunya_600"]]
    )

    mevcut: dict[str, dict[str, Any]] = {}
    if CIKTI_CSV.exists():
        with CIKTI_CSV.open("r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                r["ham_sonuc_sayisi"] = int(r["ham_sonuc_sayisi"])
                r["filtreli_sonuc_sayisi"] = int(r["filtreli_sonuc_sayisi"])
                r["protokol_sayisi"] = int(r["protokol_sayisi"])
                mevcut[r["nctId"]] = r
        print(f"Mevcut kısmi CSV yüklendi: {len(mevcut)} kayıt", flush=True)

    eksikler = [(nid, grp) for nid, grp in gorevler if nid not in mevcut]
    print(f"\n=== 2. Ana Örneklem Taraması ({len(gorevler)} toplam, {len(eksikler)} kalan) ===", flush=True)

    sonuc_harita: dict[str, dict[str, Any]] = dict(mevcut)
    inceleme_adaylari: list[dict[str, Any]] = []

    tamamlanan = len(mevcut)
    with ThreadPoolExecutor(max_workers=12) as havuz:
        gelecekler = {
            havuz.submit(istemci.sorgula, nid, meta[nid]["start_year"]): (nid, grp)
            for nid, grp in eksikler
        }
        for fut in as_completed(gelecekler):
            nid, grp = gelecekler[fut]
            res = fut.result()
            kayit = {
                "nctId": nid,
                "grup": grp,
                "ham_sonuc_sayisi": res["ham_sonuc_sayisi"],
                "filtreli_sonuc_sayisi": res["filtreli_sonuc_sayisi"],
                "protokol_sayisi": res["protokol_sayisi"],
                "ilk_pmid_veya_id": res["ilk_pmid_veya_id"],
                "ilk_yil": res["ilk_yil"],
                "ilk_dergi": res["ilk_dergi"],
            }
            sonuc_harita[nid] = kayit
            if res["filtreli_sonuc_sayisi"] > 0:
                inceleme_adaylari.append(
                    {
                        "nctId": nid,
                        "grup": grp,
                        "start_year": meta[nid]["start_year"],
                        "calisma_basligi": meta[nid]["briefTitle"],
                        "makale_basligi": res["ilk_baslik"],
                        "ilk_dergi": res["ilk_dergi"],
                        "ilk_yil": res["ilk_yil"],
                        "ilk_pmid_veya_id": res["ilk_pmid_veya_id"],
                        "pub_types": res["ilk_pub_types"],
                        "ham_sonuc_sayisi": res["ham_sonuc_sayisi"],
                        "filtreli_sonuc_sayisi": res["filtreli_sonuc_sayisi"],
                    }
                )
            tamamlanan += 1
            if tamamlanan % 50 == 0 or tamamlanan == len(gorevler):
                sirali = [sonuc_harita[n] for n, _ in gorevler if n in sonuc_harita]
                csv_yaz(sirali)
                tr_f = sum(1 for x in sirali if x["grup"] == "TR" and x["filtreli_sonuc_sayisi"] > 0)
                tr_n = sum(1 for x in sirali if x["grup"] == "TR")
                du_f = sum(1 for x in sirali if x["grup"] == "DUNYA" and x["filtreli_sonuc_sayisi"] > 0)
                du_n = sum(1 for x in sirali if x["grup"] == "DUNYA")
                print(
                    f"  [{tamamlanan}/{len(gorevler)}] TR_filtreli={tr_f}/{tr_n} | DUNYA_filtreli={du_f}/{du_n} | "
                    f"istek={istemci.toplam_istek}, retry={istemci.tekrar_deneme}, hata={istemci.hata_sayisi}",
                    flush=True,
                )

    sirali_tum = [sonuc_harita[n] for n, _ in gorevler]
    csv_yaz(sirali_tum)

    # Elle inceleme için ilk 30 filtreli isabeti (deterministik sıra: TR ilk 15 + DUNYA ilk 15 veya toplam ilk 30)
    inceleme_adaylari.sort(key=lambda x: (0 if x["grup"] == "TR" else 1, x["nctId"]))
    tr_ilk = [x for x in inceleme_adaylari if x["grup"] == "TR"][:15]
    du_ilk = [x for x in inceleme_adaylari if x["grup"] == "DUNYA"][:15]
    ilk30 = tr_ilk + du_ilk
    if len(ilk30) < 30:
        ek_nct = {x["nctId"] for x in ilk30}
        ilk30.extend([x for x in inceleme_adaylari if x["nctId"] not in ek_nct][: 30 - len(ilk30)])
    with ILK30_JSON.open("w", encoding="utf-8") as f:
        json.dump(ilk30, f, ensure_ascii=False, indent=2)

    # Grup istatistikleri (ham, filtreli, protokol)
    orneklem_ozet: dict[str, Any] = {}
    for g in ["TR", "DUNYA"]:
        sat = [x for x in sirali_tum if x["grup"] == g]
        n = len(sat)
        orneklem_ozet[g] = {
            "n": n,
            "ham_bulunan": wilson_ga(sum(1 for x in sat if x["ham_sonuc_sayisi"] > 0), n),
            "filtreli_bulunan": wilson_ga(sum(1 for x in sat if x["filtreli_sonuc_sayisi"] > 0), n),
            "yalniz_protokol": wilson_ga(
                sum(1 for x in sat if x["filtreli_sonuc_sayisi"] == 0 and x["protokol_sayisi"] > 0), n
            ),
            "herhangi_protokol": wilson_ga(sum(1 for x in sat if x["protokol_sayisi"] > 0), n),
        }

    gecen = round(time.monotonic() - baslangic, 2)
    ozet = {
        "kaynak": "Europe PMC REST API (resultType=core, pageSize=25)",
        "pilot_derived_20": pilot_ozet,
        "orneklem": orneklem_ozet,
        "ilk30_inceleme_dosyasi": str(ILK30_JSON),
        "api_istatistik": {
            "toplam_istek": istemci.toplam_istek,
            "tekrar_deneme": istemci.tekrar_deneme,
            "hata_sayisi": istemci.hata_sayisi,
        },
        "sure_sn": gecen,
    }
    with OZET_JSON.open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    print(f"\nEurope PMC taraması tamamlandı ({gecen:.2f} sn):", flush=True)
    for g in ["TR", "DUNYA"]:
        o = orneklem_ozet[g]
        print(
            f"  {g:<5} (N={o['n']}): ham=%{o['ham_bulunan']['oran_pct']} [{o['ham_bulunan']['ga_alt']}, {o['ham_bulunan']['ga_ust']}] | "
            f"filtreli=%{o['filtreli_bulunan']['oran_pct']} [{o['filtreli_bulunan']['ga_alt']}, {o['filtreli_bulunan']['ga_ust']}] | "
            f"yalnız_protokol=%{o['yalniz_protokol']['oran_pct']}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
