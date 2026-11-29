"""
ADIM 1 — ClinicalTrials.gov API v2 üzerinden tüm çalışmaların ham JSONL.GZ olarak çekilmesi.
Spark kullanmaz; requests ile düz Python, sayfalı ve kesintiye dayanıklı (devam ettirilebilir).
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from tqdm import tqdm

PROJE_KOKU = Path(__file__).resolve().parent.parent
HAM_DIZIN = PROJE_KOKU / "data" / "raw"
DURUM_DOSYASI = HAM_DIZIN / "_durum.json"

API_STUDIES_URL = "https://clinicaltrials.gov/api/v2/studies"
API_VERSION_URL = "https://clinicaltrials.gov/api/v2/version"

SAYFA_BOYUTU = 1000
ISTENEN_ALANLAR = "protocolSection,derivedSection,hasResults"
ZAMAN_ASIMI_SN = 60
MAKS_DENEME = 6
MIN_ISTEK_ARALIGI_SN = 1.3


def atomik_json_yaz(yol: Path, veri: dict[str, Any]) -> None:
    """JSON dosyasını geçici dosyaya yazıp atomik olarak değiştirir."""
    gecici = yol.with_suffix(yol.suffix + ".tmp")
    with gecici.open("w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=2)
    os.replace(gecici, yol)


def sayfa_jsonl_gz_yaz(yol: Path, kayitlar: list[dict[str, Any]]) -> None:
    """Bir sayfadaki kayıtları sıkıştırılmış JSONL (.jsonl.gz) olarak atomik yazar."""
    gecici = yol.with_suffix(yol.suffix + ".tmp")
    with gzip.open(gecici, "wt", encoding="utf-8", compresslevel=6) as f:
        for kayit in kayitlar:
            f.write(json.dumps(kayit, ensure_ascii=False, separators=(",", ":")))
            f.write("\n")
    os.replace(gecici, yol)


def guvenli_get(
    oturum: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
    hata_gunlugu: list[str] | None = None,
) -> requests.Response:
    """
    Zaman aşımı 60 sn, 429/5xx ve ağ hatalarında üstel bekleme ile
    en çok 6 deneme yapan GET sarmalayıcısı.
    """
    son_hata: Exception | None = None
    for deneme in range(1, MAKS_DENEME + 1):
        try:
            yanit = oturum.get(url, params=params, timeout=ZAMAN_ASIMI_SN)
            if yanit.status_code == 200:
                return yanit

            # 429 veya 5xx ise üstel bekleme ile yeniden dene
            if yanit.status_code == 429 or 500 <= yanit.status_code < 600:
                retry_after = yanit.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    bekleme = max(float(retry_after), float(2**deneme))
                else:
                    bekleme = float(2**deneme)
                mesaj = (
                    f"HTTP {yanit.status_code} ({url}), deneme {deneme}/{MAKS_DENEME}, "
                    f"{bekleme:.1f} sn bekleniyor."
                )
                if hata_gunlugu is not None:
                    hata_gunlugu.append(mesaj)
                print(f"[UYARI] {mesaj}", file=sys.stderr)
                if deneme < MAKS_DENEME:
                    time.sleep(bekleme)
                    continue

            # Diğer 4xx hatalarında hemen yükselt (ör. geçersiz fields parametresi)
            yanit.raise_for_status()
        except requests.RequestException as exc:
            son_hata = exc
            bekleme = float(2**deneme)
            mesaj = (
                f"İstek hatası ({type(exc).__name__}: {exc}), deneme {deneme}/{MAKS_DENEME}, "
                f"{bekleme:.1f} sn bekleniyor."
            )
            if hata_gunlugu is not None:
                hata_gunlugu.append(mesaj)
            print(f"[UYARI] {mesaj}", file=sys.stderr)
            if deneme < MAKS_DENEME:
                time.sleep(bekleme)
            else:
                raise

    if son_hata is not None:
        raise son_hata
    raise RuntimeError(f"{MAKS_DENEME} deneme sonunda istek başarısız oldu: {url}")


def surum_bilgisi_al(
    oturum: requests.Session, hata_gunlugu: list[str] | None = None
) -> dict[str, Any]:
    """/api/v2/version uç noktasından API sürümü ve dataTimestamp bilgisini alır."""
    yanit = guvenli_get(oturum, API_VERSION_URL, hata_gunlugu=hata_gunlugu)
    return yanit.json()


def tek_sayfa_deneme(oturum: requests.Session) -> int:
    """
    1 sayfalık deneme isteği atar ve ilk kayıtta protocolSection, derivedSection,
    hasResults alanlarının geldiğini, resultsSection'ın gelmediğini doğrular.
    """
    print("=== 1 Sayfalık Deneme İsteği Başlatılıyor ===")
    surum = surum_bilgisi_al(oturum)
    print(
        f"API Sürümü: {surum.get('apiVersion')} | "
        f"dataTimestamp: {surum.get('dataTimestamp')}"
    )

    params = {
        "format": "json",
        "pageSize": SAYFA_BOYUTU,
        "fields": ISTENEN_ALANLAR,
        "countTotal": "true",
    }
    yanit = guvenli_get(oturum, API_STUDIES_URL, params=params)
    veri = yanit.json()

    calismalar = veri.get("studies", [])
    toplam_sayi = veri.get("totalCount")
    sonraki_token = veri.get("nextPageToken")

    print(f"HTTP Durum: {yanit.status_code}")
    print(f"totalCount: {toplam_sayi:,}")
    print(f"Gelen kayıt sayısı: {len(calismalar)}")
    print(f"nextPageToken var mı?: {bool(sonraki_token)}")

    if not calismalar:
        print("[HATA] Hiç kayıt dönmedi!", file=sys.stderr)
        return 1

    ilk_kayit = calismalar[0]
    ust_anahtarlar = sorted(ilk_kayit.keys())
    print(f"İlk kayıt üst düzey anahtarları: {ust_anahtarlar}")

    gerekli = {"protocolSection", "derivedSection", "hasResults"}
    eksik = gerekli - set(ust_anahtarlar)
    results_var = "resultsSection" in ust_anahtarlar

    # derivedSection bazı kayıtlarda olmayabilir; tüm sayfa içinde kontrol et
    protocol_var_sayisi = sum(1 for c in calismalar if "protocolSection" in c)
    derived_var_sayisi = sum(1 for c in calismalar if "derivedSection" in c)
    has_results_var_sayisi = sum(1 for c in calismalar if "hasResults" in c)
    results_var_sayisi = sum(1 for c in calismalar if "resultsSection" in c)

    print(
        f"Sayfa içi alan varlığı (1000 kayıt): "
        f"protocolSection={protocol_var_sayisi}, "
        f"derivedSection={derived_var_sayisi}, "
        f"hasResults={has_results_var_sayisi}, "
        f"resultsSection={results_var_sayisi}"
    )

    if eksik:
        print(f"[UYARI] İlk kayıtta eksik anahtarlar: {eksik}")
    if results_var or results_var_sayisi > 0:
        print("[HATA] resultsSection istenmediği hâlde geldi!", file=sys.stderr)
        return 1

    if protocol_var_sayisi == len(calismalar) and has_results_var_sayisi == len(calismalar) and derived_var_sayisi > 0:
        print("[BAŞARILI] fields=protocolSection,derivedSection,hasResults biçimi doğrulandı.")
        return 0

    print("[HATA] Beklenen alanlar doğrulanamadı!", file=sys.stderr)
    return 1


def tam_cekim(oturum: requests.Session) -> int:
    """Tüm sayfaları data/raw/sayfa_XXXXX.jsonl.gz olarak çeker (devam ettirilebilir)."""
    HAM_DIZIN.mkdir(parents=True, exist_ok=True)

    # Önceki durum varsa yükle
    if DURUM_DOSYASI.exists():
        with DURUM_DOSYASI.open("r", encoding="utf-8") as f:
            durum = json.load(f)
        if durum.get("tamamlandi"):
            print("Çekim zaten tamamlanmış görünüyor (_durum.json -> tamamlandi=True).")
            return 0
        print(
            f"Kaldığı yerden devam ediliyor: son_sayfa_no={durum.get('son_sayfa_no')}, "
            f"cekilen_kayit={durum.get('toplam_cekilen_kayit')}"
        )
    else:
        durum = {
            "baslangic_utc": datetime.now(timezone.utc).isoformat(),
            "baslangic_data_timestamp": None,
            "bitis_data_timestamp": None,
            "zaman_damgasi_degisti": False,
            "api_surumu": None,
            "api_total_count": None,
            "istenen_alanlar": ISTENEN_ALANLAR,
            "sayfa_boyutu": SAYFA_BOYUTU,
            "son_sayfa_no": 0,
            "next_page_token": None,
            "toplam_cekilen_kayit": 0,
            "onceki_sure_sn": 0.0,
            "toplam_sure_sn": 0.0,
            "tamamlandi": False,
            "hatalar": [],
        }

    hata_gunlugu: list[str] = durum.setdefault("hatalar", [])

    # Başlangıç version / dataTimestamp kontrolü
    baslangic_surum = surum_bilgisi_al(oturum, hata_gunlugu=hata_gunlugu)
    if durum["baslangic_data_timestamp"] is None:
        durum["baslangic_data_timestamp"] = baslangic_surum.get("dataTimestamp")
        durum["api_surumu"] = baslangic_surum.get("apiVersion")
    print(
        f"Başlangıç API sürümü: {baslangic_surum.get('apiVersion')} | "
        f"dataTimestamp: {baslangic_surum.get('dataTimestamp')}"
    )

    baslangic_monotonik = time.monotonic()
    onceki_sure = float(durum.get("onceki_sure_sn", 0.0))
    son_istek_zamani = 0.0

    son_sayfa_no = int(durum.get("son_sayfa_no", 0))
    next_token = durum.get("next_page_token")
    toplam_kayit = int(durum.get("toplam_cekilen_kayit", 0))
    api_total_count = durum.get("api_total_count")

    tahmini_sayfa = (
        math.ceil(api_total_count / SAYFA_BOYUTU) if api_total_count else None
    )
    pbar = tqdm(
        total=tahmini_sayfa,
        initial=son_sayfa_no,
        unit="sayfa",
        desc="ClinicalTrials.gov çekimi",
    )

    try:
        while True:
            # Hız sınırı: istekler arası en az 1.3 sn
            if son_istek_zamani > 0:
                gecen = time.monotonic() - son_istek_zamani
                if gecen < MIN_ISTEK_ARALIGI_SN:
                    time.sleep(MIN_ISTEK_ARALIGI_SN - gecen)

            sayfa_no = son_sayfa_no + 1
            params: dict[str, Any] = {
                "format": "json",
                "pageSize": SAYFA_BOYUTU,
                "fields": ISTENEN_ALANLAR,
            }
            if sayfa_no == 1:
                params["countTotal"] = "true"
            elif next_token:
                params["pageToken"] = next_token

            son_istek_zamani = time.monotonic()
            yanit = guvenli_get(
                oturum, API_STUDIES_URL, params=params, hata_gunlugu=hata_gunlugu
            )
            veri = yanit.json()

            if sayfa_no == 1 and "totalCount" in veri:
                api_total_count = int(veri["totalCount"])
                durum["api_total_count"] = api_total_count
                pbar.total = math.ceil(api_total_count / SAYFA_BOYUTU)
                pbar.refresh()

            calismalar = veri.get("studies", [])
            next_token = veri.get("nextPageToken")

            # Sayfa dosyasını kaydet
            sayfa_yolu = HAM_DIZIN / f"sayfa_{sayfa_no:05d}.jsonl.gz"
            sayfa_jsonl_gz_yaz(sayfa_yolu, calismalar)

            son_sayfa_no = sayfa_no
            toplam_kayit += len(calismalar)

            # Durumu atomik olarak güncelle
            durum["son_sayfa_no"] = son_sayfa_no
            durum["next_page_token"] = next_token
            durum["toplam_cekilen_kayit"] = toplam_kayit
            durum["toplam_sure_sn"] = round(
                onceki_sure + (time.monotonic() - baslangic_monotonik), 2
            )
            atomik_json_yaz(DURUM_DOSYASI, durum)

            pbar.update(1)
            pbar.set_postfix(kayit=f"{toplam_kayit:,}")

            if not next_token:
                break
    except KeyboardInterrupt:
        durum["onceki_sure_sn"] = round(
            onceki_sure + (time.monotonic() - baslangic_monotonik), 2
        )
        atomik_json_yaz(DURUM_DOSYASI, durum)
        print("\n[BİLGİ] Çekim kullanıcı tarafından durduruldu; durum kaydedildi.")
        return 130
    finally:
        pbar.close()

    # Bitiş version / dataTimestamp kontrolü
    bitis_surum = surum_bilgisi_al(oturum, hata_gunlugu=hata_gunlugu)
    bitis_ts = bitis_surum.get("dataTimestamp")
    durum["bitis_data_timestamp"] = bitis_ts
    durum["bitis_utc"] = datetime.now(timezone.utc).isoformat()
    durum["tamamlandi"] = True
    durum["toplam_sure_sn"] = round(
        onceki_sure + (time.monotonic() - baslangic_monotonik), 2
    )
    durum["onceki_sure_sn"] = durum["toplam_sure_sn"]

    if durum["baslangic_data_timestamp"] != bitis_ts:
        durum["zaman_damgasi_degisti"] = True
        uyari = (
            f"UYARI: Çekim sırasında ClinicalTrials.gov verisi güncellendi! "
            f"Başlangıç={durum['baslangic_data_timestamp']}, Bitiş={bitis_ts}"
        )
        print(f"\n[UYARI] {uyari}", file=sys.stderr)
        hata_gunlugu.append(uyari)

    atomik_json_yaz(DURUM_DOSYASI, durum)

    dakika = durum["toplam_sure_sn"] / 60.0
    print("\n" + "=" * 60)
    print("HAM VERİ ÇEKİMİ TAMAMLANDI")
    print("=" * 60)
    print(f"  Toplam sayfa sayısı       : {son_sayfa_no}")
    print(f"  Çekilen kayıt sayısı      : {toplam_kayit:,}")
    print(f"  API totalCount            : {api_total_count:,}")
    print(f"  Fark (çekilen - API)      : {toplam_kayit - (api_total_count or 0):+d}")
    print(f"  Başlangıç dataTimestamp   : {durum['baslangic_data_timestamp']}")
    print(f"  Bitiş dataTimestamp       : {durum['bitis_data_timestamp']}")
    print(f"  Veri güncellendi mi?      : {durum['zaman_damgasi_degisti']}")
    print(f"  Toplam süre               : {durum['toplam_sure_sn']:.1f} sn ({dakika:.2f} dk)")
    print(f"  Kaydedilen hata/uyarı     : {len(hata_gunlugu)}")
    print("=" * 60)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="ClinicalTrials.gov API v2 ham veri çekim betiği."
    )
    parser.add_argument(
        "--deneme",
        action="store_true",
        help="Yalnızca 1 sayfalık deneme isteği atar ve alanları doğrular (diske yazmaz).",
    )
    args = parser.parse_args()

    oturum = requests.Session()
    oturum.headers.update(
        {
            "User-Agent": "donem-projesi-049/1.0 (Academic Big Data Research; ClinicalTrials API v2)"
        }
    )

    if args.deneme:
        return tek_sayfa_deneme(oturum)
    return tam_cekim(oturum)


if __name__ == "__main__":
    raise SystemExit(main())
