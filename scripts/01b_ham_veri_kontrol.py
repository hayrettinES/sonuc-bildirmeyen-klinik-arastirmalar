"""
ADIM 1b — Ham veri kalite ve keşif kontrolü.
Spark kullanmaz; data/raw/sayfa_*.jsonl.gz dosyalarını akış (streaming) hâlinde okuyarak
sayım, doluluk oranları, dağılımlar, WITHDRAWN sızıntı analizi, Türkiye lokasyon yazımları
ve örnek protocolSection anahtar ağacını raporlar.
"""

from __future__ import annotations

import gzip
import json
import random
from collections import Counter
from pathlib import Path
from typing import Any

from tqdm import tqdm

PROJE_KOKU = Path(__file__).resolve().parent.parent
HAM_DIZIN = PROJE_KOKU / "data" / "raw"
DURUM_DOSYASI = HAM_DIZIN / "_durum.json"
OZET_DOSYASI = HAM_DIZIN / "_kontrol_ozeti.json"

# Kontrol edilecek alanlar: (rapor_adi, yol_tuple)
# protocolSection altındaki alanlar açıkça protocolSection ile başlar
DOLULUK_ALANLARI: list[tuple[str, tuple[str, ...]]] = [
    ("hasResults", ("hasResults",)),
    ("statusModule.overallStatus", ("protocolSection", "statusModule", "overallStatus")),
    ("statusModule.whyStopped", ("protocolSection", "statusModule", "whyStopped")),
    ("statusModule.studyFirstSubmitDate", ("protocolSection", "statusModule", "studyFirstSubmitDate")),
    (
        "statusModule.primaryCompletionDateStruct.date",
        ("protocolSection", "statusModule", "primaryCompletionDateStruct", "date"),
    ),
    (
        "statusModule.primaryCompletionDateStruct.type",
        ("protocolSection", "statusModule", "primaryCompletionDateStruct", "type"),
    ),
    ("designModule.studyType", ("protocolSection", "designModule", "studyType")),
    ("designModule.phases", ("protocolSection", "designModule", "phases")),
    ("designModule.designInfo.allocation", ("protocolSection", "designModule", "designInfo", "allocation")),
    (
        "designModule.designInfo.maskingInfo.masking",
        ("protocolSection", "designModule", "designInfo", "maskingInfo", "masking"),
    ),
    ("designModule.enrollmentInfo.count", ("protocolSection", "designModule", "enrollmentInfo", "count")),
    ("designModule.enrollmentInfo.type", ("protocolSection", "designModule", "enrollmentInfo", "type")),
    (
        "sponsorCollaboratorsModule.leadSponsor.class",
        ("protocolSection", "sponsorCollaboratorsModule", "leadSponsor", "class"),
    ),
    ("conditionsModule.conditions", ("protocolSection", "conditionsModule", "conditions")),
    ("armsInterventionsModule.interventions", ("protocolSection", "armsInterventionsModule", "interventions")),
    ("contactsLocationsModule.locations", ("protocolSection", "contactsLocationsModule", "locations")),
    ("descriptionModule.briefSummary", ("protocolSection", "descriptionModule", "briefSummary")),
    ("eligibilityModule.eligibilityCriteria", ("protocolSection", "eligibilityModule", "eligibilityCriteria")),
    ("oversightModule.isFdaRegulatedDrug", ("protocolSection", "oversightModule", "isFdaRegulatedDrug")),
    (
        "derivedSection.conditionBrowseModule.meshes",
        ("derivedSection", "conditionBrowseModule", "meshes"),
    ),
]


def ic_ice_al(sozluk: dict[str, Any], yol: tuple[str, ...]) -> Any:
    """Sözlük içinde verilen anahtar yolunu güvenli biçimde okur."""
    mevcut: Any = sozluk
    for anahtar in yol:
        if not isinstance(mevcut, dict):
            return None
        mevcut = mevcut.get(anahtar)
        if mevcut is None:
            return None
    return mevcut


def dolu_mu(deger: Any) -> bool:
    """Bir alan değerinin dolu (anlamlı) olup olmadığını döndürür."""
    if deger is None:
        return False
    if isinstance(deger, bool):
        return True
    if isinstance(deger, (int, float)):
        return True
    if isinstance(deger, str):
        return deger.strip() != ""
    if isinstance(deger, (list, dict)):
        return len(deger) > 0
    return True


def turkiye_yazimi_mi(ulke: str) -> bool:
    """Ülke adında 'Turk' veya 'Türk' geçip geçmediğini büyük/küçük harf duyarsız kontrol eder."""
    norm = (
        ulke.replace("İ", "i")
        .replace("I", "i")
        .replace("Ü", "ü")
        .lower()
    )
    return ("turk" in norm) or ("türk" in norm)


def anahtar_agaci_olustur(nesne: Any, maks_seviye: int = 3, seviye: int = 1) -> Any:
    """
    Yalnızca anahtarları (değerleri değil) en fazla maks_seviye derinlikte
    sözlük/liste yapısı olarak çıkarır.
    """
    if seviye > maks_seviye:
        return "..."
    if isinstance(nesne, dict):
        return {
            k: anahtar_agaci_olustur(v, maks_seviye=maks_seviye, seviye=seviye + 1)
            if isinstance(v, (dict, list))
            else None
            for k, v in nesne.items()
        }
    if isinstance(nesne, list):
        if not nesne:
            return []
        ilk = nesne[0]
        if isinstance(ilk, dict):
            # Liste içindeki tüm öğelerin birleşik anahtarlarını topla
            birlesik: dict[str, Any] = {}
            for oge in nesne:
                if isinstance(oge, dict):
                    for k, v in oge.items():
                        if k not in birlesik:
                            birlesik[k] = (
                                anahtar_agaci_olustur(v, maks_seviye=maks_seviye, seviye=seviye + 1)
                                if isinstance(v, (dict, list))
                                else None
                            )
            return [birlesik]
        return ["<skaler>"]
    return None


def agaci_yazdir_satirlar(agac: Any, girinti: int = 0) -> list[str]:
    """Anahtar ağacını okunabilir girintili metin satırlarına dönüştürür."""
    satirlar: list[str] = []
    onek = "  " * girinti
    if isinstance(agac, dict):
        for k, v in agac.items():
            if v is None:
                satirlar.append(f"{onek}- {k}")
            elif v == "...":
                satirlar.append(f"{onek}- {k} (alt alanlar > 3. seviye)")
            elif isinstance(v, list):
                if v and isinstance(v[0], dict):
                    satirlar.append(f"{onek}- {k}[]")
                    satirlar.extend(agaci_yazdir_satirlar(v[0], girinti + 1))
                else:
                    satirlar.append(f"{onek}- {k}[]")
            elif isinstance(v, dict):
                satirlar.append(f"{onek}- {k}")
                satirlar.extend(agaci_yazdir_satirlar(v, girinti + 1))
    return satirlar


def main() -> int:
    sayfa_dosyalari = sorted(HAM_DIZIN.glob("sayfa_*.jsonl.gz"))
    if not sayfa_dosyalari:
        print(f"[HATA] {HAM_DIZIN} içinde sayfa_*.jsonl.gz bulunamadı.")
        return 1

    durum_bilgisi: dict[str, Any] = {}
    if DURUM_DOSYASI.exists():
        with DURUM_DOSYASI.open("r", encoding="utf-8") as f:
            durum_bilgisi = json.load(f)

    # b) data/raw toplam disk boyutu
    raw_toplam_bayt = sum(p.stat().st_size for p in HAM_DIZIN.rglob("*") if p.is_file())
    sayfa_toplam_bayt = sum(p.stat().st_size for p in sayfa_dosyalari)

    toplam_kayit = 0
    nct_sayac: Counter[str] = Counter()
    doluluk_sayac: Counter[str] = Counter()

    # Dağılım sayaçları
    dagilim_status: Counter[str] = Counter()
    dagilim_study_type: Counter[str] = Counter()
    dagilim_has_results: Counter[str] = Counter()
    dagilim_sponsor_class: Counter[str] = Counter()
    dagilim_enroll_type: Counter[str] = Counter()

    # WITHDRAWN sızıntı kontrolü
    withdrawn_toplam = 0
    withdrawn_enroll_type: Counter[str] = Counter()
    withdrawn_enroll_bucket: Counter[str] = Counter()
    withdrawn_type_ve_sifir: Counter[tuple[str, str]] = Counter()

    # Türkiye lokasyon yazımları
    tr_yazim_lokasyon_sayaci: Counter[str] = Counter()
    tr_yazim_tekil_nct: dict[str, set[str]] = {}
    tr_tum_tekil_nct: set[str] = set()

    # Rastgele 1 kayıt (rezervuar örneklemesi, sabit tohum 42)
    rng = random.Random(42)
    ornek_nct_id: str | None = None
    ornek_protocol_section: dict[str, Any] | None = None

    for dosya in tqdm(sayfa_dosyalari, desc="Ham veri kontrolü", unit="sayfa"):
        with gzip.open(dosya, "rt", encoding="utf-8") as f:
            for satir in f:
                satir = satir.strip()
                if not satir:
                    continue
                kayit = json.loads(satir)
                toplam_kayit += 1

                # Rezervuar örneklemesi (k=1)
                if rng.randrange(toplam_kayit) == 0:
                    ornek_nct_id = ic_ice_al(
                        kayit, ("protocolSection", "identificationModule", "nctId")
                    )
                    ornek_protocol_section = kayit.get("protocolSection", {})

                nct_id = ic_ice_al(
                    kayit, ("protocolSection", "identificationModule", "nctId")
                )
                if nct_id:
                    nct_sayac[nct_id] += 1

                # c) Alan doluluk oranları
                for alan_adi, yol in DOLULUK_ALANLARI:
                    if dolu_mu(ic_ice_al(kayit, yol)):
                        doluluk_sayac[alan_adi] += 1

                # d) Dağılımlar
                overall_status = ic_ice_al(
                    kayit, ("protocolSection", "statusModule", "overallStatus")
                )
                study_type = ic_ice_al(
                    kayit, ("protocolSection", "designModule", "studyType")
                )
                has_results = kayit.get("hasResults")
                sponsor_class = ic_ice_al(
                    kayit,
                    ("protocolSection", "sponsorCollaboratorsModule", "leadSponsor", "class"),
                )
                enroll_count = ic_ice_al(
                    kayit, ("protocolSection", "designModule", "enrollmentInfo", "count")
                )
                enroll_type = ic_ice_al(
                    kayit, ("protocolSection", "designModule", "enrollmentInfo", "type")
                )

                dagilim_status[str(overall_status) if overall_status is not None else "<EKSİK>"] += 1
                dagilim_study_type[str(study_type) if study_type is not None else "<EKSİK>"] += 1
                dagilim_has_results[str(has_results) if has_results is not None else "<EKSİK>"] += 1
                dagilim_sponsor_class[
                    str(sponsor_class) if sponsor_class is not None else "<EKSİK>"
                ] += 1
                dagilim_enroll_type[str(enroll_type) if enroll_type is not None else "<EKSİK>"] += 1

                # e) WITHDRAWN sızıntı analizi
                if overall_status == "WITHDRAWN":
                    withdrawn_toplam += 1
                    et_str = str(enroll_type) if enroll_type is not None else "<EKSİK>"
                    withdrawn_enroll_type[et_str] += 1

                    if enroll_count is None:
                        kova = "<EKSİK>"
                    elif enroll_count == 0:
                        kova = "0"
                    elif enroll_count <= 10:
                        kova = "1-10"
                    elif enroll_count <= 100:
                        kova = "11-100"
                    else:
                        kova = ">100"
                    withdrawn_enroll_bucket[kova] += 1

                    sifir_durumu = (
                        "count==0"
                        if enroll_count == 0
                        else ("count>0" if isinstance(enroll_count, (int, float)) and enroll_count > 0 else "count=EKSİK")
                    )
                    withdrawn_type_ve_sifir[(et_str, sifir_durumu)] += 1

                # f) Türkiye lokasyon yazımları
                lokasyonlar = ic_ice_al(
                    kayit, ("protocolSection", "contactsLocationsModule", "locations")
                )
                if isinstance(lokasyonlar, list):
                    for lok in lokasyonlar:
                        if not isinstance(lok, dict):
                            continue
                        ulke = lok.get("country")
                        if isinstance(ulke, str) and turkiye_yazimi_mi(ulke):
                            tr_yazim_lokasyon_sayaci[ulke] += 1
                            if nct_id:
                                tr_yazim_tekil_nct.setdefault(ulke, set()).add(nct_id)
                                tr_tum_tekil_nct.add(nct_id)

    tekil_nct_sayisi = len(nct_sayac)
    tekrarli_nct_sayisi = sum(1 for _, c in nct_sayac.items() if c > 1)
    tekrarli_fazla_satir = toplam_kayit - tekil_nct_sayisi
    api_total_count = durum_bilgisi.get("api_total_count")
    api_fark = (
        toplam_kayit - int(api_total_count) if api_total_count is not None else None
    )

    # g) Örnek protocolSection anahtar ağacı (en fazla 3 seviye)
    ornek_agac = anahtar_agaci_olustur(ornek_protocol_section or {}, maks_seviye=3)
    ornek_agac_satirlari = agaci_yazdir_satirlar(ornek_agac)

    # Özet JSON çıktısı
    ozet = {
        "sayfa_dosya_sayisi": len(sayfa_dosyalari),
        "toplam_kayit": toplam_kayit,
        "tekil_nct_sayisi": tekil_nct_sayisi,
        "tekrarli_nct_sayisi": tekrarli_nct_sayisi,
        "tekrarli_fazla_satir": tekrarli_fazla_satir,
        "api_total_count": api_total_count,
        "api_fark": api_fark,
        "raw_toplam_bayt": raw_toplam_bayt,
        "raw_toplam_mb": round(raw_toplam_bayt / (1024**2), 2),
        "raw_toplam_gb": round(raw_toplam_bayt / (1024**3), 3),
        "sayfa_toplam_mb": round(sayfa_toplam_bayt / (1024**2), 2),
        "doluluk": {
            alan: {
                "dolu": doluluk_sayac[alan],
                "oran_yuzde": round(100.0 * doluluk_sayac[alan] / toplam_kayit, 2),
            }
            for alan, _ in DOLULUK_ALANLARI
        },
        "dagilimlar": {
            "overallStatus": dict(dagilim_status.most_common()),
            "studyType": dict(dagilim_study_type.most_common()),
            "hasResults": dict(dagilim_has_results.most_common()),
            "leadSponsor.class": dict(dagilim_sponsor_class.most_common()),
            "enrollmentInfo.type": dict(dagilim_enroll_type.most_common()),
        },
        "withdrawn_analizi": {
            "toplam": withdrawn_toplam,
            "enrollment_type": dict(withdrawn_enroll_type.most_common()),
            "enrollment_count_kova": dict(withdrawn_enroll_bucket.most_common()),
            "type_ve_sifir": {
                f"{k[0]} | {k[1]}": v for k, v in withdrawn_type_ve_sifir.most_common()
            },
        },
        "turkiye_lokasyon": {
            "yazimlar": {
                ulke: {
                    "lokasyon_sayisi": lok_sayi,
                    "tekil_calisma_sayisi": len(tr_yazim_tekil_nct.get(ulke, set())),
                }
                for ulke, lok_sayi in tr_yazim_lokasyon_sayaci.most_common()
            },
            "toplam_tekil_calisma_sayisi": len(tr_tum_tekil_nct),
        },
        "ornek_kayit": {
            "nctId": ornek_nct_id,
            "protocolSection_anahtar_agaci_satirlar": ornek_agac_satirlari,
        },
    }

    with OZET_DOSYASI.open("w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=2)

    # Konsola okunaklı rapor yazdır
    print("\n" + "=" * 70)
    print("ADIM 1b — HAM VERİ KONTROL RAPORU")
    print("=" * 70)
    print(f"a) Sayfa dosyası sayısı      : {len(sayfa_dosyalari)}")
    print(f"   Toplam kayıt sayısı       : {toplam_kayit:,}")
    print(f"   Tekil nctId sayısı        : {tekil_nct_sayisi:,}")
    print(f"   Tekrarlı nctId sayısı     : {tekrarli_nct_sayisi:,} (fazla satır: {tekrarli_fazla_satir:,})")
    print(f"   API totalCount            : {api_total_count:,}" if api_total_count else "   API totalCount: Bilinmiyor")
    print(f"   Fark (çekilen - API)      : {api_fark:+d}" if api_fark is not None else "   Fark: Bilinmiyor")

    print(
        f"\nb) data/raw toplam boyutu    : {ozet['raw_toplam_mb']:.2f} MB "
        f"({ozet['raw_toplam_gb']:.3f} GB)"
    )

    print("\nc) Alan Doluluk Oranları:")
    for alan, _ in DOLULUK_ALANLARI:
        d = ozet["doluluk"][alan]
        print(f"   {alan:<48} : {d['dolu']:>8,} ({d['oran_yuzde']:6.2f}%)")

    print("\nd) Dağılımlar:")
    for baslik, sozluk in ozet["dagilimlar"].items():
        print(f"   -- {baslik} --")
        for k, v in sozluk.items():
            print(f"      {k:<32} : {v:>8,} ({100.0 * v / toplam_kayit:6.2f}%)")

    print(f"\ne) WITHDRAWN Çalışmalarda enrollmentInfo Analizi (N={withdrawn_toplam:,}):")
    if withdrawn_toplam > 0:
        print("   -- enrollmentInfo.type --")
        for k, v in withdrawn_enroll_type.most_common():
            print(f"      {k:<20} : {v:>8,} ({100.0 * v / withdrawn_toplam:6.2f}%)")
        print("   -- enrollmentInfo.count (kovalar) --")
        for k, v in withdrawn_enroll_bucket.most_common():
            print(f"      {k:<20} : {v:>8,} ({100.0 * v / withdrawn_toplam:6.2f}%)")
        print("   -- type × (count==0) çapraz dağılım --")
        for (t, c), v in withdrawn_type_ve_sifir.most_common():
            print(f"      {t:<12} | {c:<12} : {v:>8,} ({100.0 * v / withdrawn_toplam:6.2f}%)")

    print("\nf) Türkiye Lokasyon Yazımları ('Turk' veya 'Türk' geçenler):")
    for ulke, bilgi in ozet["turkiye_lokasyon"]["yazimlar"].items():
        print(
            f"   '{ulke}': {bilgi['lokasyon_sayisi']:,} lokasyon, "
            f"{bilgi['tekil_calisma_sayisi']:,} tekil çalışma"
        )
    print(
        f"   En az bir lokasyonu Türkiye olan toplam tekil çalışma: "
        f"{len(tr_tum_tekil_nct):,}"
    )

    print(f"\ng) Rastgele 1 Kaydın protocolSection Anahtar Ağacı (nctId={ornek_nct_id}, maks 3 seviye):")
    for s in ornek_agac_satirlari:
        print(f"   {s}")

    print("\nÖzet JSON kaydedildi:", OZET_DOSYASI)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
