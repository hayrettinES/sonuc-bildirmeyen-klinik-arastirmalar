"""
ADIM 12d — Erişim kanıtı (SHA-256) ve açık türetilmiş veri seti (DCAT / schema.org metaverisi).

1. data/raw altındaki 614 ham sayfa dosyasının boyutu ve SHA-256 özeti hesaplanır.
   Ham veri pakete konmaz; özet listesi pakette kalır, böylece yeniden indirilen veri doğrulanabilir.
2. Açık türetilmiş veri: etiketli evrenden (213.739 çalışma) kayıt yılı × bölge × sponsor sınıfı ×
   faz grubu düzeyinde toplulaştırılmış sayımlar. Hiçbir kişi, kurum ya da tekil çalışma adı içermez.
   Küçük hücreler (n < 5) gizlilik ve kararlılık için birleştirilmez, yalnız işaretlenir.
3. DCAT (JSON-LD) ve schema.org Dataset metaverisi yazılır.

Çıktılar: reports/olcumler/12d_sha256.csv, 12d_erisim_kaniti.json,
acik_veri/kaybolan_calismalar_ozet.csv, acik_veri/dcat.jsonld, acik_veri/schema_org.json
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
import time
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, spark_oturumu_olustur

HAM = PROJE_KOKU / "data" / "raw"
OLCUM = PROJE_KOKU / "reports" / "olcumler"
ACIK = PROJE_KOKU / "acik_veri"
REPO = "https://github.com/hayrettinES/sonuc-bildirmeyen-klinik-arastirmalar"


def sha256(yol: Path) -> str:
    h = hashlib.sha256()
    with yol.open("rb") as f:
        for parca in iter(lambda: f.read(1 << 20), b""):
            h.update(parca)
    return h.hexdigest()


def erisim_kaniti() -> dict:
    t0 = time.monotonic()
    dosyalar = sorted(HAM.glob("sayfa_*.jsonl.gz"))
    satirlar = []
    toplam = hashlib.sha256()
    for d in dosyalar:
        ozet = sha256(d)
        toplam.update(ozet.encode())
        satirlar.append({"dosya": d.name, "bayt": d.stat().st_size, "sha256": ozet})
    with (OLCUM / "12d_sha256.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["dosya", "bayt", "sha256"])
        w.writeheader()
        w.writerows(satirlar)
    kontrol = json.loads((HAM / "_kontrol_ozeti.json").read_text(encoding="utf-8"))
    return {
        "dosya_sayisi": len(dosyalar),
        "toplam_bayt": sum(s["bayt"] for s in satirlar),
        "toplam_gb": round(sum(s["bayt"] for s in satirlar) / 1e9, 3),
        "kayit_sayisi": kontrol["toplam_kayit"],
        "tekil_nct": kontrol["tekil_nct_sayisi"],
        "api_toplam_ile_fark": kontrol["api_fark"],
        "ozetlerin_ozeti_sha256": toplam.hexdigest(),
        "sure_sn": round(time.monotonic() - t0, 2),
    }


def acik_veri() -> dict:
    spark = spark_oturumu_olustur(uygulama_adi="Adim12d_AcikVeri", driver_memory="4g")
    gold = spark.read.format("delta").load(delta_yolu("gold_features")).where(F.col("etiket").isNotNull())
    df = (
        gold.withColumn(
            "bolge",
            F.when(F.col("has_tr_site"), "Türkiye merkezli").when(F.col("has_us_site"), "ABD merkezli").otherwise("Diğer"),
        )
        .withColumn(
            "faz_grubu",
            F.when((F.col("faz_3") == 1) | (F.col("faz_4") == 1), "Faz 3-4")
            .when((F.col("faz_2") == 1), "Faz 2")
            .when((F.col("faz_1") == 1) | (F.col("faz_erken1") == 1), "Faz 1")
            .otherwise("Faz yok"),
        )
        .groupBy("kayit_yili", "bolge", "lead_sponsor_class", "faz_grubu")
        .agg(
            F.count("*").alias("calisma_sayisi"),
            F.sum((F.col("etiket_uclu") == 0).cast("int")).alias("sonuc_bildirilen"),
            F.sum((F.col("etiket_uclu") == 1).cast("int")).alias("erken_sonlanan"),
            F.sum((F.col("etiket_uclu") == 2).cast("int")).alias("sonucsuz_tamamlanan"),
        )
        .withColumn("kayboldu_orani", F.round((F.col("erken_sonlanan") + F.col("sonucsuz_tamamlanan")) / F.col("calisma_sayisi"), 4))
        .withColumn("kucuk_hucre", F.col("calisma_sayisi") < 5)
        .orderBy("kayit_yili", "bolge", "lead_sponsor_class", "faz_grubu")
        .toPandas()
    )
    spark.stop()
    ACIK.mkdir(exist_ok=True)
    yol = ACIK / "kaybolan_calismalar_ozet.csv"
    df.rename(columns={"lead_sponsor_class": "sponsor_sinifi"}).to_csv(yol, index=False, encoding="utf-8")
    return {"satir": len(df), "toplam_calisma": int(df["calisma_sayisi"].sum()), "dosya": "acik_veri/kaybolan_calismalar_ozet.csv", "bayt": yol.stat().st_size}


def metaveri(ozet: dict) -> None:
    bugun = date.today().isoformat()
    ortak = {
        "baslik": "Sonuç bildirmeyen klinik araştırmalar: yıl, bölge, sponsor sınıfı ve faza göre özet (2008–2023)",
        "aciklama": (
            "ClinicalTrials.gov'daki olgunlaşmış girişimsel çalışmaların (213.739) sonuç bildirme durumunun "
            "kayıt yılı, bölge (Türkiye/ABD/diğer), sponsor sınıfı ve faz grubuna göre sayımları. "
            "Kişi, kurum ya da tekil çalışma bilgisi içermez."
        ),
    }
    dcat = {
        "@context": {"dcat": "http://www.w3.org/ns/dcat#", "dct": "http://purl.org/dc/terms/", "xsd": "http://www.w3.org/2001/XMLSchema#"},
        "@type": "dcat:Dataset",
        "dct:title": ortak["baslik"],
        "dct:description": ortak["aciklama"],
        "dct:creator": "Hayrettin Efe Akpolat",
        "dct:issued": {"@value": bugun, "@type": "xsd:date"},
        "dct:language": "tr",
        "dct:license": "https://creativecommons.org/licenses/by/4.0/",
        "dct:source": "https://clinicaltrials.gov/data-api/api (anlık görüntü 2026-11-27)",
        "dct:temporal": "2008/2023",
        "dct:spatial": ["Türkiye", "Amerika Birleşik Devletleri", "Dünya"],
        "dcat:keyword": ["klinik araştırma", "sonuç bildirme", "şeffaflık", "SKA 3.b", "Türkiye"],
        "dcat:landingPage": REPO,
        "dcat:distribution": [{
            "@type": "dcat:Distribution",
            "dct:title": "CSV dağıtımı",
            "dcat:downloadURL": f"{REPO}/raw/main/acik_veri/kaybolan_calismalar_ozet.csv",
            "dcat:mediaType": "text/csv",
            "dcat:byteSize": {"@value": ozet["bayt"], "@type": "xsd:decimal"},
        }],
    }
    schema = {
        "@context": "https://schema.org/",
        "@type": "Dataset",
        "name": ortak["baslik"],
        "description": ortak["aciklama"],
        "creator": {"@type": "Person", "name": "Hayrettin Efe Akpolat"},
        "datePublished": bugun,
        "inLanguage": "tr",
        "license": "https://creativecommons.org/licenses/by/4.0/",
        "isBasedOn": "https://clinicaltrials.gov/",
        "temporalCoverage": "2008/2023",
        "keywords": dcat["dcat:keyword"],
        "variableMeasured": ["kayit_yili", "bolge", "sponsor_sinifi", "faz_grubu", "calisma_sayisi", "sonuc_bildirilen",
                             "erken_sonlanan", "sonucsuz_tamamlanan", "kayboldu_orani", "kucuk_hucre"],
        "distribution": {"@type": "DataDownload", "encodingFormat": "text/csv",
                         "contentUrl": f"{REPO}/raw/main/acik_veri/kaybolan_calismalar_ozet.csv"},
    }
    (ACIK / "dcat.jsonld").write_text(json.dumps(dcat, ensure_ascii=False, indent=2), encoding="utf-8")
    (ACIK / "schema_org.json").write_text(json.dumps(schema, ensure_ascii=False, indent=2), encoding="utf-8")


def main() -> int:
    OLCUM.mkdir(parents=True, exist_ok=True)
    print("1) SHA-256 özetleri hesaplanıyor...", flush=True)
    erisim = erisim_kaniti()
    print(json.dumps(erisim, ensure_ascii=False), flush=True)
    print("2) Açık türetilmiş veri seti üretiliyor...", flush=True)
    acik = acik_veri()
    print(json.dumps(acik, ensure_ascii=False), flush=True)
    metaveri(acik)
    (OLCUM / "12d_erisim_kaniti.json").write_text(json.dumps({"erisim": erisim, "acik_veri": acik}, ensure_ascii=False, indent=2), encoding="utf-8")
    print("Tamamlandı.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
