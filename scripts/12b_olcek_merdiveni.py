"""
ADIM 12b — Ölçek merdiveni, explain() planları, ölçülmüş iyileştirme ve Spark UI kanıtı.

İş yükü (W): silver_sites (3,57 milyon merkez satırı) ile gold_features (etiketli çalışmalar)
nctId üzerinden birleştirilir; her ülke için tekil çalışma sayısı ve kaybolma oranı hesaplanır.

1. İyileştirme: aynı iş yükü iki ayarla çalıştırılır.
   Temel: AQE kapalı, yayın (broadcast) birleştirme kapalı, 200 shuffle bölümü -> SortMergeJoin.
   İyileştirilmiş: AQE açık, küçük tablo yayınlanır, 16 shuffle bölümü -> BroadcastHashJoin.
   Her biri 1 ısınma + 3 ölçüm; ortanca süre raporlanır. İki planın explain() çıktısı kaydedilir.
2. Ölçek merdiveni: %1 / %10 / %100 örneklemde (nctId numarasına göre, iki tabloda tutarlı)
   iyileştirilmiş Spark iş yükü ile aynı işi yapan pandas çözümü ölçülür.
3. Spark UI kanıtı: olay günlüğü (event log) açılır; uygulamanın REST API'sinden iş ve aşama
   ölçümleri JSON olarak kaydedilir.

Çıktılar: reports/olcumler/12b_*.json, 12b_explain_*.txt, reports/figures/22_olcek_merdiveni.png
"""

from __future__ import annotations

import json
import statistics
import sys
import time
import urllib.request
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import pyarrow.dataset as ds
from pyspark.sql import functions as F

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

from scripts.spark_oturum import delta_yolu, kisa_yol, spark_oturumu_olustur

OLCUM = PROJE_KOKU / "reports" / "olcumler"
GRAFIK = PROJE_KOKU / "reports" / "figures" / "22_olcek_merdiveni.png"
OLAY_GUNLUGU = PROJE_KOKU / "data" / "spark_olaylar"
TEKRAR = 3


def nct_no(kolon: str = "nctId"):
    return F.substring(F.col(kolon), 4, 8).cast("long")


ORNEK_DIZINI = PROJE_KOKU / "data" / "olcek"


def ornekleri_yaz(spark) -> None:
    """%1/%10/%100 örneklemlerini Delta'dan okuyup ayrı parquet klasörlerine yazar (iki araç aynı girdiyi okusun)."""
    sites = spark.read.format("delta").load(delta_yolu("silver_sites")).select("nctId", "country")
    gold = spark.read.format("delta").load(delta_yolu("gold_features")).select("nctId", "etiket").where(F.col("etiket").isNotNull())
    for oran in (1, 10, 100):
        for ad, df in (("sites", sites), ("gold", gold)):
            (df.where(nct_no() % 100 < oran) if oran < 100 else df).coalesce(8).write.mode("overwrite").parquet(
                kisa_yol(ORNEK_DIZINI) + f"/p{oran}_{ad}"
            )


def spark_is_yuku(spark, oran: int):
    """W iş yükünün DataFrame'i; oran yüzde (1, 10, 100)."""
    sites = spark.read.parquet(kisa_yol(ORNEK_DIZINI) + f"/p{oran}_sites")
    gold = spark.read.parquet(kisa_yol(ORNEK_DIZINI) + f"/p{oran}_gold")
    return (
        sites.join(gold, "nctId")
        .groupBy("country")
        .agg(F.countDistinct("nctId").alias("calisma"), F.avg("etiket").alias("kayboldu_orani"))
    )


def ayarla(spark, iyilestirilmis: bool) -> None:
    spark.conf.set("spark.sql.adaptive.enabled", str(iyilestirilmis).lower())
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "52428800" if iyilestirilmis else "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "16" if iyilestirilmis else "200")


def sure_olc(fonk) -> dict:
    fonk()  # ısınma
    sureler = []
    for _ in range(TEKRAR):
        t0 = time.perf_counter()
        fonk()
        sureler.append(round(time.perf_counter() - t0, 3))
    return {"sureler_sn": sureler, "ortanca_sn": statistics.median(sureler)}


def pandas_is_yuku(oran: int) -> pd.DataFrame:
    """Aynı iş yükü tek makinede pandas ile, Spark'la aynı örneklem dosyalarından."""
    sites = ds.dataset(str(ORNEK_DIZINI / f"p{oran}_sites"), format="parquet").to_table().to_pandas()
    gold = ds.dataset(str(ORNEK_DIZINI / f"p{oran}_gold"), format="parquet").to_table().to_pandas()
    m = sites.merge(gold, on="nctId")
    return m.groupby("country", dropna=False).agg(calisma=("nctId", "nunique"), kayboldu_orani=("etiket", "mean"))


def temizle(metin: str) -> str:
    """Paylaşılan ölçüm dosyalarından makine adını, kullanıcı adını ve yerel yolları çıkarır."""
    import re
    import socket
    from urllib.parse import quote

    yollar = {str(PROJE_KOKU), kisa_yol(PROJE_KOKU), Path(kisa_yol(PROJE_KOKU)).as_posix(), PROJE_KOKU.as_posix(), quote(PROJE_KOKU.as_posix())}
    for y in sorted(yollar, key=len, reverse=True):
        metin = metin.replace(y, "<proje>").replace(y.replace("\\", "\\\\"), "<proje>")
    metin = re.sub(r"(?i)C:[\\/]+Users[\\/]+[^\\/\"'\s]+", "<kullanici>", metin)
    return metin.replace(socket.gethostname(), "localhost")


def rest_kaydet(spark) -> dict:
    """Spark UI'nin REST API'sinden iş/aşama ölçümlerini kaydeder."""
    taban = spark.sparkContext.uiWebUrl.rstrip("/") + "/api/v1/applications"
    uyg = spark.sparkContext.applicationId
    kayit = {}
    for uc in ("jobs", "stages", "executors"):  # "environment" kişisel yol ve kullanıcı bilgisi içerdiği için alınmaz
        with urllib.request.urlopen(f"{taban}/{uyg}/{uc}", timeout=30) as yanit:
            kayit[uc] = json.loads(yanit.read().decode("utf-8"))
    (OLCUM / "12b_spark_ui_rest.json").write_text(temizle(json.dumps(kayit, ensure_ascii=False, indent=1)), encoding="utf-8")
    asamalar = kayit["stages"]
    return {
        "spark_ui_adresi": temizle(spark.sparkContext.uiWebUrl),
        "uygulama_id": uyg,
        "is_sayisi": len(kayit["jobs"]),
        "asama_sayisi": len(asamalar),
        "toplam_shuffle_okuma_mb": round(sum(a.get("shuffleReadBytes", 0) for a in asamalar) / 1e6, 1),
        "toplam_girdi_mb": round(sum(a.get("inputBytes", 0) for a in asamalar) / 1e6, 1),
    }


def main() -> int:
    OLCUM.mkdir(parents=True, exist_ok=True)
    OLAY_GUNLUGU.mkdir(parents=True, exist_ok=True)
    spark = spark_oturumu_olustur(
        uygulama_adi="Adim12b_OlcekMerdiveni",
        driver_memory="8g",
        ek_ayarlar={"spark.eventLog.enabled": "true", "spark.eventLog.dir": "file:///" + kisa_yol(OLAY_GUNLUGU).replace("\\", "/")},
    )
    ORNEK_DIZINI.mkdir(parents=True, exist_ok=True)
    ornekleri_yaz(spark)
    sonuc: dict = {"is_yuku": "silver_sites ⨝ gold_features -> ülke başına tekil çalışma ve kaybolma oranı", "tekrar": TEKRAR}

    # 1) Temel ve iyileştirilmiş plan
    print("1) Temel ve iyileştirilmiş plan ölçülüyor (%100)...", flush=True)
    for ad, iyi in (("temel", False), ("iyilestirilmis", True)):
        ayarla(spark, iyi)
        df = spark_is_yuku(spark, 100)
        plan = df._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
        (OLCUM / f"12b_explain_{ad}.txt").write_text(temizle(plan), encoding="utf-8")
        olcum = sure_olc(lambda: spark_is_yuku(spark, 100).collect())
        olcum["birlestirme"] = "BroadcastHashJoin" if "BroadcastHashJoin" in plan else "SortMergeJoin"
        sonuc[ad] = olcum
        print(f"  {ad:<15} {olcum['birlestirme']:<18} ortanca={olcum['ortanca_sn']} sn {olcum['sureler_sn']}", flush=True)
    sonuc["hizlanma_kat"] = round(sonuc["temel"]["ortanca_sn"] / sonuc["iyilestirilmis"]["ortanca_sn"], 2)

    # 2) Ölçek merdiveni (iyileştirilmiş ayar) + pandas kıyası
    print("2) Ölçek merdiveni %1 / %10 / %100 ...", flush=True)
    ayarla(spark, True)
    merdiven = []
    for oran in (1, 10, 100):
        n_satir = spark.read.parquet(kisa_yol(ORNEK_DIZINI) + f"/p{oran}_sites").count()
        sp = sure_olc(lambda: spark_is_yuku(spark, oran).collect())
        pdz = sure_olc(lambda: pandas_is_yuku(oran))
        sp_sonuc = spark_is_yuku(spark, oran).toPandas().fillna({"country": "<boş>"}).set_index("country").sort_index()
        pd_sonuc = pandas_is_yuku(oran).rename(index=lambda u: "<boş>" if pd.isna(u) else u).sort_index()
        ayni = bool(
            sp_sonuc.index.equals(pd_sonuc.index)
            and (sp_sonuc["calisma"].astype(int) == pd_sonuc["calisma"].astype(int)).all()
            and ((sp_sonuc["kayboldu_orani"] - pd_sonuc["kayboldu_orani"]).abs().max() < 1e-9)
        )
        kayit = {"oran_yuzde": oran, "merkez_satiri": n_satir, "spark": sp, "pandas": pdz, "sonuclar_ayni": ayni}
        merdiven.append(kayit)
        print(f"  %{oran:<3} satır={n_satir:>9,} Spark={sp['ortanca_sn']:>7} sn  pandas={pdz['ortanca_sn']:>7} sn  aynı sonuç={ayni}", flush=True)
    sonuc["olcek_merdiveni"] = merdiven

    # 3) Spark UI kanıtı
    sonuc["spark_ui"] = rest_kaydet(spark)
    sonuc["olay_gunlugu_dizini"] = "data/spark_olaylar"
    print("3) Spark UI REST:", json.dumps(sonuc["spark_ui"], ensure_ascii=False), flush=True)

    # Grafik
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    x = [m["merkez_satiri"] for m in merdiven]
    ax1.plot(x, [m["spark"]["ortanca_sn"] for m in merdiven], "o-", color="#1f4e79", label="Spark (iyileştirilmiş)")
    ax1.plot(x, [m["pandas"]["ortanca_sn"] for m in merdiven], "s-", color="#c0392b", label="pandas (tek makine)")
    ax1.set_xscale("log")
    ax1.set_yscale("log")
    for m in merdiven:
        ax1.annotate(f"%{m['oran_yuzde']}", (m["merkez_satiri"], m["spark"]["ortanca_sn"]), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=9)
    ax1.set_xlabel("Merkez satırı (log)")
    ax1.set_ylabel("Ortanca süre, sn (log)")
    ax1.set_title("Ölçek merdiveni: %1 / %10 / %100")
    ax1.legend()
    ax1.grid(alpha=0.3)
    ad = ["Temel\n(SortMergeJoin, AQE kapalı,\n200 bölüm)", "İyileştirilmiş\n(BroadcastHashJoin, AQE açık,\n16 bölüm)"]
    deg = [sonuc["temel"]["ortanca_sn"], sonuc["iyilestirilmis"]["ortanca_sn"]]
    ax2.bar(ad, deg, color=["#7f8c8d", "#1f4e79"], width=0.55)
    for i, v in enumerate(deg):
        ax2.text(i, v, f"{v:.2f} sn", ha="center", va="bottom", fontsize=10, fontweight="bold")
    ax2.set_ylabel("Ortanca süre, sn")
    ax2.set_title(f"Ölçülmüş iyileştirme (%100 veri): {sonuc['hizlanma_kat']}× hızlanma")
    ax2.grid(axis="y", alpha=0.3)
    for a in (ax1, ax2):
        a.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(GRAFIK, dpi=150)

    (OLCUM / "12b_olcek_merdiveni.json").write_text(json.dumps(sonuc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Tamamlandı -> {OLCUM / '12b_olcek_merdiveni.json'}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
