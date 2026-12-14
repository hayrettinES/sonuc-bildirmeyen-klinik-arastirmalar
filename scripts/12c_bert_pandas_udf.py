"""
ADIM 12c — PubMedBERT çıkarımının Spark üzerinde pandas_udf ile dağıtılması.

Tasarım: Adım 9c'de ince ayarlanan model (models/pubmedbert_kayip) ayrı bir süreçte, GPU'da bir
kez yüklenip küçük bir HTTP çıkarım sunucusu olarak çalışır. Spark tarafında Iterator[pd.Series]
tipinde bir pandas_udf, her Arrow toplu işini (batch) bu sunucuya gönderip olasılıkları alır.

Neden ayrı süreç? Bu Windows makinesinde torch'u doğrudan Spark'ın Python işçisinde yüklemek
denendi: UDF sonucu üretiyor, fakat işçi süreci ardından kapanıyor ve Spark görevi
"Python worker exited unexpectedly (crashed)" ile düşüyor. Model sunucusu yaklaşımı hem bu sorunu
aşar hem de GPU belleğinde tek model kopyası tutar (her işçi ayrı kopya yüklemez).

Test setinden tabakalı 4.000 çalışmada:
  - pandas_udf olasılıkları, Adım 9c'nin tek süreçli olasılıklarıyla karşılaştırılır,
  - 1 ve 2 bölümle (partition) çıkarım hızı ölçülür.

Çalıştırma: python scripts/12c_bert_pandas_udf.py
Çıktı: reports/olcumler/12c_bert_pandas_udf.json
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Iterator

import pandas as pd

PROJE_KOKU = Path(__file__).resolve().parent.parent
if str(PROJE_KOKU) not in sys.path:
    sys.path.insert(0, str(PROJE_KOKU))

MODEL_DIZINI = str(PROJE_KOKU / "models" / "pubmedbert_kayip")
CIKTI = PROJE_KOKU / "reports" / "olcumler" / "12c_bert_pandas_udf.json"
PORT = 8765
ADRES = f"http://127.0.0.1:{PORT}"
ORNEK_N = 4_000
MAX_LEN = 384
TOPLU = 32


def sunucu() -> None:
    """GPU'da modeli bir kez yükler; POST /puanla ile gelen metinleri olasılığa çevirir."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    cihaz = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    tok = AutoTokenizer.from_pretrained(MODEL_DIZINI)
    model = AutoModelForSequenceClassification.from_pretrained(MODEL_DIZINI).to(cihaz).eval()

    kilit = threading.Lock()  # eşzamanlı istekler GPU'yu sırayla kullanır

    def puanla(metinler: list[str]) -> list[float]:
        with kilit:
            return _puanla(metinler)

    def _puanla(metinler: list[str]) -> list[float]:
        sonuc: list[float] = []
        for i in range(0, len(metinler), TOPLU):
            enc = tok(metinler[i : i + TOPLU], padding=True, truncation=True, max_length=MAX_LEN, return_tensors="pt").to(cihaz)
            with torch.inference_mode(), torch.amp.autocast("cuda", enabled=cihaz.type == "cuda"):
                p = torch.softmax(model(**enc).logits.float(), dim=-1)[:, 1]
            sonuc.extend(p.cpu().tolist())
        return sonuc

    class Isleyici(BaseHTTPRequestHandler):
        def log_message(self, *a) -> None:  # sessiz
            pass

        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"cihaz": str(cihaz)}).encode())

        def do_POST(self) -> None:
            govde = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            yanit = json.dumps({"p": puanla(govde["metinler"])}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(yanit)))
            self.end_headers()
            self.wfile.write(yanit)

    ThreadingHTTPServer(("127.0.0.1", PORT), Isleyici).serve_forever()


def bert_olasilik(metinler: Iterator[pd.Series]) -> Iterator[pd.Series]:
    """pandas_udf gövdesi: her Arrow toplu işi tek istekle model sunucusunda puanlanır."""
    for seri in metinler:
        istek = urllib.request.Request(
            ADRES + "/puanla",
            data=json.dumps({"metinler": seri.fillna("").tolist()}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(istek, timeout=600) as yanit:
            yield pd.Series(json.loads(yanit.read())["p"], dtype="float64")


def sunucuyu_bekle(surec: subprocess.Popen, sure: int = 300) -> str:
    bitis = time.monotonic() + sure
    while time.monotonic() < bitis:
        if surec.poll() is not None:
            raise RuntimeError("Model sunucusu açılamadı.")
        try:
            with urllib.request.urlopen(ADRES, timeout=2) as y:
                return json.loads(y.read())["cihaz"]
        except OSError:
            time.sleep(1)
    raise TimeoutError("Model sunucusu zamanında açılmadı.")


def main() -> int:
    from pyspark.sql import functions as F
    from pyspark.sql.functions import pandas_udf
    from sklearn.metrics import roc_auc_score

    from scripts.spark_oturum import spark_oturumu_olustur

    t_bas = time.monotonic()
    test = pd.read_parquet(PROJE_KOKU / "data" / "metin" / "test.parquet", columns=["nctId", "etiket", "metin_maskeli"])
    ornek = test.groupby("etiket").sample(frac=ORNEK_N / len(test), random_state=42).reset_index(drop=True)
    referans = pd.read_parquet(PROJE_KOKU / "data" / "delta" / "_adim09c_test_bert.parquet", columns=["nctId", "p_bert_maskeli"])

    surec = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "--sunucu"])
    try:
        cihaz = sunucuyu_bekle(surec)
        print(f"Model sunucusu hazır ({cihaz}).", flush=True)

        # Spark 3.5'in Arrow/Netty sürümü Java 21'de çalışmıyor (DirectByteBuffer); varsa Java 17 kullanılır.
        jdk17 = sorted(Path("C:/Program Files/Microsoft").glob("jdk-17*"))
        if jdk17:
            os.environ["JAVA_HOME"] = str(jdk17[-1])
            os.environ["PATH"] = str(jdk17[-1] / "bin") + os.pathsep + os.environ["PATH"]
        # Arrow, Java 17'de doğrudan bellek erişimi için bu JVM izinlerini ister.
        os.environ["JDK_JAVA_OPTIONS"] = "--add-opens=java.base/java.nio=ALL-UNNAMED -Dio.netty.tryReflectionSetAccessible=true"
        spark = spark_oturumu_olustur(
            uygulama_adi="Adim12c_BERT_pandas_udf",
            driver_memory="4g",
            master="local[2]",
            ek_ayarlar={"spark.sql.execution.arrow.maxRecordsPerBatch": "256"},
        )
        sdf = spark.createDataFrame(ornek)
        bert_udf = pandas_udf(bert_olasilik, "double")
        sonuc: dict = {"ornek_n": len(ornek), "cihaz": cihaz, "max_len": MAX_LEN, "gpu_toplu": TOPLU, "arrow_toplu": 256, "calismalar": []}

        for bolum in (1, 2):
            t0 = time.monotonic()
            puan = (
                sdf.repartition(bolum)
                .withColumn("p_udf", bert_udf(F.col("metin_maskeli")))
                .select("nctId", "etiket", "p_udf")
                .toPandas()
            )
            sure = round(time.monotonic() - t0, 2)
            sonuc["calismalar"].append({"bolum": bolum, "sure_sn": sure, "satir_per_sn": round(len(puan) / sure, 1)})
            print(f"  {bolum} bölüm: {sure} sn ({len(puan) / sure:.1f} satır/sn)", flush=True)
        spark.stop()
    finally:
        surec.terminate()

    k = puan.merge(referans, on="nctId")
    fark = (k["p_udf"] - k["p_bert_maskeli"]).abs()
    sonuc["karsilastirma"] = {
        "eslesen_satir": len(k),
        "max_mutlak_fark": round(float(fark.max()), 6),
        "ort_mutlak_fark": round(float(fark.mean()), 6),
        "fark_1e3_alti_oran": round(float((fark < 1e-3).mean()), 4),
        "roc_auc_pandas_udf": round(roc_auc_score(k["etiket"], k["p_udf"]), 4),
        "roc_auc_adim9c": round(roc_auc_score(k["etiket"], k["p_bert_maskeli"]), 4),
    }
    sonuc["not"] = (
        "Farklar fp16 hesaplama ve toplu işlerdeki dolgu (padding) uzunluğunun değişmesinden kaynaklanır. "
        "Adım 9c tek süreçte 56.306 satırı 306 sn'de (~184 satır/sn) puanlamıştı. "
        "torch'u doğrudan Spark'ın Windows Python işçisinde yüklemek işçinin kapanmasına yol açtığı için "
        "model ayrı bir GPU sürecinde sunuldu."
    )
    sonuc["toplam_sure_sn"] = round(time.monotonic() - t_bas, 2)
    print(json.dumps(sonuc["karsilastirma"], ensure_ascii=False), flush=True)
    CIKTI.write_text(json.dumps(sonuc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Tamamlandı -> {CIKTI}", flush=True)
    return 0


if __name__ == "__main__":
    if "--sunucu" in sys.argv:
        sunucu()
    else:
        raise SystemExit(main())
