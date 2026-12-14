"""
Tek komutla uçtan uca çalıştırma.

    python calistir.py              # tüm adımlar (yaklaşık 3,5 saat; GPU gerekir)
    python calistir.py 6 7 12a      # yalnız belirtilen adımlar
    python calistir.py --listele    # adımları listeler
    python calistir.py test         # birim testleri (pytest, internet gerektirmez)

Betikler sırayla ve tek tek çalışır; aynı anda iki Spark işi açılmaz. Bir adım hata verirse durur.
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

KOK = Path(__file__).resolve().parent
ADIMLAR: list[tuple[str, list[str]]] = [
    ("0", ["00_ortam_testi.py"]),
    ("1", ["01_veri_cek.py", "01b_ham_veri_kontrol.py"]),
    ("2", ["02a_bronze.py", "02b_silver.py", "02c_silver_kalite.py"]),
    ("3", ["03a_gold.py", "03b_sizinti_denetimi.py", "03c_gold_kalite.py", "03d_sponsor_dogrulama.py"]),
    ("4", ["04a_betimsel.py", "04b_hll.py"]),
    ("5", ["05a_kurum_eslestirme.py", "05b_kurum_analizi.py"]),
    ("6", ["06a_mllib_model.py"]),
    ("7", ["07a_curutme.py"]),
    ("8", ["08a_yayin_baglantisi.py", "08b_europepmc_orneklem.py", "08c_turkiye_karsilastirma.py"]),
    ("9", ["09a_metin_hazirla.py", "09b_tfidf_taban.py", "09c_pubmedbert.py", "09d_birlesim.py"]),
    ("10", ["10a_demo_veri.py", "10b_demo_dogrula.py"]),
    ("11", ["11a_rapor_word.py", "11b_sunum.py", "11c_teslim_kontrol.py"]),
    ("12a", ["12a_kalite_karantina.py"]),
    ("12b", ["12b_olcek_merdiveni.py"]),
    ("12c", ["12c_bert_pandas_udf.py"]),
    ("12d", ["12d_erisim_acik_veri.py"]),
    ("12e", ["12e_mimari_sema.py", "12f_makine_kunyesi.py"]),
]


def main() -> int:
    if "--listele" in sys.argv:
        for kod, betikler in ADIMLAR:
            print(f"{kod:>4}: {', '.join(betikler)}")
        return 0
    if "test" in sys.argv[1:]:
        return subprocess.run([sys.executable, "-m", "pytest", "-q", "tests"], cwd=KOK).returncode
    secilen = [a for a in sys.argv[1:] if not a.startswith("-")]
    bilinen = {k for k, _ in ADIMLAR}
    if bilinmeyen := [a for a in secilen if a not in bilinen]:
        print(f"Bilinmeyen adım: {bilinmeyen}. Liste için: python calistir.py --listele")
        return 2
    for kod, betikler in ADIMLAR:
        if secilen and kod not in secilen:
            continue
        for betik in betikler:
            t0 = time.monotonic()
            print(f"\n=== Adım {kod}: {betik} ===", flush=True)
            sonuc = subprocess.run([sys.executable, str(KOK / "scripts" / betik)], cwd=KOK)
            print(f"=== {betik} bitti: {time.monotonic() - t0:.1f} sn, çıkış kodu {sonuc.returncode} ===", flush=True)
            if sonuc.returncode != 0:
                print("Hata nedeniyle durduruldu.")
                return sonuc.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
