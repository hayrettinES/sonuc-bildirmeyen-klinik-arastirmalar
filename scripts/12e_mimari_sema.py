"""ADIM 12e — Sistem mimarisi şeması (reports/figures/23_mimari.png)."""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

CIKTI = Path(__file__).resolve().parent.parent / "reports" / "figures" / "23_mimari.png"
RENK = {"kaynak": "#E8ECF1", "bronz": "#E6C9A8", "gumus": "#D5DBE3", "altin": "#F2DE9B", "analiz": "#CFE3F2", "cikti": "#D7EFD9"}

def _x(sutun: int) -> float:
    return 0.2 + sutun * 2.9


KUTULAR = {
    "api": (_x(0), 4.4, "ClinicalTrials.gov API v2\n613.799 çalışma · 1,83 GB\n614 sayfa, SHA-256", "kaynak"),
    "tr": (_x(0), 1.0, "TİTCK faaliyet raporları\nEurope PMC REST API", "kaynak"),
    "bronz": (_x(1), 4.4, "Bronz (Delta)\nbronze_studies\nham JSON, tek şema", "bronz"),
    "gumus": (_x(2), 4.4, "Gümüş (Delta)\n7 ilişkisel tablo\n16 kalite kuralı + karantina\nMERGE ile idempotent", "gumus"),
    "lsh": (_x(2), 2.7, "MinHash-LSH kurum eşleştirme\nHyperLogLog sayımları", "analiz"),
    "altin": (_x(3), 4.4, "Altın (Delta)\ngold_features: 213.739 etiketli\ngold_metin · gold_yayin", "altin"),
    "ml": (_x(4), 4.4, "Spark MLlib\nLR · RF · GBT\nzamansal bölme", "analiz"),
    "dl": (_x(4), 2.7, "PubMedBERT (GPU)\nince ayar · pandas_udf\ngeç füzyon", "analiz"),
    "ist": (_x(4), 1.0, "İstatistik\nM0–M5 · Mantel–Haenszel\nTürkiye O/E", "analiz"),
    "pano": (_x(5), 3.55, "Streamlit panosu\n6 sayfa · canlı tahmin", "cikti"),
    "rapor": (_x(5), 1.85, "Rapor · sunum · model kartı\naçık veri + DCAT", "cikti"),
}
OKLAR = [("api", "bronz"), ("bronz", "gumus"), ("gumus", "altin"), ("gumus", "lsh"), ("lsh", "altin"), ("altin", "ml"),
         ("altin", "dl"), ("altin", "ist"), ("tr", "ist"), ("ml", "pano"), ("ml", "rapor"), ("dl", "rapor"), ("ist", "rapor")]
G, Y = 2.4, 1.25


def main() -> None:
    fig, ax = plt.subplots(figsize=(16, 5.6))
    for x, y, metin, tur in KUTULAR.values():
        ax.add_patch(FancyBboxPatch((x, y), G, Y, boxstyle="round,pad=0.04,rounding_size=0.08", fc=RENK[tur], ec="#4B5563", lw=1.1))
        ax.text(x + G / 2, y + Y / 2, metin, ha="center", va="center", fontsize=8.6)
    for a, b in OKLAR:
        x1, y1 = KUTULAR[a][0], KUTULAR[a][1]
        x2, y2 = KUTULAR[b][0], KUTULAR[b][1]
        if abs(x1 - x2) < 0.01:  # aynı sütun: dikey
            bas, son = (x1 + G / 2, y1), (x2 + G / 2, y2 + Y)
        else:  # soldan sağa: sağ kenardan sol kenara
            bas, son = (x1 + G, y1 + Y / 2), (x2, y2 + Y / 2)
        ax.add_patch(FancyArrowPatch(bas, son, arrowstyle="-|>", mutation_scale=12, color="#374151", lw=1.0, shrinkA=2, shrinkB=2))
    for x, ad in ((_x(0), "Kaynaklar"), (_x(1), "Edinim"), (_x(2), "Temizleme"), (_x(3), "Özellikler"), (_x(4), "Modeller ve analiz"), (_x(5), "Çıktılar")):
        ax.text(x + G / 2, 5.95, ad, ha="center", fontsize=10, fontweight="bold", color="#1F2937")
    ax.set_xlim(0, 17.3)
    ax.set_ylim(0.8, 6.2)
    ax.axis("off")
    fig.tight_layout()
    fig.savefig(CIKTI, dpi=170)


if __name__ == "__main__":
    main()
