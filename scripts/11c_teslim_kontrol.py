"""
Adım 11c: Teslim dosyaları (Rapor.docx, Sunum.pptx, README.md) tutarlılık ve kalite denetimi.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from docx import Document
from pptx import Presentation

ROOT = Path(__file__).resolve().parent.parent
RAPOR_PATH = ROOT / "teslim" / "Rapor.docx"
SUNUM_PATH = ROOT / "teslim" / "Sunum.pptx"
README_PATH = ROOT / "README.md"

KEY_NUMBERS = [
    "0,881",
    "0,917",
    "0,740",
    "0,407",
    "0,167",
    "0,758",
    "0,986",
    "1,06",
    "%83,7",
    "%76,7",
    "0,8253",
    "+0,0078",
    "613.799",
    "213.739",
    "56.306",
]

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def extract_docx(path: Path) -> tuple[str, dict[str, int]]:
    doc = Document(str(path))
    parts: list[str] = []
    heading_count = 0
    figure_caption_count = 0

    for p in doc.paragraphs:
        txt = p.text or ""
        parts.append(txt)
        style_name = (p.style.name if p.style else "") or ""
        if style_name.startswith("Heading"):
            heading_count += 1
        if re.match(r"^Şekil\s+\d+\b", txt.strip()):
            figure_caption_count += 1

    for tbl in doc.tables:
        for row in tbl.rows:
            for cell in row.cells:
                parts.append(cell.text or "")

    stats = {
        "baslik": heading_count,
        "sekil_gorsel": len(doc.inline_shapes),
        "sekil_altyazi": figure_caption_count,
        "tablo": len(doc.tables),
        "paragraf": len(doc.paragraphs),
    }
    return "\n".join(parts), stats


def extract_pptx(path: Path) -> tuple[str, dict[str, int]]:
    prs = Presentation(str(path))
    parts: list[str] = []
    picture_count = 0
    table_count = 0
    notes_count = 0

    for slide in prs.slides:
        for shape in slide.shapes:
            if shape.has_text_frame:
                parts.append(shape.text_frame.text or "")
            if shape.has_table:
                table_count += 1
                for row in shape.table.rows:
                    for cell in row.cells:
                        parts.append(cell.text or "")
            if shape.shape_type == 13:  # MSO_SHAPE_TYPE.PICTURE
                picture_count += 1
        if slide.has_notes_slide and slide.notes_slide.notes_text_frame:
            ntxt = (slide.notes_slide.notes_text_frame.text or "").strip()
            if ntxt:
                notes_count += 1
                parts.append(ntxt)

    stats = {
        "slayt": len(prs.slides),
        "gorsel": picture_count,
        "tablo": table_count,
        "konusmaci_notlu_slayt": notes_count,
    }
    return "\n".join(parts), stats


def check_text(label: str, text: str) -> list[str]:
    errors: list[str] = []
    missing = [num for num in KEY_NUMBERS if num not in text]
    kat_count = len(re.findall(r"kat\s+olas[ıi]l[ıi]k", text, flags=re.IGNORECASE))
    email_matches = EMAIL_RE.findall(text)
    at_count = text.count("@")

    print(f"\n[{label}]")
    print(f"  Anahtar sayılar : {len(KEY_NUMBERS) - len(missing)}/{len(KEY_NUMBERS)} bulundu")
    if missing:
        print(f"  EKSİK SAYILAR   : {missing}")
        errors.append(f"{label}: eksik sayılar {missing}")
    print(f"  'kat olasılık'  : {kat_count}")
    if kat_count > 0:
        errors.append(f"{label}: 'kat olasılık' {kat_count} kez geçiyor")
    print(f"  E-posta eşleşme : {len(email_matches)} (toplam '@' sayısı: {at_count})")
    if email_matches or at_count > 0:
        errors.append(f"{label}: e-posta/@ bulundu (email={email_matches}, @={at_count})")

    return errors


def find_soffice() -> str | None:
    found = shutil.which("soffice")
    if found:
        return found
    candidates = [
        r"C:\Program Files\LibreOffice\program\soffice.exe",
        r"C:\Program Files (x86)\LibreOffice\program\soffice.exe",
    ]
    for cand in candidates:
        if os.path.exists(cand):
            return cand
    return None


def main() -> int:
    all_errors: list[str] = []

    for p in (RAPOR_PATH, SUNUM_PATH, README_PATH):
        if not p.exists():
            print(f"HATA: Dosya bulunamadı: {p}")
            return 1

    rapor_txt, rapor_stats = extract_docx(RAPOR_PATH)
    sunum_txt, sunum_stats = extract_pptx(SUNUM_PATH)
    readme_txt = README_PATH.read_text(encoding="utf-8")

    print("=== TESLİM YAPISAL ÖZET ===")
    print(
        f"Rapor.docx : {RAPOR_PATH.stat().st_size / 1024:.1f} KB | "
        f"başlık={rapor_stats['baslik']}, şekil_görsel={rapor_stats['sekil_gorsel']}, "
        f"şekil_altyazı={rapor_stats['sekil_altyazi']}, tablo={rapor_stats['tablo']}"
    )
    print(
        f"Sunum.pptx : {SUNUM_PATH.stat().st_size / 1024:.1f} KB | "
        f"slayt={sunum_stats['slayt']}, görsel={sunum_stats['gorsel']}, "
        f"tablo={sunum_stats['tablo']}, notlu_slayt={sunum_stats['konusmaci_notlu_slayt']}"
    )
    print(f"README.md  : {README_PATH.stat().st_size / 1024:.1f} KB | satır={len(readme_txt.splitlines())}")

    all_errors.extend(check_text("teslim/Rapor.docx", rapor_txt))
    tavan_count = len(re.findall(r"tavan", rapor_txt, flags=re.IGNORECASE))
    print(f"  'tavan' geçme   : {tavan_count}")
    if tavan_count == 0:
        all_errors.append("teslim/Rapor.docx: 'tavan' kelimesi bulunamadı")
    all_errors.extend(check_text("teslim/Sunum.pptx", sunum_txt))
    all_errors.extend(check_text("README.md", readme_txt))

    print("\n=== LIBREOFFICE PDF DÖNÜŞÜM TESTİ ===")
    soffice = find_soffice()
    if not soffice:
        print("LibreOffice kurulu değil — PDF dönüşüm testi atlandı.")
    else:
        print(f"LibreOffice bulundu: {soffice}")
        with tempfile.TemporaryDirectory() as tmpdir:
            for src in (RAPOR_PATH, SUNUM_PATH):
                cmd = [soffice, "--headless", "--convert-to", "pdf", "--outdir", tmpdir, str(src)]
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
                pdf_out = Path(tmpdir) / (src.stem + ".pdf")
                if res.returncode == 0 and pdf_out.exists() and pdf_out.stat().st_size > 0:
                    print(f"  PDF OK: {src.name} -> {pdf_out.stat().st_size / 1024:.1f} KB")
                else:
                    msg = f"PDF dönüşüm hatası ({src.name}): rc={res.returncode} {res.stderr.strip()}"
                    print(f"  HATA: {msg}")
                    all_errors.append(msg)

    print("\n=== GENEL SONUÇ ===")
    if all_errors:
        print(f"BAŞARISIZ ({len(all_errors)} hata):")
        for e in all_errors:
            print(f"  - {e}")
        return 1

    print("TÜM KONTROLLER BAŞARILI (0 hata).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
