"""ADIM 12f — Ölçümlerin yapıldığı makinenin künyesi (reports/olcumler/makine_kunyesi.json)."""

import json
import platform
import subprocess
import sys
from pathlib import Path

CIKTI = Path(__file__).resolve().parent.parent / "reports" / "olcumler" / "makine_kunyesi.json"


def komut(*args: str) -> str:
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=60).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""


def ps(ifade: str) -> str:
    return komut("powershell", "-NoProfile", "-Command", ifade)


def main() -> None:
    import pyspark
    import torch

    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()
    kunye = {
        "isletim_sistemi": ps("(Get-CimInstance Win32_OperatingSystem).Caption") + f" (derleme {platform.version()})",
        "bilgisayar_modeli": ps("(Get-CimInstance Win32_ComputerSystem).Model"),
        "islemci": ps("(Get-CimInstance Win32_Processor).Name"),
        "cekirdek": ps("(Get-CimInstance Win32_Processor).NumberOfCores"),
        "mantiksal_islemci": ps("(Get-CimInstance Win32_Processor).NumberOfLogicalProcessors"),
        "bellek_gb": ps("[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB,1)"),
        "disk": ps("Get-PhysicalDisk | ForEach-Object { $_.MediaType + ' ' + [math]::Round($_.Size/1GB) + ' GB' }"),
        "gpu": komut("nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"),
        "python": sys.version.split()[0],
        "java_varsayilan": java[0] if java else "",
        "pyspark": pyspark.__version__,
        "torch": torch.__version__,
        "cuda": torch.version.cuda,
        "spark_ayarlari": {"master": "local[*]", "driver_memory": "8g", "shuffle_partitions": 64, "timezone": "UTC"},
    }
    CIKTI.write_text(json.dumps(kunye, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(kunye, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
