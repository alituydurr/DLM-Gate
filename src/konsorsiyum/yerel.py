"""Yerelde 4 ayrı süreç başlatır: 3 banka (8101–8103) ve koordinatör + panel (8100).

    python -m src.konsorsiyum.yerel

Her düğüm kendi Python sürecidir; aralarındaki tüm iletişim HTTP'dir. Bir bankayı gerçekten
çökertmek için o sürecin PID'ini öldürmek yeterli (açılışta yazdırılır). Ctrl+C hepsini kapatır.
"""

from __future__ import annotations
import os
import subprocess
import sys
import time
import urllib.request

from src.konsorsiyum.veri import BANKALAR


def bekle(url: str, sure: float = 15.0) -> bool:
    bitis = time.time() + sure
    while time.time() < bitis:
        try:
            urllib.request.urlopen(url, timeout=1).read()
            return True
        except Exception:
            time.sleep(0.2)
    return False


def main() -> None:
    ortam = {**os.environ, "PYTHONUNBUFFERED": "1", "PYTHONIOENCODING": "utf-8", "HOST": "127.0.0.1"}
    surecler = []
    for i, b in enumerate(BANKALAR):
        p = subprocess.Popen([sys.executable, "-m", "src.konsorsiyum.banka", "--banka", b, "--port", str(8101 + i)], env=ortam)
        surecler.append((f"Banka {b}", p))
    for i, b in enumerate(BANKALAR):
        bekle(f"http://127.0.0.1:{8101 + i}/saglik")
    koord = subprocess.Popen([sys.executable, "-m", "src.konsorsiyum.koordinator", "--port", "8100"], env=ortam)
    surecler.append(("Koordinatör", koord))
    bekle("http://127.0.0.1:8100/saglik")

    print("\n=== DLM-Gate v1 konsorsiyum ayakta ===")
    for ad, p in surecler:
        print(f"  {ad:<12} PID {p.pid}")
    print("  Panel: http://127.0.0.1:8100")
    print("  Bir bankayı gerçekten çökertmek için:  Stop-Process -Id <PID>\n")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for _, p in surecler:
            p.terminate()


if __name__ == "__main__":
    main()
