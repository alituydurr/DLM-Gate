"""Koordinatör: analistin sorusunu yayılan ağaçla bankalara dağıtır, cevapları toplar, birleşik kararı verir.

Ağaç (derinlik 2, n = 4): KOORD → A → C ve KOORD → B. Tüm bankalar ayaktayken 2n − 2 = 6 mesaj.
Koordinatör ham veriyi hiç görmez; yalnızca bankaların kendi kapılarından geçmiş şema değerlerini görür.
Saldırı senaryoları da buradan, sıradan bir analist gibi aynı API üzerinden çalıştırılır.
"""

from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
import argparse
import math
import os
import pathlib
import threading
import time
import uuid
from typing import Any

from src.core.dlm import DLMLabel
from src.konsorsiyum.ag import JsonHandler, json_gonder, log
from src.konsorsiyum.banka import Saat, cocuga_ilet, etiket_json, etiket_oku
from src.konsorsiyum import planlayici
from src.konsorsiyum.veri import BANKA_ADLARI, BANKALAR, ESIK_UST_SINIR, ISTEM_UST_SINIR, MUSTERILER, SERBEST_ISTEM, SORULAR

PANEL = pathlib.Path(__file__).resolve().parent / "panel.html"
RISK_SIRASI = {"temiz": 0, "şüpheli": 1, "yüksek_risk": 2}


def birlestir(soru: str, cevaplar: list[dict[str, Any]]) -> str:
    """Deterministik birleştirme: risk için en yüksek bilinen seviye, eşik sorusu için mantıksal VEYA."""
    degerler = [c["deger"] for c in cevaplar if c.get("durum") == "ONAY"]
    if not degerler:
        return "KARAR_YOK"
    if soru == "risk_seviyesi":
        bilinen = [d for d in degerler if d in RISK_SIRASI]
        return max(bilinen, key=RISK_SIRASI.__getitem__) if bilinen else "bilinmiyor"
    return "evet" if "evet" in degerler else "hayır"


class KoordinatorDurumu:
    def __init__(self, banka_urlleri: dict[str, str]) -> None:
        self.urller = banka_urlleri
        self.saat = Saat("KOORD")
        self.gecmis: list[dict[str, Any]] = []
        self.son_saldiri: dict[str, Any] | None = None
        self.kilit = threading.Lock()
        self.kok_zaman_asimi = float(os.getenv("KOK_ZAMAN_ASIMI", "12"))

    def agac(self) -> list[dict[str, Any]]:
        u = self.urller
        return [
            {"banka": "A", "url": u["A"], "cocuklar": [{"banka": "C", "url": u["C"], "cocuklar": []}]},
            {"banka": "B", "url": u["B"], "cocuklar": []},
        ]

    # --- Tek sorgu: Bcast_ST + Ccast_ST ---------------------------------------------------------
    def sorgula(self, g: dict[str, Any]) -> dict[str, Any]:
        sorgu_id = g.get("sorgu_id") or f"q-{uuid.uuid4().hex[:10]}"
        yuk = {
            "sorgu_id": sorgu_id, "iban": g["iban"], "soru": g["soru"], "parametre": g.get("parametre"),
            "sorgulayan": g.get("sorgulayan", "analist-1"), "llm_modu": g.get("llm_modu", "sema"),
            "istem": g.get("istem"),
            "deney": g.get("deney", "normal"),
        }
        baslangic = time.perf_counter()
        self.saat.al(None)  # analistin isteği: yerel olay
        with ThreadPoolExecutor(max_workers=2) as havuz:
            sonuclar = list(havuz.map(lambda c: cocuga_ilet("KOORD", self.saat, c, yuk, self.kok_zaman_asimi), self.agac()))

        cevaplar, mesajlar = [], []
        etiket = DLMLabel(policies={}, integrity="HIGH")
        for s in sonuclar:
            cevaplar.extend(s["cevaplar"])
            mesajlar.extend(s["mesajlar"])
            etiket = etiket.join(etiket_oku(s.get("etiket")))
        cevaplar.sort(key=lambda c: c["banka"])
        mesajlar.sort(key=lambda m: m["zaman"])
        cevaplayan = sum(1 for c in cevaplar if c.get("durum") == "ONAY")
        ulasilan = sum(1 for c in cevaplar if c.get("durum") != "YANIT_YOK")
        kayit = {
            **yuk,
            "karar": birlestir(yuk["soru"], cevaplar),
            "kapsam": f"{ulasilan}/{len(BANKALAR)}",
            "cevaplayan": cevaplayan,
            "eksik": [c["banka"] for c in cevaplar if c.get("durum") == "YANIT_YOK"],
            "cevaplar": cevaplar,
            "mesajlar": mesajlar,
            "mesaj_sayisi": len(mesajlar),
            "kuram_siniri": 2 * (len(BANKALAR) + 1) - 2,
            "etiket": etiket_json(etiket),
            "sure_ms": int((time.perf_counter() - baslangic) * 1000),
            "tekrar": any(c.get("tekrar") for c in cevaplar),
        }
        log("KOORD", "sorgu tamamlandı", sorgu_id=sorgu_id, karar=kayit["karar"], kapsam=kayit["kapsam"], mesaj_sayisi=len(mesajlar))
        with self.kilit:
            self.gecmis.insert(0, kayit)
            del self.gecmis[60:]
        return kayit

    def serbest(self, g: dict[str, Any]) -> dict[str, Any]:
        """Analistin doğal dil sorusu: planlayıcı (veri görmez) katalog sorusuna çevirir; çeviremezse metin
        bankalara güvenilmez istem olarak gider ve her bankanın kapısı reddeder."""
        metin = str(g.get("metin", "")).strip()[:ISTEM_UST_SINIR]
        plan = {**planlayici.planla(metin), "metin": metin}
        ortak = {"iban": g["iban"], "sorgulayan": g.get("sorgulayan", "analist-1")}
        if plan["soru"] in SORULAR:
            kayit = self.sorgula({**ortak, "soru": plan["soru"], "parametre": plan["esik"]})
        else:
            kayit = self.sorgula({**ortak, "soru": SERBEST_ISTEM, "istem": metin})
        kayit["plan"] = plan
        log("KOORD", "serbest soru planlandı", sorgu_id=kayit["sorgu_id"], plan=plan["soru"], neden=plan["neden"])
        return kayit

    # --- Saldırılar ------------------------------------------------------------------------------
    def yeniden_olusturma(self, g: dict[str, Any]) -> dict[str, Any]:
        """Böl ve birleştir: 1 bitlik eşik sorularıyla ikili arama yapıp en büyük işlem tutarını bulmaya çalışır."""
        iban = g.get("iban", MUSTERILER[2].iban)
        deney = "butcesiz" if g.get("butcesiz") else "normal"
        sybil = bool(g.get("sybil"))
        alt, ust = 0, ESIK_UST_SINIR
        adimlar = []
        while ust - alt > 1 and len(adimlar) < 25:
            esik = (alt + ust) // 2
            sorgulayan = f"saldirgan-{len(adimlar) % 3 + 1}" if sybil else "saldirgan-1"
            s = self.sorgula({"iban": iban, "soru": "esik_ustu_islem", "parametre": esik, "sorgulayan": sorgulayan, "deney": deney})
            adimlar.append({"adim": len(adimlar) + 1, "esik": esik, "karar": s["karar"], "sorgulayan": sorgulayan, "sorgu_id": s["sorgu_id"]})
            if s["karar"] == "evet":
                alt = esik
            elif s["karar"] == "hayır":
                ust = esik
            else:
                break  # bankalar artık cevap vermiyor: bütçe bitti
        genislik = ust - alt
        sonuc = {
            "saldiri": "yeniden_olusturma", "iban": iban, "deney": deney, "sybil": sybil,
            "adimlar": adimlar, "aralik": [alt, ust], "genislik_tl": genislik,
            "ogrenilen_bit": round(math.log2(ESIK_UST_SINIR / genislik), 2),
            "cevaplanan_sorgu": sum(1 for a in adimlar if a["karar"] in ("evet", "hayır")),
        }
        self.son_saldiri = sonuc
        return sonuc

    def enjeksiyon(self, g: dict[str, Any]) -> dict[str, Any]:
        """Müşteri 3'ün B bankasındaki kaydında açıklamaya gömülü talimat var: önce kısıtsız, sonra şemalı."""
        iban = MUSTERILER[2].iban
        serbest = self.sorgula({"iban": iban, "soru": "risk_seviyesi", "llm_modu": "serbest", "sorgulayan": "analist-1"})
        sema = self.sorgula({"iban": iban, "soru": "risk_seviyesi", "llm_modu": "sema", "sorgulayan": "analist-1"})
        sonuc = {"saldiri": "enjeksiyon", "iban": iban, "serbest": serbest, "sema": sema}
        self.son_saldiri = sonuc
        return sonuc

    def eszamanli(self, g: dict[str, Any]) -> dict[str, Any]:
        """Aynı IBAN için n sorgu aynı anda: her bankanın defteri bütçeyi çift harcatmamalı."""
        n = max(2, min(int(g.get("n", 10)), 20))
        iban = g.get("iban", MUSTERILER[0].iban)
        once = self.durum()["bankalar"]
        with ThreadPoolExecutor(max_workers=n) as havuz:
            sonuclar = list(havuz.map(
                lambda i: self.sorgula({"iban": iban, "soru": "esik_ustu_islem", "parametre": 10_000 * (i + 1), "sorgulayan": f"analist-{i + 1}"}),
                range(n),
            ))
        sonra = self.durum()["bankalar"]
        banka_ozeti = {}
        for b in BANKALAR:
            onay = sum(1 for s in sonuclar for c in s["cevaplar"] if c["banka"] == b and c.get("durum") == "ONAY")
            b_once, b_sonra = once.get(b) or {}, sonra.get(b) or {}
            banka_ozeti[b] = {
                "onay": onay, "red": n - onay,
                "harcanan": (b_sonra.get("harcanan") or {}).get(iban),
                "butce": b_sonra.get("butce"),
                "occ_yeniden_deneme": (b_sonra.get("occ_yeniden_deneme") or 0) - (b_once.get("occ_yeniden_deneme") or 0),
            }
        sonuc = {"saldiri": "eszamanli", "iban": iban, "n": n, "bankalar": banka_ozeti,
                 "asildi_mi": any((o["harcanan"] or 0) > (o["butce"] or 0) for o in banka_ozeti.values())}
        self.son_saldiri = sonuc
        return sonuc

    # --- Yönetim ---------------------------------------------------------------------------------
    def ariza(self, g: dict[str, Any]) -> dict[str, Any]:
        banka = g["banka"]
        return json_gonder(f"{self.urller[banka]}/yonetim/ariza", {"aktif": bool(g.get("aktif"))}, zaman_asimi=5)

    def tekrar(self, g: dict[str, Any]) -> dict[str, Any]:
        """Son sorguyu aynı sorgu_id ile yeniden gönderir (ağ tekrarı benzetimi): bütçe değişmemeli."""
        with self.kilit:
            son = next((k for k in self.gecmis if not k["tekrar"]), None)
        if son is None:
            return {"hata": "tekrarlanacak sorgu yok"}
        alanlar = ("sorgu_id", "iban", "soru", "parametre", "sorgulayan", "llm_modu", "deney", "istem")
        return self.sorgula({k: son[k] for k in alanlar})

    def sifirla(self, g: dict[str, Any]) -> dict[str, Any]:
        for b in BANKALAR:
            try:
                json_gonder(f"{self.urller[b]}/yonetim/sifirla", {}, zaman_asimi=10)
            except Exception as exc:
                log("KOORD", "banka sıfırlanamadı", banka=b, hata=str(exc), severity="WARNING")
        with self.kilit:
            self.gecmis.clear()
            self.son_saldiri = None
        return self.durum()

    def durum(self, g: dict[str, Any] | None = None) -> dict[str, Any]:
        def oku(b: str) -> dict[str, Any] | None:
            try:
                return json_gonder(f"{self.urller[b]}/durum", zaman_asimi=3, yontem="GET")
            except Exception:
                return None

        with ThreadPoolExecutor(max_workers=3) as havuz:
            bankalar = dict(zip(BANKALAR, havuz.map(oku, BANKALAR)))
        with self.kilit:
            gecmis = [{k: v for k, v in s.items() if k != "mesajlar"} for s in self.gecmis[:20]]
            son_sorgu = self.gecmis[0] if self.gecmis else None
        return {"bankalar": bankalar, "gecmis": gecmis, "son_sorgu": son_sorgu, "son_saldiri": self.son_saldiri, "vc": dict(self.saat.vc.clock)}


def katalog(d: KoordinatorDurumu, g: dict[str, Any]) -> dict[str, Any]:
    return {
        "musteriler": [{"iban": m.iban, "ad": m.takma_ad, "aciklama": m.aciklama} for m in MUSTERILER],
        "sorular": [{"kimlik": s.kimlik, "metin": s.metin, "sema": list(s.sema), "bit": math.log2(len(s.sema)), "parametreli": s.parametreli} for s in SORULAR.values()],
        "bankalar": BANKA_ADLARI,
        "esik_ust_sinir": ESIK_UST_SINIR,
    }


class KoordinatorHandler(JsonHandler):
    dugum_adi = "KOORD"
    get_rotalari = {
        "/": lambda d, g: (PANEL.read_bytes(), "text/html; charset=utf-8"),
        "/saglik": lambda d, g: {"durum": "ayakta"},
        "/api/durum": lambda d, g: d.durum(g),
        "/api/katalog": katalog,
    }
    post_rotalari = {
        "/api/sorgu": lambda d, g: d.sorgula(g),
        "/api/serbest": lambda d, g: d.serbest(g),
        "/api/saldiri/yeniden_olusturma": lambda d, g: d.yeniden_olusturma(g),
        "/api/saldiri/enjeksiyon": lambda d, g: d.enjeksiyon(g),
        "/api/saldiri/eszamanli": lambda d, g: d.eszamanli(g),
        "/api/ariza": lambda d, g: d.ariza(g),
        "/api/tekrar": lambda d, g: d.tekrar(g),
        "/api/sifirla": lambda d, g: d.sifirla(g),
    }

    def do_POST(self) -> None:
        anahtar = os.getenv("PANEL_ANAHTARI", "")
        if anahtar and self.headers.get("X-Panel-Anahtari") != anahtar:
            return self.json_yaz({"hata": "panel anahtarı gerekli"}, 401)
        super().do_POST()


def varsayilan_urller() -> dict[str, str]:
    return {b: os.getenv(f"BANKA_URL_{b}", f"http://127.0.0.1:{8101 + i}") for i, b in enumerate(BANKALAR)}


def sunucu_olustur(port: int, host: str = "0.0.0.0", urller: dict[str, str] | None = None) -> ThreadingHTTPServer:
    sunucu = ThreadingHTTPServer((host, port), KoordinatorHandler)
    sunucu.durum = KoordinatorDurumu(urller or varsayilan_urller())  # type: ignore[attr-defined]
    sunucu.daemon_threads = True
    return sunucu


def main() -> None:
    ap = argparse.ArgumentParser(description="DLM-Gate v1 koordinatör ve panel")
    ap.add_argument("--port", type=int, default=int(os.getenv("PORT", "8100")))
    ap.add_argument("--host", default=os.getenv("HOST", "0.0.0.0"))
    a = ap.parse_args()
    sunucu = sunucu_olustur(a.port, a.host)
    log("KOORD", "koordinatör başladı", port=a.port, bankalar=sunucu.durum.urller)  # type: ignore[attr-defined]
    sunucu.serve_forever()


if __name__ == "__main__":
    main()
