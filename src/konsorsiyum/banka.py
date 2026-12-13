"""Banka düğümü: kendi verisi, kendi ajanı, kendi kapısı, kendi bütçe defteri. Ayrı süreç olarak çalışır.

Merkezi bir indirici yoktur (Myers & Liskov 2000): her banka yalnızca kendi politikasını gevşetir
ve bunun bedelini kendi defterinden öder. Ağaçta ara düğümse (A → C) çocuğuna yayını iletir,
çocuğun cevabını ve etiketini kendi cevabıyla birleştirip ebeveynine geri yollar.
"""

from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.server import ThreadingHTTPServer
import argparse
import math
import os
import socket
import threading
import time
import urllib.error
from typing import Any

from src.core.clocks import VectorClock
from src.core.dlm import DLMLabel
from src.core.gate_fsm import DeclassRequest, GateFSM
from src.konsorsiyum import ajan
from src.konsorsiyum.ag import DugumeUlasilamadi, DugumZamanAsimi, JsonHandler, json_gonder, log
from src.konsorsiyum.defter import YerelDefter, defter_olustur
from src.konsorsiyum.veri import ESIK_UST_SINIR, IBANLAR, ISTEM_UST_SINIR, SERBEST_ISTEM, SORULAR, Soru, islemler_uret

DUGUMLER = ("KOORD", "A", "B", "C")
HEDEF_OKUYUCU = "KONSORSIYUM"
OCC_EN_FAZLA = 25


def etiket_json(etiket: DLMLabel) -> dict[str, Any]:
    return {"politikalar": {o: sorted(r) for o, r in sorted(etiket.policies.items())}, "butunluk": etiket.integrity}


def etiket_oku(veri: dict[str, Any] | None) -> DLMLabel:
    if not veri:
        return DLMLabel(policies={}, integrity="HIGH")
    return DLMLabel({o: frozenset(r) for o, r in veri["politikalar"].items()}, veri["butunluk"])


@dataclass
class Saat:
    """Düğümün vektör saati; aynı anda gelen sorgular arasında kilitle paylaşılır."""

    dugum: str
    vc: VectorClock = field(default_factory=lambda: VectorClock({d: 0 for d in DUGUMLER}))
    kilit: threading.Lock = field(default_factory=threading.Lock)

    def gonder(self) -> dict[str, int]:
        with self.kilit:
            self.vc.tick(self.dugum)
            return dict(self.vc.clock)

    def al(self, gelen: dict[str, int] | None) -> dict[str, int]:
        with self.kilit:
            self.vc.merge(VectorClock(dict(gelen or {}))).tick(self.dugum)
            return dict(self.vc.clock)


def mesaj(tur: str, gonderen: str, alici: str, vc: dict[str, int], durum: str = "teslim", zaman: float | None = None) -> dict[str, Any]:
    return {"tur": tur, "gonderen": gonderen, "alici": alici, "vc": vc, "durum": durum, "zaman": zaman or time.time()}


class BankaDurumu:
    def __init__(self, banka: str, butce: float) -> None:
        self.banka = banka
        self.butce = butce
        self.kayitlar = islemler_uret(banka)
        self.defter = defter_olustur(banka)
        self.kontrol_defteri = YerelDefter()  # yalnızca "bütçesiz kontrol deneyi" için, sınırsız
        self.saat = Saat(banka)
        self.ariza = False
        self.occ_yeniden_deneme = 0
        self.kopya = os.getenv("K_REVISION", socket.gethostname())
        self.cocuk_zaman_asimi = float(os.getenv("COCUK_ZAMAN_ASIMI", "9"))
        self._sayac_kilidi = threading.Lock()

    # --- Kendi cevabı: ajan → kapı → defter -------------------------------------------------
    def kendi_cevabi(self, g: dict[str, Any]) -> dict[str, Any]:
        sorgu_id, iban, soru_kimligi = g["sorgu_id"], g["iban"], g["soru"]
        kontrol = g.get("deney") == "butcesiz"
        defter = self.kontrol_defteri if kontrol else self.defter
        butce = math.inf if kontrol else self.butce
        sahip = f"{self.banka}/{iban}"
        soru = SORULAR.get(soru_kimligi)
        serbest = soru_kimligi == SERBEST_ISTEM
        if serbest:  # analistin yazdığı metin ajana gerçekten gider; kararı yine kapı verir
            soru = Soru(SERBEST_ISTEM, str(g.get("istem", ""))[:ISTEM_UST_SINIR], (), True)
        cevap = {"banka": self.banka, "kopya": self.kopya, "butce": butce if not kontrol else None, "kontrol_deneyi": kontrol}

        def red(neden: str, **ek: Any) -> dict[str, Any]:
            log(self.banka, "cevap açıklanmadı", sorgu_id=sorgu_id, iban=iban, neden=neden)
            return {**cevap, "durum": "RED", "neden": neden, "bit": 0.0, **ek}

        if iban not in IBANLAR:
            return red("BILINMEYEN_IBAN")
        if soru is not None and soru.parametreli:
            parametre = g.get("parametre")
            if not isinstance(parametre, int) or not 0 <= parametre < ESIK_UST_SINIR:
                return red("GECERSIZ_PARAMETRE")

        aday: ajan.AjanCevabi | None = None
        for deneme in range(1, OCC_EN_FAZLA + 1):
            try:
                kayit = defter.oku(iban)
            except Exception:
                return red("LEDGER_UNAVAILABLE_FAIL_CLOSED")
            if sorgu_id in kayit["islenen"]:
                return {**kayit["islenen"][sorgu_id], "tekrar": True}  # tam olarak bir kez harcama

            kapi = GateFSM(
                budgets={sahip: butce},
                acts_for={sahip},
                allowed_schemas={k: s.sema for k, s in SORULAR.items()},
                authorized_targets={HEDEF_OKUYUCU},
                replica_id=self.kopya,
            )
            kapi.spent_counters[sahip].increment("defter", kayit["harcanan"])
            if soru is not None and soru.sema and kayit["harcanan"] + math.log2(len(soru.sema)) > butce:
                return red(f"THEOREM1_BUDGET_EXCEEDED:{sahip}", harcanan=kayit["harcanan"])

            if aday is None:  # ajan bir kez çalışır; OCC yeniden denemesinde aynı değer kullanılır
                aday = self._ajan_calistir(soru, iban, g)
                if isinstance(aday, dict):
                    return red(**aday)

            istek = DeclassRequest(
                query_id=sorgu_id,
                label=DLMLabel({sahip: frozenset({sahip})}, integrity="LOW" if soru and soru.llm_ile else "HIGH"),
                schema_name=soru_kimligi,
                candidate_value=aday.deger,
                plan_integrity="LOW" if serbest else "HIGH",  # katalog sorusu güvenilir plan; analistin metni değil
                target_reader=HEDEF_OKUYUCU,
                endorsed=True,
            )
            karar = kapi.step(istek)
            ajan_bilgisi = {"ajan": aday.kaynak, "ajan_ms": aday.gecikme_ms, "cikti_bit_uzunlugu": karar.bit_complexity}
            if not karar.approved:
                if aday.deger and (serbest or karar.reason == "BYZANTINE_INVALID_SCHEMA_VALUE"):
                    # Ham çıktı bankadan çıkmaz; yalnızca kendi loguna yazılır
                    log(self.banka, "ajan şema dışı çıktı üretti", sorgu_id=sorgu_id, ham_cikti=aday.deger[:300])
                return red(karar.reason, **ajan_bilgisi)

            onay = {
                **cevap, **ajan_bilgisi,
                "durum": "ONAY", "deger": karar.emitted_value, "bit": karar.delta_bits,
                "neden": karar.reason, "harcanan": kayit["harcanan"] + karar.delta_bits,
                "etiket": etiket_json(karar.output_label), "occ_deneme": deneme,
            }
            yazildi, _ = defter.dene_isle(iban, kayit["surum"], sorgu_id, karar.delta_bits, onay)
            if yazildi:
                log(self.banka, "cevap açıklandı", sorgu_id=sorgu_id, iban=iban, deger=karar.emitted_value, bit=karar.delta_bits)
                return onay
            with self._sayac_kilidi:
                self.occ_yeniden_deneme += 1
        return red("OCC_YENIDEN_DENEME_SINIRI")

    def _ajan_calistir(self, soru, iban: str, g: dict[str, Any]) -> ajan.AjanCevabi | dict[str, Any]:
        if soru is None:
            return ajan.AjanCevabi("", "YOK", 0)  # kapı onaysız şemayı reddedecek
        kayitlar = self.kayitlar[iban]
        if not soru.llm_ile:
            ust = any(k["tutar_tl"] >= g["parametre"] for k in kayitlar if k["gun_once"] <= 90)
            return ajan.AjanCevabi("evet" if ust else "hayır", "DETERMINISTIK_HESAP", 0)
        try:
            return ajan.degerlendir(soru, kayitlar, "serbest" if not soru.sema else g.get("llm_modu", "sema"))
        except Exception as exc:
            hata = type(exc).__name__
            if isinstance(exc, urllib.error.HTTPError):
                hata = f"HTTP {exc.code}"
                log(self.banka, "Gemini çağrısı başarısız", severity="ERROR", kod=exc.code, govde=exc.read().decode("utf-8", "replace")[:500])
            return {"neden": "AJAN_HATASI", "hata": hata}

    # --- Ağaç: yayını çocuklara ilet, cevapları topla -------------------------------------------
    def bcast(self, g: dict[str, Any]) -> dict[str, Any]:
        if self.ariza:
            time.sleep(float(os.getenv("ARIZA_BEKLEME", "30")))  # çökmüş düğüm: cevap gelmez
            return {"hata": "arıza"}
        self.saat.al(g.get("vc"))
        mesajlar: list[dict[str, Any]] = []
        cocuklar = g.get("cocuklar", [])
        with ThreadPoolExecutor(max_workers=len(cocuklar) + 1) as havuz:
            cocuk_isleri = [havuz.submit(self._cocuga_ilet, c, g) for c in cocuklar]
            kendi = self.kendi_cevabi(g)
            cocuk_sonuclari = [i.result() for i in cocuk_isleri]

        cevaplar = [kendi]
        etiket = etiket_oku(kendi.get("etiket")) if kendi["durum"] == "ONAY" else DLMLabel(policies={}, integrity="HIGH")
        for c in cocuk_sonuclari:
            mesajlar.extend(c["mesajlar"])
            cevaplar.extend(c["cevaplar"])
            etiket = etiket.join(etiket_oku(c.get("etiket")))  # ara düğüm birleşimi: L_A ⊔ L_C

        ebeveyn = g.get("ebeveyn", "KOORD")
        mesajlar.append(mesaj("CONVCAST", self.banka, ebeveyn, self.saat.gonder()))
        return {"banka": self.banka, "cevaplar": cevaplar, "etiket": etiket_json(etiket), "mesajlar": mesajlar, "vc": mesajlar[-1]["vc"]}

    def _cocuga_ilet(self, cocuk: dict[str, Any], g: dict[str, Any]) -> dict[str, Any]:
        return cocuga_ilet(self.banka, self.saat, cocuk, g, self.cocuk_zaman_asimi)

    def durum_ozeti(self) -> dict[str, Any]:
        try:
            harcanan = {iban: self.defter.oku(iban)["harcanan"] for iban in IBANLAR}
        except Exception:
            harcanan = None
        return {
            "banka": self.banka, "kopya": self.kopya, "defter": self.defter.mod, "ajan": ajan.ajan_kaynagi(),
            "butce": self.butce, "harcanan": harcanan, "occ_yeniden_deneme": self.occ_yeniden_deneme,
            "ariza": self.ariza, "vc": dict(self.saat.vc.clock),
        }


def _alt_agac(cocuk: dict[str, Any]) -> list[str]:
    return [cocuk["banka"]] + [b for c in cocuk.get("cocuklar", []) for b in _alt_agac(c)]


def cocuga_ilet(gonderen: str, saat: Saat, cocuk: dict[str, Any], g: dict[str, Any], zaman_asimi: float) -> dict[str, Any]:
    """Bcast_ST adımı: yayını çocuğa yollar, alt ağacın Ccast_ST cevabını döndürür.

    Bağlantı reddedilirse (süreç kapalı) aynı sorgu_id ile bir kez yeniden dener; bu güvenlidir çünkü
    banka defteri sorgu_id'yi hatırlar. Zaman aşımında yeniden denemez: yavaş düğüm mü çökmüş mü bilinemez.
    Cevap gelmezse alt ağaçtaki her banka YANIT_YOK olarak işaretlenir ve hiçbirinin bütçesi harcanmaz.
    """
    ad = cocuk["banka"]
    govde = {**g, "cocuklar": cocuk.get("cocuklar", []), "ebeveyn": gonderen}
    mesajlar = []
    durum = "HATA"
    for deneme in (1, 2):
        vc = saat.gonder()
        govde["vc"] = vc
        gonderim = time.time()
        try:
            sonuc = json_gonder(f"{cocuk['url']}/bcast", govde, zaman_asimi=zaman_asimi)
            mesajlar.append(mesaj("BCAST", gonderen, ad, vc, zaman=gonderim))
            saat.al(sonuc.get("vc"))
            return {**sonuc, "mesajlar": mesajlar + sonuc["mesajlar"]}
        except DugumeUlasilamadi:
            mesajlar.append(mesaj("BCAST", gonderen, ad, vc, "ulaşılamadı", zaman=gonderim))
            if deneme == 1:
                time.sleep(0.3)
                continue
            durum = "ULASILAMADI"
        except DugumZamanAsimi:
            mesajlar.append(mesaj("BCAST", gonderen, ad, vc, "zaman aşımı", zaman=gonderim))
            durum = "ZAMAN_ASIMI"
        except Exception as exc:
            mesajlar.append(mesaj("BCAST", gonderen, ad, vc, "hata", zaman=gonderim))
            durum = f"HATA({type(exc).__name__})"
        break
    log(gonderen, "çocuk düğüm cevap vermedi", sorgu_id=g["sorgu_id"], cocuk=ad, durum=durum, severity="WARNING")
    kayip = [{"banka": b, "durum": "YANIT_YOK", "neden": durum, "bit": 0.0} for b in _alt_agac(cocuk)]
    return {"cevaplar": kayip, "etiket": None, "mesajlar": mesajlar}


def _ariza(d: BankaDurumu, g: dict[str, Any]) -> dict[str, Any]:
    d.ariza = bool(g.get("aktif"))
    log(d.banka, "arıza modu değişti", aktif=d.ariza, severity="WARNING")
    return {"banka": d.banka, "ariza": d.ariza}


def _sifirla(d: BankaDurumu, g: dict[str, Any]) -> dict[str, Any]:
    d.defter.sifirla()
    d.kontrol_defteri.sifirla()
    d.occ_yeniden_deneme = 0
    d.ariza = False
    return d.durum_ozeti()


class BankaHandler(JsonHandler):
    get_rotalari = {"/saglik": lambda d, g: {"durum": "ayakta", "banka": d.banka}, "/durum": lambda d, g: d.durum_ozeti()}
    post_rotalari = {"/bcast": lambda d, g: d.bcast(g), "/yonetim/ariza": _ariza, "/yonetim/sifirla": _sifirla}


def sunucu_olustur(banka: str, port: int, host: str = "0.0.0.0", butce: float | None = None) -> ThreadingHTTPServer:
    sunucu = ThreadingHTTPServer((host, port), type(f"Handler{banka}", (BankaHandler,), {"dugum_adi": banka}))
    sunucu.durum = BankaDurumu(banka, butce if butce is not None else float(os.getenv("BUTCE_BIT", "6")))  # type: ignore[attr-defined]
    sunucu.daemon_threads = True
    return sunucu


def main() -> None:
    ap = argparse.ArgumentParser(description="DLM-Gate v1 banka düğümü")
    ap.add_argument("--banka", default=os.getenv("BANKA", "A"), choices=["A", "B", "C"])
    ap.add_argument("--port", type=int, default=int(os.getenv("PORT", "8101")))
    ap.add_argument("--host", default=os.getenv("HOST", "0.0.0.0"))
    a = ap.parse_args()
    sunucu = sunucu_olustur(a.banka, a.port, a.host)
    d = sunucu.durum  # type: ignore[attr-defined]
    log(a.banka, "banka düğümü başladı", port=a.port, defter=d.defter.mod, ajan=ajan.ajan_kaynagi(), butce=d.butce)
    sunucu.serve_forever()


if __name__ == "__main__":
    main()
