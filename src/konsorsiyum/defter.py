"""Bankanın kendi bit bütçesi defteri: IBAN başına harcanan bit, sürüm numarası ve işlenmiş sorgular.

- Sürüm kontrollü yazma (OCC): okunan sürüm değişmişse yazma reddedilir, çağıran yeniden dener.
- Tam olarak bir kez harcama: sorgu_id deftere aynı işlemde yazılır; aynı sorgu tekrar gelirse
  bütçeden düşülmeden önceki cevap döner (koordinatörün yeniden denemesi çift harcama yapamaz).
- GCP_PROJECT_ID varsa gerçek Firestore; ulaşılamazsa fail-closed (yerel deftere düşülmez).
"""

from __future__ import annotations
import copy
import os
import threading
from typing import Any

Kayit = dict[str, Any]  # {"surum": int, "harcanan": float, "islenen": {sorgu_id: cevap}}


def bos_kayit() -> Kayit:
    return {"surum": 0, "harcanan": 0.0, "islenen": {}}


def surumlu_harca(kayit: Kayit, beklenen_surum: int, sorgu_id: str, bit: float, cevap: dict) -> tuple[bool, Kayit]:
    """Karşılaştır-ve-yaz: kimse araya girmediyse harcamayı ve sorgu_id'yi birlikte işler."""
    if kayit["surum"] != beklenen_surum:
        return False, kayit
    islenen = dict(kayit["islenen"])
    islenen[sorgu_id] = cevap
    return True, {"surum": kayit["surum"] + 1, "harcanan": kayit["harcanan"] + bit, "islenen": islenen}


class YerelDefter:
    mod = "YEREL_BELLEK"

    def __init__(self) -> None:
        self._kilit = threading.Lock()
        self._kayitlar: dict[str, Kayit] = {}

    def oku(self, iban: str) -> Kayit:
        with self._kilit:
            return copy.deepcopy(self._kayitlar.get(iban, bos_kayit()))

    def dene_isle(self, iban: str, beklenen_surum: int, sorgu_id: str, bit: float, cevap: dict) -> tuple[bool, Kayit]:
        with self._kilit:
            ok, yeni = surumlu_harca(self._kayitlar.get(iban, bos_kayit()), beklenen_surum, sorgu_id, bit, cevap)
            if ok:
                self._kayitlar[iban] = yeni
            return ok, copy.deepcopy(yeni)

    def sifirla(self) -> None:
        with self._kilit:
            self._kayitlar.clear()


class FirestoreDefter:
    """Her banka kendi Firestore veritabanında (FIRESTORE_DB) kendi koleksiyonunu tutar; IBAN başına bir belge."""

    mod = "FIRESTORE"

    def __init__(self, banka: str, proje: str, veritabani: str) -> None:
        from google.cloud import firestore  # type: ignore

        self._fs = firestore
        self._istemci = firestore.Client(project=proje, database=veritabani)
        self._koleksiyon = self._istemci.collection(f"defter_banka_{banka.lower()}")
        self.mod = f"FIRESTORE({veritabani})"
        list(self._koleksiyon.limit(1).stream())  # bağlantıyı açılışta sına: başarısızsa fail-closed

    def oku(self, iban: str) -> Kayit:
        belge = self._koleksiyon.document(iban).get()
        return belge.to_dict() if belge.exists else bos_kayit()

    def dene_isle(self, iban: str, beklenen_surum: int, sorgu_id: str, bit: float, cevap: dict) -> tuple[bool, Kayit]:
        ref = self._koleksiyon.document(iban)

        @self._fs.transactional
        def isle(islem) -> tuple[bool, Kayit]:
            belge = ref.get(transaction=islem)
            ok, yeni = surumlu_harca(belge.to_dict() if belge.exists else bos_kayit(), beklenen_surum, sorgu_id, bit, cevap)
            if ok:
                islem.set(ref, yeni)
            return ok, yeni

        return isle(self._istemci.transaction())

    def sifirla(self) -> None:
        for belge in self._koleksiyon.stream():
            belge.reference.delete()


class UlasilamazDefter:
    """Fail-closed: defter okunamıyorsa hiçbir cevap açıklanmaz."""

    def __init__(self, hata: Exception) -> None:
        self.mod = f"FAIL_CLOSED({type(hata).__name__})"
        self._hata = hata

    def oku(self, iban: str) -> Kayit:
        raise RuntimeError("bütçe defterine ulaşılamıyor") from self._hata

    def dene_isle(self, *args: Any) -> tuple[bool, Kayit]:
        raise RuntimeError("bütçe defterine ulaşılamıyor") from self._hata

    def sifirla(self) -> None:
        pass


def defter_olustur(banka: str):
    proje = os.getenv("GCP_PROJECT_ID", "")
    if not proje:
        return YerelDefter()
    try:
        return FirestoreDefter(banka, proje, os.getenv("FIRESTORE_DB", "(default)"))
    except Exception as exc:
        print(f"[defter] Firestore'a bağlanılamadı, banka {banka} hiçbir cevap açıklamayacak: {exc}", flush=True)
        return UlasilamazDefter(exc)
