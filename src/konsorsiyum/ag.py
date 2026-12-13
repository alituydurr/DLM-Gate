"""Düğümler arası HTTP: zaman aşımı, hata sınıflandırma, Cloud Run servisler arası kimlik doğrulama, JSON log."""

from __future__ import annotations
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler
from typing import Any

METADATA_KIMLIK_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity?audience="
)
_kimlik_onbellek: dict[str, tuple[str, float]] = {}


class DugumeUlasilamadi(Exception):
    """Karşı düğüm bağlantıyı reddetti (süreç kapalı): aynı sorgu_id ile güvenle yeniden denenebilir."""


class DugumZamanAsimi(Exception):
    """Karşı düğüm süresinde cevap vermedi: yavaş mı çökmüş mü bilinemez, yeniden denenmez."""


def log(dugum: str, mesaj: str, **alanlar: Any) -> None:
    """Cloud Logging'in anladığı tek satır JSON; sorgu_id ile bir sorgunun tüm düğümlerdeki izi filtrelenir."""
    if os.getenv("LOG_SESSIZ"):
        return
    kayit = {"severity": alanlar.pop("severity", "INFO"), "dugum": dugum, "message": mesaj, **alanlar}
    print(json.dumps(kayit, ensure_ascii=False), file=sys.stdout, flush=True)


def _kimlik_jetonu(hedef_url: str) -> str | None:
    """Cloud Run'da çağrılan servisin adresi için kimlik jetonu (55 dk önbellek); yerelde None."""
    if os.getenv("KIMLIK_DOGRULAMA", "") != "cloudrun":
        return None
    parca = urllib.parse.urlsplit(hedef_url)
    hedef_kitle = f"{parca.scheme}://{parca.netloc}"
    jeton, bitis = _kimlik_onbellek.get(hedef_kitle, ("", 0.0))
    if jeton and time.time() < bitis:
        return jeton
    istek = urllib.request.Request(METADATA_KIMLIK_URL + hedef_kitle, headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(istek, timeout=3) as yanit:
        jeton = yanit.read().decode("utf-8")
    _kimlik_onbellek[hedef_kitle] = (jeton, time.time() + 55 * 60)
    return jeton


def json_gonder(url: str, govde: dict[str, Any] | None = None, zaman_asimi: float = 10.0, yontem: str = "POST") -> dict[str, Any]:
    """JSON isteği gönderir; bağlantı reddi ve zaman aşımını ayrı istisnalarla bildirir."""
    veri = json.dumps(govde or {}, ensure_ascii=False).encode("utf-8") if yontem == "POST" else None
    basliklar = {"Content-Type": "application/json"}
    jeton = _kimlik_jetonu(url)
    if jeton:
        basliklar["Authorization"] = f"Bearer {jeton}"
    istek = urllib.request.Request(url, data=veri, headers=basliklar, method=yontem)
    try:
        with urllib.request.urlopen(istek, timeout=zaman_asimi) as yanit:
            return json.loads(yanit.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code in (502, 503, 504):
            raise DugumeUlasilamadi(f"{url}: HTTP {exc.code}") from exc
        raise
    except (TimeoutError, OSError) as exc:
        neden = getattr(exc, "reason", exc)
        if isinstance(exc, TimeoutError) or isinstance(neden, TimeoutError) or "timed out" in str(exc):
            raise DugumZamanAsimi(f"{url}: {zaman_asimi:.0f} sn içinde cevap yok") from exc
        raise DugumeUlasilamadi(f"{url}: {neden}") from exc


class JsonHandler(BaseHTTPRequestHandler):
    """GET/POST rotalarını tablo ile eşleyen küçük JSON sunucusu tabanı."""

    dugum_adi = "?"
    get_rotalari: dict[str, Any] = {}
    post_rotalari: dict[str, Any] = {}

    def do_GET(self) -> None:
        yol, _, sorgu = self.path.partition("?")
        isleyici = self.get_rotalari.get(yol)
        if isleyici is None:
            return self.json_yaz({"hata": "bulunamadı"}, 404)
        self._calistir(isleyici, dict(urllib.parse.parse_qsl(sorgu)))

    def do_POST(self) -> None:
        isleyici = self.post_rotalari.get(self.path.partition("?")[0])
        if isleyici is None:
            return self.json_yaz({"hata": "bulunamadı"}, 404)
        uzunluk = int(self.headers.get("Content-Length") or 0)
        try:
            govde = json.loads(self.rfile.read(uzunluk) or b"{}")
        except json.JSONDecodeError:
            return self.json_yaz({"hata": "geçersiz JSON"}, 400)
        self._calistir(isleyici, govde)

    def _calistir(self, isleyici: Any, girdi: dict[str, Any]) -> None:
        try:
            sonuc = isleyici(self.server.durum, girdi)  # type: ignore[attr-defined]
        except Exception as exc:
            log(self.dugum_adi, "istek işlenemedi", severity="ERROR", hata=f"{type(exc).__name__}: {exc}")
            return self.json_yaz({"hata": f"{type(exc).__name__}: {exc}"}, 500)
        if isinstance(sonuc, tuple):
            return self.icerik_yaz(*sonuc)
        self.json_yaz(sonuc)

    def json_yaz(self, veri: dict[str, Any], kod: int = 200) -> None:
        self.icerik_yaz(json.dumps(veri, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8", kod)

    def icerik_yaz(self, govde: bytes, tur: str, kod: int = 200) -> None:
        try:
            self.send_response(kod)
            self.send_header("Content-Type", tur)
            self.send_header("Content-Length", str(len(govde)))
            self.end_headers()
            self.wfile.write(govde)
        except (BrokenPipeError, ConnectionResetError):
            pass  # karşı taraf zaman aşımıyla bağlantıyı kapattı

    def log_message(self, format: str, *args: Any) -> None:
        pass
