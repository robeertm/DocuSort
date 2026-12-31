"""FastAPI application for DocuSort's web UI.

The watcher runs in a separate thread (started by main.py). This module
exposes a thin, synchronous HTTP layer over the shared SQLite database
and the inbox / library folders.
"""

from __future__ import annotations

import json
import logging
import shutil
import threading
import time
import uuid
from urllib.parse import quote
from typing import Any
from datetime import datetime
from pathlib import Path

from fastapi import Body, FastAPI, File, Form, HTTPException, Query, Request, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .. import auth as _auth
from ..classifier import Classifier
from ..config import AppSettings, get_api_key, is_configured, load_secrets
from ..db import Database, MODEL_PRICING, LIBRARY_SORT_DEFAULT, LIBRARY_DIR_DEFAULT
from ..kategorien import ist as _kat_ist, name_fuer as _kat_name
from ..i18n import (
    LANGUAGE_NAMES, SUPPORTED, all_translations_for_js, anfrage_sprache, category_label, detect_language, setze_anfrage_sprache,
    subcategory_label, translate, uebersetze_jetzt,
)
from ..providers import PROVIDERS
from .. import __version__


logger = logging.getLogger("docusort.web")


def _http_aus(status: int, exc: BaseException) -> HTTPException:
    """HTTP-Fehler aus einer Ausnahme, deren Text schon uebersetzt ist
    (`_u("err.…")`): der Schluessel reist als `code` mit."""
    text = exc.args[0] if exc.args else ""
    return _SchluesselFehler(status, str(text) if exc.args else str(exc),
                             getattr(text, "code", None))


class _SchluesselFehler(HTTPException):
    """`HTTPException`, die ihren Uebersetzungsschluessel mitfuehrt.

    Der Satz in `detail` ist schon in der Sprache der Anfrage. Der Schluessel
    reist als `code` mit, damit eine Oberflaeche oder ein Skript einen Fehler
    erkennen kann, ohne einen Satz zu vergleichen."""

    def __init__(self, status: int, detail: str, code: str | None):
        super().__init__(status, detail)
        self.code = code


def _http_fehler(status: int, schluessel: str, /, **params) -> _SchluesselFehler:
    """Ein Fehler, den der Benutzer in SEINER Sprache liest.

    🔴 Hier lag der groesste Einzelbefund des Audits: 172 `HTTPException`
    in dieser Datei, VIER davon uebersetzt — und 76 Stellen in den Vorlagen
    zeigen `detail` dem Benutzer unverblumt an. Wer DocuSort auf Italienisch
    benutzte, bekam im Fehlerfall Deutsch oder Englisch.

    🔑 Die Sprache kommt aus der Kontextvariablen, die die Middleware je
    Anfrage setzt — darum braucht kein Handler dafuer ein `request` in der
    Signatur, und darum gibt es keine Ausrede mehr, eine Meldung fest
    hinzuschreiben. `pruefstaende/probe_sprachen.py` laesst auch keine mehr
    durch.

    Meldungen, die eine fremde Ausnahme weitergeben, bekommen einen
    uebersetzten Satz und den Originalgrund als `{grund}` — der Text einer
    Bibliothek laesst sich nicht uebersetzen, der Satz darum herum schon.

    🔴 ZWEI DINGE AN DER BENENNUNG, die das Tor gefunden hat und ich nicht:

    1. Die Funktion hiess `fehler`. In diesem Quelltext gibt es
       `bewegt, fehler = [], []` — eine lokale Liste mit demselben Namen
       macht den Modulnamen fuer die GANZE Funktion unerreichbar, und zwar
       mit `UnboundLocalError` schon vor der Zuweisung. Ein Helfer, der
       ueberall gerufen wird, darf keinen Namen tragen, den jemand als
       Variable benutzen will.

    2. Der Parameter hiess `key`. Aufrufe wie
       `_http_fehler(404, "err.target_unknown", key=key)` — der Rechenort heisst
       nun einmal `key` — sind damit ein Namenskonflikt:
       *got multiple values for argument 'key'*. Darum sind beide Parameter
       jetzt **nur positionell** (`/`): ein `status=` oder `schluessel=` im
       Aufruf landet dann im Platzhalter-Woerterbuch, wo es hingehoert, und
       kann nichts mehr verdecken.
    """
    return _SchluesselFehler(status, uebersetze_jetzt(schluessel, **params), schluessel)
ALLOWED_SUFFIXES = {".pdf", ".jpg", ".jpeg", ".png", ".tif", ".tiff", ".bmp"}


def _fs_shortcuts(settings) -> list[dict]:
    """Quick-jump targets shown above the directory list. Each shortcut is
    only included when it actually exists and is readable — irrelevant entries
    just hide themselves rather than rendering as broken jumps. The library's
    parent directory is included so the user can drop a backup folder right
    next to where the library already lives, without navigating through the
    whole filesystem."""
    home = Path.home()
    candidates: list[tuple[str, str]] = [
        ("Home", str(home)),
    ]

    # Add the library's parent — useful default location for a sibling
    # backup folder. We label it with the parent's basename so the user
    # immediately recognises it as "next to my library".
    try:
        lib_parent = settings.paths.library.parent
        if lib_parent.is_dir() and lib_parent != home:
            candidates.append((lib_parent.name or str(lib_parent), str(lib_parent)))
    except (AttributeError, OSError):
        pass

    candidates += [
        ("/mnt",   "/mnt"),
        ("/media", "/media"),
        ("/tmp",   "/tmp"),
        ("/data",  "/data"),
    ]

    out = []
    seen: set[str] = set()
    for label, path in candidates:
        try:
            p = Path(path)
            if not p.is_dir():
                continue
            if str(p) in seen:
                continue
            seen.add(str(p))
            out.append({"label": label, "path": str(p)})
        except (OSError, PermissionError):
            pass
    return out


def _human_size(n: int | None) -> str:
    if not n:
        return "–"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _eur(usd: float | None) -> str:
    """Convert a USD AI cost into euros. 🔴 NOT a euro formatter — passing
    an amount that is already in euros through this silently shows 93 % of
    it. Use the `money` filter for real euro amounts.

    A missing cost reads as "—", like every other money field: `cost_usd` is
    NULL on rows older than cost tracking, and a formatter that raises takes
    down the page it was only supposed to decorate."""
    if usd is None:
        return "—"
    try:
        # 🔑 Durch _money, nicht per eigenem f-string: auf einer deutschen
        # Seite stand "0.93 €" mit Punkt neben "1.038,47 €" mit Komma —
        # zwei Schreibweisen fuer Geld in derselben Zeile.
        return _money(round(float(usd) * 0.93, 2))
    except (TypeError, ValueError):
        return "—"


def _zahl(value: float | None, stellen: int = 0) -> str:
    """Eine Zahl, deutsch geschrieben: Punkt als Tausender, Komma als Komma.

    🔴 WARUM ES DAS BRAUCHT (05.10.2026)
    In den Vorlagen standen 50 Stellen mit `"%.2f"|format(x)` — Pythons
    Formatierung schreibt `1836.60`: Punkt statt Komma, keine Tausender. Auf
    einer Seite stand damit `1836.60 €`, auf der naechsten `48.720,00 €`. Zwei
    Schreibweisen fuer dieselbe Sache lassen eine Oberflaeche zusammengestueckt
    aussehen — und genau das war sie an der Stelle auch.
    """
    if value is None:
        return "—"
    try:
        text = f"{float(value):,.{stellen}f}"
    except (TypeError, ValueError):
        return "—"
    return text.replace(",", "\x00").replace(".", ",").replace("\x00", ".")


def _css_pct(value: float | None, stellen: int = 1) -> str:
    """Ein Prozentwert fuer eine CSS-Breite — maschinenlesbar, nie deutsch.

    🔴 WARUM ES DAS BRAUCHT (05.10.2026)
    In `finance.html` stand `style="width: {{ x | zahl(1) }}%"`. `_zahl`
    schreibt das Komma deutsch, also stand dort `width: 6,1%` — fuer CSS
    ist das ungueltig, der Browser verwirft die Regel ersatzlos, und das
    Balkenstueck fiel auf die volle Breite seines Kastens zurueck. Ergebnis:
    JEDER Balken des Diagramms „Einnahmen & Ausgaben pro Gehaltsmonat" war
    gleich lang — die Grafik zeigte nichts mehr, sah aber heil aus.

    🔑 Die Lehre: ein Anzeigefilter gehoert nur dorthin, wo ein MENSCH liest.
    Wo eine MASCHINE liest (CSS, SVG-Koordinaten, Formularwerte), braucht es
    einen eigenen Filter — sonst legt die naechste Umstellung den
    Anzeigefilter wieder darueber.
    """
    try:
        z = float(value or 0.0)
    except (TypeError, ValueError):
        z = 0.0
    # Ein Balken darf seinen Kasten nicht verlassen: ueber 100 % wird
    # gedeckelt (Budget-Ueberschreitung faerbt den Balken, statt ihn zu
    # verlaengern), unter 0 % gaebe es ohnehin keine Breite.
    z = max(0.0, min(100.0, z))
    return f"{z:.{stellen}f}"


def _money(value: float | None, stellen: int = 2) -> str:
    """Ein Betrag, der BEREITS in Euro ist — deutsch geschrieben, mit Zeichen."""
    if value is None:
        return "—"
    return _zahl(value, stellen) + " €"


def _usd(usd: float | None) -> str:
    """🔴 A display helper must never take a page down. `cost_usd` is NULL on
    rows that predate cost tracking, and comparing None to a float raised a
    TypeError in the middle of rendering the whole library grid — one old row
    would have blanked the page. The money column above already answers "—"
    for a missing value; this one does too."""
    if usd is None:
        return "—"
    try:
        usd = float(usd)
    except (TypeError, ValueError):
        return "—"
    if usd < 0.01:
        return f"${usd:.4f}"
    return f"${usd:.2f}"


def _coerce_int(v: str | int | None) -> int | None:
    """Treat empty form values as missing. FastAPI's `int | None` rejects
    "" with a 422, but the filter forms emit "" for "all"-style choices —
    coerce here instead of raising."""
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _coerce_float(v: str | float | None) -> float | None:
    """Same idea as _coerce_int, used for amount-min / amount-max filters."""
    if v is None or v == "":
        return None
    try:
        return float(str(v).replace(",", "."))
    except (TypeError, ValueError):
        return None


def _report_to_dict(report) -> dict:
    """Convert an `ImportReport` dataclass into a JSON-friendly dict
    for the upload endpoint. Kept here (rather than as a method)
    because the dataclass lives in finance/csv_import.py and we want
    the API shape decoupled from the importer."""
    return {
        "file_label":       report.file_label,
        "rows_seen":        report.rows_seen,
        "rows_inserted":    report.rows_inserted,
        "rows_duplicate":   report.rows_duplicate,
        "rows_skipped":     report.rows_skipped,
        "rows_invalid":     report.rows_invalid,
        "accounts_touched": report.accounts_touched,
        "period_start":     report.period_start,
        "period_end":       report.period_end,
        "transfers_tagged": report.transfers_tagged,
        "bank":             report.bank,
        "rows_repaired":    getattr(report, "rows_repaired", 0),
        "balance_note":     getattr(report, "balance_note", ""),
        "gaps_filled":      getattr(report, "gaps_filled", 0),
        "synthetic_replaced": getattr(report, "synthetic_replaced", 0),
        "rows_pending":     getattr(report, "rows_pending", 0),
        "pending_moved":    getattr(report, "pending_moved", 0),
        "rows_overlap":     getattr(report, "rows_overlap", 0),
        "statements":       getattr(report, "statements", 0),
        "statements_skipped": getattr(report, "statements_skipped", 0),
        "queued":           False,
        "errors":           report.errors,
    }


def _import_fehler(report, lang: str) -> str:
    """Die Gruende eines Importberichts in der Sprache DES NUTZERS.

    🔴 DocuSort spricht fuenf Sprachen. `report.errors` traegt den englischen
    Wortlaut fuer Protokoll und API; was auf dem Bildschirm steht, muss aber in
    der Sprache stehen, die der Nutzer eingestellt hat — sonst ist ein Grund,
    den er nicht lesen kann, dieselbe Null wie gar kein Grund. Fehlt der
    Schluessel (aeltere Pfade, eine Datenbank-Ausnahme), bleibt der Klartext.
    """
    from ..finance.csv_import import aufloesen
    schluessel = getattr(report, "error_keys", None) or []
    if not schluessel:
        return "; ".join(report.errors)
    return "; ".join(aufloesen(e["key"], e.get("params") or {}, lang)
                     for e in schluessel)


# Per-document long-running jobs (statement / receipt extraction). Process-
# local, in-memory: a request that hits api_extract_statement registers
# itself here so concurrent doc-page reloads can see "Auswertung läuft"
# instead of falling back to the stale "klick Auswerten" prompt. The
# registry is wiped on restart, which is fine — the worst case is a stuck
# entry whose request thread already died, and the cleanup_after grace
# below times those out automatically.
_doc_jobs: dict[int, dict] = {}
_doc_jobs_lock = threading.Lock()
_DOC_JOB_MAX_AGE_S = 30 * 60  # entries older than this are considered orphaned


def _doc_job_start(doc_id: int, kind: str) -> bool:
    """Register a running job for `doc_id`. Returns False if a job is
    already registered for this document — used to short-circuit concurrent
    clicks from refresh-happy users without piling extractions onto the
    same expensive PDF."""
    now = time.time()
    with _doc_jobs_lock:
        existing = _doc_jobs.get(doc_id)
        if existing and (now - existing["started_at"]) < _DOC_JOB_MAX_AGE_S:
            return False
        _doc_jobs[doc_id] = {"kind": kind, "started_at": now}
        return True


def _doc_job_end(doc_id: int) -> None:
    with _doc_jobs_lock:
        _doc_jobs.pop(doc_id, None)


def _doc_job_status(doc_id: int) -> dict | None:
    now = time.time()
    with _doc_jobs_lock:
        j = _doc_jobs.get(doc_id)
        if not j:
            return None
        elapsed = now - j["started_at"]
        if elapsed > _DOC_JOB_MAX_AGE_S:
            # Probably orphaned by a process restart or hard crash. Drop
            # it so the UI doesn't lie about an extraction that no longer
            # has a thread behind it.
            _doc_jobs.pop(doc_id, None)
            return None
        return {
            "kind": j["kind"],
            "started_at": j["started_at"],
            "elapsed_s": elapsed,
            "current_page": j.get("current_page", 0),
            "total_pages":  j.get("total_pages", 0),
        }


# Global single-instance receipt re-extraction job. Started from the
# /analytics page or via the API; the watcher thread iterates all
# Kassenzettel docs and updates the shared status dict so the UI can
# poll progress.
_receipt_reextract_lock = threading.Lock()
_receipt_reextract: dict | None = None
# 🔴 EIN ABZEICHEN, DAS UEBER DEN FALSCHEN TEIL BERICHTET
# Bis 0.75.0 stand auf der Startseite fest „Bridge offline" — auch dann, wenn
# gar keine Bruecke eingestellt war. Nach dem Umzug auf ein lokales Modell
# (`provider: openai_compat`) lief die Einordnung tadellos, und die Seite
# meldete trotzdem rot einen Ausfall. Robert las das als Stoerung; es war eine
# wahre Aussage ueber ein Bauteil, das niemand benutzt.
#
# Darum berichtet das Abzeichen jetzt ueber den EINGESTELLTEN Anbieter und
# sagt, mit wem gesprochen wird.
#
# 🔑 ERREICHBARKEIT KOSTET. Diese Auskunft haengt an einer Seite, die alle zwei
# bis drei Sekunden fragt. Ein Netzaufruf je Abfrage waere ein Dauerfeuer auf
# das Modell. Also:
#   * `bridge`  — weiss es ohne Netz, die Verbindung liegt im Prozess
#   * lokal     — hoechstens alle 60 s wirklich nachgesehen, 2 s Geduld
#   * Wolke     — GAR NICHT geprueft. Niemand pingt Anthropic im Sekundentakt,
#                 nur damit ein Punkt gruen ist. `erreichbar: None` heisst
#                 „nicht nachgesehen" und wird auch so angezeigt — nicht gruen
#                 und nicht rot.
_KI_PROBE = {"zeit": 0.0, "erreichbar": None, "ziel": ""}


def _ki_wolke(provider: str) -> str:
    return {"anthropic": "Anthropic", "openai": "OpenAI",
            "gemini": "Google Gemini"}.get(provider, provider)


def _ki_erreichbar(basis: str) -> bool | None:
    """Antwortet das lokale Modell? Hoechstens einmal pro Minute gefragt."""
    import time as _t
    import urllib.request as _u
    if not basis:
        return None
    jetzt = _t.time()
    if _KI_PROBE["ziel"] == basis and (jetzt - _KI_PROBE["zeit"]) < 60:
        return _KI_PROBE["erreichbar"]
    # 🔑 Die nackte Wurzel, nicht `/v1/…`: ein Ollama ohne Modell antwortet
    #    vorne 200 und auf jede Frage 404 — gefragt ist hier „lebt da etwas",
    #    nicht „kann es rechnen".
    wurzel = basis.rstrip("/")
    for ende in ("/v1", "/v1/"):
        if wurzel.endswith(ende):
            wurzel = wurzel[: -len(ende)]
            break
    try:
        with _u.urlopen(wurzel + "/", timeout=2) as r:
            ok = 200 <= r.status < 500
    except Exception:
        ok = False
    _KI_PROBE.update({"zeit": jetzt, "erreichbar": ok, "ziel": basis})
    return ok


def _ki_lage(settings, bridge_status: dict, classifier: Any = None) -> dict:
    """Wer ist eingestellt, mit wem wird gesprochen, antwortet es?

    🔴 GEFRAGT WIRD DER LAUFENDE KLASSIFIZIERER, NICHT DIE DATEI.
    `settings.ai` traegt die GRUNDEINSTELLUNG — den Rueckfall, wenn kein
    benannter Rechenort passt. Seit es den Umschalter gibt, ist das nicht mehr
    dasselbe wie der Rechner, auf dem gerade gerechnet wird, und diese Stelle
    hat es nie erfahren.

    Gefunden hat das ein Benutzer an zwei Angaben auf EINER Seite: oben stand
    die Adresse aus der config.yaml, unten die des wirklich rechnenden
    Modells, und die Karte daneben meldete einen dritten Namen als gewaehlt.
    Beide Zahlen waren fuer sich richtig und zusammen unbrauchbar — genau die
    Sorte Doppeldeutigkeit, die es nicht geben soll: zwei Stellen, die
    dasselbe behaupten, und keine sagt, welche gilt.

    Der Halter reicht `settings` an das AKTIVE Ziel durch; ein nackter
    Klassifizierer traegt seine eigene. Ohne beides bleibt die
    Grundeinstellung — besser als gar keine Angabe.
    """
    from urllib.parse import urlsplit
    ai = getattr(classifier, "settings", None) or settings.ai
    anbieter = (getattr(ai, "provider", "") or "").strip()
    modell = (getattr(ai, "model", "") or "").strip()
    basis = (getattr(ai, "base_url", "") or "").strip()
    if anbieter == "bridge":
        info = bridge_status.get("info") or {}
        return {"provider": anbieter, "model": info.get("model") or modell,
                "wo": info.get("host") or "", "lokal": True,
                "erreichbar": bool(bridge_status.get("connected"))}
    if anbieter == "openai_compat":
        return {"provider": anbieter, "model": modell,
                "wo": urlsplit(basis).netloc or basis, "lokal": True,
                "erreichbar": _ki_erreichbar(basis)}
    return {"provider": anbieter, "model": modell,
            "wo": _ki_wolke(anbieter), "lokal": False, "erreichbar": None}


def _runtime_von(classifier: Any) -> dict[str, Any]:
    """Frag den Anbieter, wo sein Modell rechnet. Nie werfen — eine Seite ohne
    diese Angabe ist unvollstaendig, eine Seite mit Ausnahme ist kaputt."""
    try:
        p = getattr(classifier, "provider", None)
        if p is None:
            return {"where": "none"}
        return p.runtime()
    except Exception:  # noqa: BLE001
        return {"where": "unknown"}


def create_app(
    settings: AppSettings,
    db: Database,
    classifier: Classifier | None = None,
) -> FastAPI:
    app = FastAPI(title="DocuSort", version=__version__)

    @app.exception_handler(HTTPException)
    async def _fehler_mit_schluessel(request: Request, exc: HTTPException):
        # Wie die Standardantwort, plus `code` (der Uebersetzungsschluessel),
        # wenn der Fehler aus `_http_fehler` stammt.
        body: dict = {"detail": exc.detail}
        code = getattr(exc, "code", None)
        if code:
            body["code"] = code
        # A person who types or follows an address to something that is not
        # there reads a sentence and gets a way back, not raw JSON. Only a
        # page navigation qualifies (GET, Accept names text/html, no htmx);
        # fetch() and the API keep the JSON answer.
        if (request.method == "GET" and "text/html" in request.headers.get("accept", "")
                and not request.headers.get("hx-request")
                and not request.url.path.startswith("/api/")
                and exc.status_code in (403, 404)):
            import html as _html
            lang = anfrage_sprache()
            page = (
                '<!doctype html><html lang="%s"><head><meta charset="utf-8">'
                '<meta name="viewport" content="width=device-width, initial-scale=1">'
                '<title>DocuSort</title><style>'
                'body{margin:0;min-height:100dvh;display:flex;align-items:center;justify-content:center;'
                'font:16px/1.5 system-ui,sans-serif;background:#f4f6f8;color:#1b2430}'
                'main{max-width:28rem;margin:1rem;padding:1.5rem;border-radius:1rem;background:#fff;'
                'box-shadow:0 1px 4px rgba(0,0,0,.12)}a{display:inline-flex;align-items:center;min-height:44px;'
                'padding:0 1.25rem;border-radius:.75rem;background:#075e45;color:#fff;text-decoration:none}'
                '@media(prefers-color-scheme:dark){body{background:#0b1220;color:#e6edf5}'
                'main{background:#141c2b}a{background:#10b981;color:#052e22}}'
                '</style></head><body><main><p>%s</p><a href="/library">%s</a></main></body></html>'
            ) % (_html.escape(lang), _html.escape(str(exc.detail)), _html.escape(translate("nav.library", lang)))
            return HTMLResponse(page, status_code=exc.status_code)
        return JSONResponse(body, status_code=exc.status_code,
                            headers=getattr(exc, "headers", None))
    # 🔑 Einrichtungs-Zettel ueberleben jetzt einen Neustart — seit die Updates
    #    stuendlich kommen, kann einer mitten in eine laufende Einrichtung
    #    fallen, und ein Modell-Download dauert laenger als jede Pause.
    from .. import local_ai as _local_ai
    _local_ai.set_ticket_store(str(Path(settings.config_dir) / "setup_tickets.json"))
    # 🔑 Der Systemsammler laeuft ab hier mit, damit die Startseite sofort einen
    #    Verlauf hat statt einer leeren Flaeche. Ein eigener Faden, taeglich
    #    8640 Messungen -- das kostet nichts und beantwortet die Frage, die die
    #    KI-Kachel NICHT beantwortet: arbeitet die Maschine ueberhaupt?
    from .. import system_stats as _system_stats
    _system_stats.start(settings.paths.inbox, settings.paths.library)
    # 🔑 Und ein Waechter ueber die Rechenorte: ein Rechner, der nicht mehr
    #    antwortet, faellt sonst erst auf, wenn ein Dokument darauf scheitert.
    from .. import ai_targets as _ai_targets_mod
    _ai_targets_mod.starte_waechter(settings)

    def _modell_laeuft_auf(ort: str = "") -> dict[str, Any]:
        """Wo rechnet das Modell — und zwar das, das GERADE die Arbeit
        bekommt. 🔑 Faellt der gewaehlte Rechner aus und die Ampel nennt einen
        anderen, beschreibt diese Zeile den anderen. Sonst stand hier
        „nicht erreichbar" ueber einen Laptop im Hotel, waehrend die NAS
        daneben rechnete."""
        laufend = getattr(getattr(classifier, "ziel", None), "key", "")
        if ort and ort != laufend and hasattr(classifier, "runtime_von"):
            return classifier.runtime_von(ort)
        return _runtime_von(classifier)
    templates_dir = Path(__file__).parent / "templates"
    static_dir = Path(__file__).parent / "static"
    static_dir.mkdir(exist_ok=True)

    templates = Jinja2Templates(directory=str(templates_dir))
    templates.env.filters["human_size"] = _human_size
    templates.env.filters["eur"] = _eur
    templates.env.filters["usd"] = _usd
    templates.env.filters["money"] = _money
    templates.env.filters["zahl"] = _zahl
    templates.env.filters["css_pct"] = _css_pct

    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    # Compression for the library page (1.4 MB of HTML at 5 000 documents
    # before paging, still ~350 KB per page) and the static assets. Only
    # these: ZIP exports and PDF previews are already compressed or served
    # with byte ranges, and gzip would break both.
    from starlette.middleware.gzip import GZipMiddleware

    class _GzipNurFuerSeiten:
        def __init__(self, inner):
            self._plain = inner
            self._gz = GZipMiddleware(inner, minimum_size=1024)

        async def __call__(self, scope, receive, send):
            pfad = scope.get("path", "") if scope["type"] == "http" else ""
            if pfad == "/library" or pfad.startswith("/static/"):
                await self._gz(scope, receive, send)
            else:
                await self._plain(scope, receive, send)

    app.add_middleware(_GzipNurFuerSeiten)

    # ---------- Die Postwache-Kopplung (0.64.0) ----------
    # 🔑 Bei jedem Start: das Konto anlegen oder nachziehen, damit die
    #    Postwache sich anmelden kann, ohne dass jemand etwas eintraegt. Wenn
    #    das schiefgeht, darf es den Start NICHT aufhalten — DocuSort soll
    #    ohne Postwache genauso hochkommen.
    try:
        from .. import postwache as _postwache
        _postwache.konto_sichern(db, settings.config_dir)
    except Exception as exc:                       # noqa: BLE001
        logger.warning("Postwache-Konto konnte nicht gesichert werden: %s", exc)

    # ---------- First-run gate ----------
    # Paths that always work even when the install is unconfigured (the
    # wizard, language switcher, static files, and a few read-only API
    # endpoints the wizard itself calls).
    _setup_open = (
        "/setup", "/static/", "/upload-sw.js",
        "/api/setup/", "/api/settings/", "/api/sync/", "/api/language/",
        "/api/version", "/api/pricing", "/healthz",
    )

    @app.middleware("http")
    async def sprache_der_anfrage(request: Request, call_next):
        """Die Sprache dieser Anfrage festhalten — vor allen anderen Toren.

        🔑 Sie muss ZUERST stehen: auch eine Abweisung aus dem
        Einrichtungs- oder Anmeldetor ist ein Text, den ein Mensch liest.
        Middleware laeuft in umgekehrter Registrierungsreihenfolge, die
        zuletzt registrierte zuerst — darum wird diese hier als erste
        definiert und ist damit die aeusserste.
        """
        marke = setze_anfrage_sprache(_lang(request))
        try:
            return await call_next(request)
        finally:
            # 🔴 Zuruecksetzen, nicht liegenlassen: Kontexte werden
            #    wiederverwendet, und eine haengengebliebene Sprache waere
            #    ein Fehler, der nur bei zwei Benutzern gleichzeitig auffaellt.
            try:
                from ..i18n import _anfrage_sprache
                _anfrage_sprache.reset(marke)
            except Exception:       # noqa: BLE001 — nie die Antwort gefaehrden
                pass

    @app.middleware("http")
    async def first_run_gate(request: Request, call_next):
        path = request.url.path
        if not is_configured(settings) and not any(
            path == p or path.startswith(p) for p in _setup_open
        ):
            # Browsers get a real redirect, JSON callers get 503 so they
            # can show a clean error instead of an HTML page.
            if request.headers.get("accept", "").startswith("application/json"):
                return JSONResponse(
                    {"detail": "DocuSort is not yet configured — open /setup"},
                    status_code=503,
                )
            return RedirectResponse("/setup", status_code=303)
        return await call_next(request)


    # ---------- Authentication & permissions (0.48.0) ----------
    # the owner's rule: he is admin and may do everything; users may add
    # documents but never delete, and never reach the settings.
    # `auth.USER_ALLOW` is an allowlist, so a route added next week is
    # admin-only until someone opens it on purpose.

    _login_fails: dict[str, list[float]] = {}
    _LOGIN_MAX_FAILS = 10
    _LOGIN_WINDOW = 900.0  # seconds

    def _login_blocked(key: str) -> bool:
        now = time.time()
        hits = [t for t in _login_fails.get(key, []) if now - t < _LOGIN_WINDOW]
        _login_fails[key] = hits
        return len(hits) >= _LOGIN_MAX_FAILS

    def _login_failed(key: str) -> None:
        _login_fails.setdefault(key, []).append(time.time())

    def _wants_json(request: Request) -> bool:
        return (request.url.path.startswith("/api/")
                or request.headers.get("accept", "").startswith("application/json"))

    def _deny_html(title: str, body: str, status: int) -> HTMLResponse:
        """Self-contained refusal page.

        Middleware runs before routing, so rendering base.html here would
        mean rebuilding its whole context by hand. A standalone page has
        no such dependency and cannot break when base.html changes.
        """
        return HTMLResponse(
            "<!doctype html><meta charset=utf-8>"
            "<meta name=viewport content='width=device-width,initial-scale=1'>"
            f"<title>{title}</title>"
            "<style>body{font:16px/1.6 system-ui,sans-serif;margin:0;min-height:100vh;"
            "display:grid;place-items:center;background:#0f172a;color:#e2e8f0}"
            ".c{max-width:30rem;padding:2rem;text-align:center}"
            "h1{font-size:1.25rem;margin:0 0 .5rem}p{margin:0 0 1.5rem;color:#94a3b8}"
            "a{color:#38bdf8}</style>"
            f"<div class=c><h1>{title}</h1><p>{body}</p>"
            "<a href='/'>&larr; zurück</a></div>",
            status_code=status,
        )

    def _set_session_cookie(resp, token: str, request: Request) -> None:
        resp.set_cookie(
            _auth.SESSION_COOKIE, token,
            max_age=_auth.SESSION_DAYS * 86400,
            httponly=True,
            samesite="lax",
            # Only mark Secure when the request actually arrived over
            # HTTPS — otherwise a plain-HTTP install could never log in,
            # because the browser would refuse to send the cookie back.
            secure=request.url.scheme == "https",
            path="/",
        )

    @app.middleware("http")
    async def auth_gate(request: Request, call_next):
        path = request.url.path
        request.state.user = None

        if _auth.is_public_path(path):
            return await call_next(request)

        # No administrator yet — an install upgrading from <= 0.47.x lands
        # here. Everything funnels into the claim page so the owner takes
        # ownership before anyone else can.
        if db.admin_count() == 0:
            if _wants_json(request):
                return JSONResponse(
                    {"detail": "DocuSort has no administrator yet — open /setup/admin"},
                    status_code=503,
                )
            return RedirectResponse("/setup/admin", status_code=303)

        token = request.cookies.get(_auth.SESSION_COOKIE, "")
        row = db.session_user(_auth.session_token_hash(token)) if token else None
        if row is None:
            if _wants_json(request):
                return JSONResponse({"detail": "not authenticated"}, status_code=401)
            nxt = request.url.path
            if request.url.query:
                nxt += "?" + request.url.query
            return RedirectResponse(f"/login?next={quote(nxt)}", status_code=303)

        user = _auth.User(
            id=int(row["id"]), username=row["username"],
            display_name=row["display_name"] or "", role=row["role"],
            must_change_password=bool(row["must_change_password"]),
        )
        request.state.user = user

        # A user invited with a one-time password gets nowhere until it
        # is replaced.
        if user.must_change_password and not (
            path == "/konto" or path.startswith("/api/me") or path == "/logout"
        ):
            if _wants_json(request):
                return JSONResponse({"detail": "password change required"}, status_code=403)
            return RedirectResponse("/konto", status_code=303)

        if not _auth.may_access(user, request.method, path):
            logger.info("auth: %s (%s) denied %s %s",
                        user.username, user.role, request.method, path)
            if _wants_json(request):
                return JSONResponse(
                    {"detail": "forbidden — this action is reserved for the administrator"},
                    status_code=403,
                )
            return _deny_html(
                "Kein Zugriff",
                "Dieser Bereich ist dem Administrator vorbehalten.",
                403,
            )
        return await call_next(request)

    def _require_admin(request: Request) -> _auth.User:
        """Guard for handlers. The middleware already refused non-admins
        on admin routes; this is the second lock, so a route that is ever
        mis-listed in the allowlist still cannot be abused."""
        me = getattr(request.state, "user", None)
        if me is None or not me.is_admin:
            raise _http_fehler(403, "err.admin_only")
        return me

    # ----- first-run claim -----
    @app.get("/setup/admin", response_class=HTMLResponse)
    def setup_admin_page(request: Request):
        if db.admin_count() > 0:
            return RedirectResponse("/login", status_code=303)
        return templates.TemplateResponse(
            request, "setup_admin.html", {**base_ctx(request)},
        )

    @app.post("/setup/admin")
    def setup_admin_submit(
        request: Request,
        username: str = Form(...),
        password: str = Form(...),
        password2: str = Form(""),
        display_name: str = Form(""),
    ):
        # Refuse to create a second "first" admin — without this check the
        # claim page would stay open forever.
        if db.admin_count() > 0:
            return RedirectResponse("/login", status_code=303)
        lang = _lang(request)
        err = _auth.username_problem(username) or _auth.password_problem(password)
        if not err and password != password2:
            err = "auth.err.password_mismatch"
        if not err and db.user_by_name(username):
            err = "auth.err.username_taken"
        if err:
            return templates.TemplateResponse(
                request, "setup_admin.html",
                {**base_ctx(request), "error": translate(err, lang),
                 "username": username, "display_name": display_name},
                status_code=400,
            )
        uid = db.user_create(username, _auth.hash_password(password),
                             _auth.ROLE_ADMIN, display_name)
        token = _auth.new_session_token()
        db.session_create(_auth.session_token_hash(token), uid, _auth.SESSION_DAYS,
                          request.headers.get("user-agent", ""))
        db.user_touch_login(uid)
        logger.info("auth: administrator '%s' claimed this install", username)
        resp = RedirectResponse("/", status_code=303)
        _set_session_cookie(resp, token, request)
        return resp

    # ----- login / logout -----
    def _hat_kanal() -> bool:
        from .. import notzugang
        try:
            return notzugang.einmalpasswort_moeglich(db)
        except Exception:      # noqa: BLE001
            return False

    @app.get("/login", response_class=HTMLResponse)
    def login_page(request: Request, next: str = "/"):
        if db.admin_count() == 0:
            return RedirectResponse("/setup/admin", status_code=303)
        token = request.cookies.get(_auth.SESSION_COOKIE, "")
        if token and db.session_user(_auth.session_token_hash(token)):
            return RedirectResponse("/", status_code=303)
        return templates.TemplateResponse(
            request, "login.html",
            {**base_ctx(request), "next": next, "hat_kanal": _hat_kanal()},
        )

    @app.post("/login")
    def login_submit(
        request: Request,
        username: str = Form(...),
        password: str = Form(...),
        next: str = Form("/"),
    ):
        lang = _lang(request)
        key = (username or "").strip().lower()
        if _login_blocked(key):
            return templates.TemplateResponse(
                request, "login.html",
                {**base_ctx(request), "next": next,
                 "error": translate("auth.err.too_many", lang), "username": username,
                 "hat_kanal": _hat_kanal()},
                status_code=429,
            )
        row = db.user_by_name(username or "")
        ok = bool(row) and row["is_active"] and _auth.verify_password(
            password, row["password_hash"] or "")
        if not ok:
            # 🔑 Zweiter Schluessel: ein gueltiges Einmalpasswort. Es wird
            #    ERST hier geprueft — das regulaere Passwort hat immer
            #    Vorrang, und ein abgelaufener oder falscher Code sieht fuer
            #    den Angreifer aus wie jede andere Fehleingabe.
            from .. import notzugang
            try:
                row = notzugang.einmalpasswort_einloesen(
                    db, username or "", password, settings.config_dir)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Einmalpasswort einloesen: %s", exc)
                row = None
            ok = bool(row)
            if ok:
                logger.warning("auth: Anmeldung mit Einmalpasswort fuer '%s'",
                               username)
        if not ok:
            _login_failed(key)
            logger.warning("auth: failed login for '%s' from %s",
                           username, request.client.host if request.client else "?")
            return templates.TemplateResponse(
                request, "login.html",
                {**base_ctx(request), "next": next,
                 "error": translate("auth.err.bad_credentials", lang),
                 "username": username, "hat_kanal": _hat_kanal()},
                status_code=401,
            )
        _login_fails.pop(key, None)
        token = _auth.new_session_token()
        db.session_create(_auth.session_token_hash(token), int(row["id"]),
                          _auth.SESSION_DAYS, request.headers.get("user-agent", ""))
        db.user_touch_login(int(row["id"]))
        # Only ever redirect to a path on this site — an open redirect
        # would turn the login into a phishing hop.
        target = next if next.startswith("/") and not next.startswith("//") else "/"
        resp = RedirectResponse(target, status_code=303)
        _set_session_cookie(resp, token, request)
        return resp

    @app.post("/login/reset")
    def login_reset(request: Request):
        """Ein Einmalpasswort anfordern — ohne angemeldet zu sein.

        🔴 ES WIRD DABEI NICHTS GEAENDERT. Wer das hier drueckt, sperrt
           niemanden aus: das bisherige Passwort gilt weiter, bis jemand den
           Code wirklich benutzt. Deshalb ist der Knopf offen erreichbar.
        🔴 Und er ist begrenzt (eine Anfrage alle zwei Minuten), sonst waere
           er ein Weg, jemandem beliebig viele Nachrichten zu schicken.
        """
        from .. import notzugang
        lang = _lang(request)
        if db.admin_count() == 0:
            raise HTTPException(409, translate("auth.reset.no_account", lang))
        try:
            erg = notzugang.einmalpasswort_anfordern(db, settings.config_dir)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Einmalpasswort: %s", exc)
            raise _http_fehler(500, "err.reset_failed_detail", grund=str(exc)[:200])
        if not erg.get("ok"):
            grund = erg.get("grund")
            if grund == "zu_frueh":
                raise HTTPException(429, translate("auth.reset.too_soon", lang)
                                    .replace("{s}", str(erg.get("warten_s", 0))))
            if grund == "kein_konto":
                raise HTTPException(409, translate("auth.reset.no_account", lang))
            raise HTTPException(502, erg.get("fehler")
                                or translate("auth.reset.failed", lang))
        # 🔑 Nie das Passwort selbst zurueckgeben — nur, WO es angekommen ist.
        logger.info("Einmalpasswort angefordert, Weg: %s", erg.get("weg"))
        return {"ok": True, "weg": erg.get("weg"),
                "kanaele": erg.get("kanaele") or [],
                "dateiname": erg.get("dateiname") or "",
                "benutzer": erg.get("benutzer"),
                "gueltig_min": erg.get("gueltig_min")}

    @app.get("/logout")
    @app.post("/logout")
    def logout(request: Request):
        token = request.cookies.get(_auth.SESSION_COOKIE, "")
        if token:
            db.session_delete(_auth.session_token_hash(token))
        resp = RedirectResponse("/login", status_code=303)
        resp.delete_cookie(_auth.SESSION_COOKIE, path="/")
        return resp

    # ----- own account -----
    @app.get("/konto", response_class=HTMLResponse)
    def account_page(request: Request):
        return templates.TemplateResponse(
            request, "konto.html", {**base_ctx(request)},
        )

    @app.get("/api/me")
    def api_me(request: Request):
        me = getattr(request.state, "user", None)
        if me is None:
            raise _http_fehler(401, "err.not_authenticated")
        return {"id": me.id, "username": me.username, "display_name": me.display_name,
                "role": me.role, "is_admin": me.is_admin,
                "must_change_password": me.must_change_password}

    @app.post("/api/me/password")
    def api_me_password(request: Request, payload: dict = Body(...)):
        me = getattr(request.state, "user", None)
        if me is None:
            raise _http_fehler(401, "err.not_authenticated")
        current = str(payload.get("current") or "")
        new = str(payload.get("new") or "")
        row = db.user_get(me.id)
        # 🔴 Wer hier hingezwungen wurde, darf nicht am alten Passwort
        #    scheitern. `must_change_password` heisst: DocuSort selbst hat
        #    verlangt, dass jetzt ein neues vergeben wird — meist nach einem
        #    Notzugang, bei dem das alte gerade niemand mehr weiss. Dann ist
        #    die bestehende Anmeldung der Nachweis, nicht das alte Wort.
        #    Sonst ist der Rettungsweg eine Tuer in einen Raum ohne Ausgang.
        muss = bool(row and row["must_change_password"])
        if not row or (not muss and not _auth.verify_password(current, row["password_hash"] or "")):
            raise HTTPException(status_code=403,
                                detail=translate("auth.err.current_wrong", _lang(request)))
        problem = _auth.password_problem(new)
        if problem:
            raise HTTPException(status_code=400,
                                detail=translate(problem, _lang(request)))
        db.user_update(me.id, password_hash=_auth.hash_password(new),
                       must_change_password=0)
        # Every other device is logged out, then this one gets a fresh
        # session — a password change has to invalidate what it replaces.
        db.session_delete_for_user(me.id)
        token = _auth.new_session_token()
        db.session_create(_auth.session_token_hash(token), me.id, _auth.SESSION_DAYS,
                          request.headers.get("user-agent", ""))
        resp = JSONResponse({"ok": True})
        _set_session_cookie(resp, token, request)
        return resp

    # ----- user administration -----
    @app.get("/users", response_class=HTMLResponse)
    def users_page(request: Request):
        _require_admin(request)
        return templates.TemplateResponse(
            request, "users.html",
            {**base_ctx(request), "users": db.user_list()},
        )

    @app.get("/api/users")
    def api_users(request: Request):
        _require_admin(request)
        return {"users": db.user_list(), "admins": db.admin_count()}

    @app.post("/api/users")
    def api_user_create(request: Request, payload: dict = Body(...)):
        _require_admin(request)
        lang = _lang(request)
        username = str(payload.get("username") or "").strip()
        password = str(payload.get("password") or "")
        role = str(payload.get("role") or _auth.ROLE_USER)
        display_name = str(payload.get("display_name") or "").strip()
        if role not in _auth.ROLES:
            raise _http_fehler(400, "err.role_unknown")
        problem = _auth.username_problem(username) or _auth.password_problem(password)
        if problem:
            raise HTTPException(status_code=400, detail=translate(problem, lang))
        if db.user_by_name(username):
            raise HTTPException(status_code=409,
                                detail=translate("auth.err.username_taken", lang))
        uid = db.user_create(username, _auth.hash_password(password), role,
                             display_name, must_change=bool(payload.get("must_change", True)))
        logger.info("auth: user '%s' created with role %s", username, role)
        return {"ok": True, "id": uid}

    @app.patch("/api/users/{user_id}")
    def api_user_update(request: Request, user_id: int, payload: dict = Body(...)):
        me = _require_admin(request)
        lang = _lang(request)
        row = db.user_get(user_id)
        if not row:
            raise _http_fehler(404, "err.user_missing")
        fields: dict = {}
        if "display_name" in payload:
            fields["display_name"] = str(payload["display_name"] or "").strip()
        if "role" in payload:
            role = str(payload["role"])
            if role not in _auth.ROLES:
                raise _http_fehler(400, "err.role_unknown")
            fields["role"] = role
        if "is_active" in payload:
            fields["is_active"] = 1 if payload["is_active"] else 0
        if payload.get("password"):
            problem = _auth.password_problem(str(payload["password"]))
            if problem:
                raise HTTPException(status_code=400, detail=translate(problem, lang))
            fields["password_hash"] = _auth.hash_password(str(payload["password"]))
            fields["must_change_password"] = 1 if payload.get("must_change", True) else 0

        # The last active administrator may not demote, disable or lock
        # himself out. Without this the archive becomes unreachable and
        # only a hand-edit of the database gets it back.
        # 🔴 Stand 0.63.0 stand hier `== ROLE_USER`. Mit einem DRITTEN Rang
        #    haette der letzte Admin sich nach „deliver" umtragen koennen und
        #    waere damit an dieser Wand vorbei — kein Admin mehr im Haus. Die
        #    Frage ist nicht „wird er user", sondern „verliert er admin".
        neue_rolle = fields.get("role")
        loses_admin = ((neue_rolle is not None and neue_rolle != _auth.ROLE_ADMIN)
                       or fields.get("is_active") == 0)
        if loses_admin and row["role"] == _auth.ROLE_ADMIN and db.admin_count() <= 1:
            raise HTTPException(status_code=409,
                                detail=translate("auth.err.last_admin", lang))
        db.user_update(user_id, **fields)
        # A changed password, role or activation must end the sessions
        # that were issued under the old state.
        if {"password_hash", "role", "is_active"} & set(fields):
            db.session_delete_for_user(user_id)
            if user_id == me.id and "password_hash" in fields:
                token = _auth.new_session_token()
                db.session_create(_auth.session_token_hash(token), me.id,
                                  _auth.SESSION_DAYS, request.headers.get("user-agent", ""))
                resp = JSONResponse({"ok": True})
                _set_session_cookie(resp, token, request)
                return resp
        return {"ok": True}

    @app.delete("/api/users/{user_id}")
    def api_user_delete(request: Request, user_id: int):
        me = _require_admin(request)
        lang = _lang(request)
        row = db.user_get(user_id)
        if not row:
            raise _http_fehler(404, "err.user_missing")
        if row["role"] == _auth.ROLE_ADMIN and db.admin_count() <= 1:
            raise HTTPException(status_code=409,
                                detail=translate("auth.err.last_admin", lang))
        if user_id == me.id:
            raise HTTPException(status_code=409,
                                detail=translate("auth.err.self_delete", lang))
        db.session_delete_for_user(user_id)
        db.user_delete(user_id)
        logger.info("auth: user '%s' deleted", row["username"])
        return {"ok": True}

    # Serve the upload service worker at root so its default scope is "/".
    # A SW at /static/upload-sw.js would only control /static/*.
    @app.get("/upload-sw.js", include_in_schema=False)
    def upload_sw():
        return FileResponse(
            str(static_dir / "upload-sw.js"),
            media_type="application/javascript",
            headers={
                "Cache-Control": "no-cache, must-revalidate",
                "Service-Worker-Allowed": "/",
            },
        )

    # ---------- Kategorien ----------
    # 🔴 Das waren zwei KONSTANTEN, einmal beim Start aus `categories.yaml`
    #    gelesen. Seit man Kategorien von Hand anlegen kann, ist die Liste
    #    nicht mehr fest — und eine Konstante haette bedeutet: angelegt,
    #    gespeichert, und bis zum naechsten Neustart nirgends zu sehen.
    #    Jetzt fragt jeder Aufruf nach; die Abfrage ist ein kleines SELECT.
    from .. import kategorien as _kat

    def _kategorien(lang: str | None = None) -> list[dict[str, Any]]:
        """Die eingebauten aus der Datei plus die eigenen aus der Datenbank.

        Alphabetisch — und mit `lang` nach dem, was in dieser Sprache
        DASTEHT. Ohne `lang` nach dem gespeicherten Namen; das ist die
        richtige Antwort ueberall dort, wo niemand hinsieht (Pruefung beim
        Speichern, Systemtext des Modells).
        """
        try:
            eigene = db.doc_categories_custom()
        except Exception:
            # 🔴 Nie werfen. Ist die Tabelle noch nicht da (alte Datenbank,
            #    Migration laeuft), gilt die Datei allein — eine Oberflaeche
            #    ohne Kategorien waere schlimmer als eine ohne die eigenen.
            eigene = []
        kats = _kat.zusammen(settings.categories, eigene)
        if lang:
            # 🔴 Der gespeicherte Name ist nicht der gezeigte: `Behoerde`
            #    steht als „Behörde" da und auf Englisch als „Authorities".
            #    Die Reihenfolge gehoert an das, was der Mensch liest.
            kats = _kat.sortiert(
                kats,
                beschriftung=lambda n: category_label(n, lang),
                unterbeschriftung=lambda d, s: subcategory_label(d, s, lang))
        return kats

    def _category_names(lang: str | None = None) -> list[str]:
        return _kat.namen(_kategorien(lang))

    def _subcategory_map(lang: str | None = None) -> dict[str, list[str]]:
        return _kat.unterkategorien(_kategorien(lang))

    def _beispiele_geaendert() -> int:
        """Nach jedem Lernvorgang: allen Klassifizierern die Beispiele geben.

        🔴 Zwilling zu `_kategorien_geaendert`, und aus demselben Grund:
        der Systemtext ist eine Momentaufnahme. Ohne das kennt das Modell die
        gerade gelernte Zuordnung erst nach einem Neustart — und legt
        dasselbe Dokument bis dahin wieder ins Review.

        🔑 Genau HIER wird der Zwischenspeicher des Anbieters einmal
        kalt, und nur hier: beim Lernen, nicht bei jedem Dokument."""
        setzen = getattr(classifier, "setze_beispiele", None)
        if not callable(setzen):
            return 0
        try:
            return int(setzen(db.doc_rule_examples()) or 0)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Gelernte Beispiele nicht an den Klassifizierer "
                           "durchgereicht: %s", exc)
            return 0

    def _kategorien_geaendert() -> int:
        """Nach jeder Aenderung: allen Klassifizierern die neue Liste geben.

        🔴 Ohne das bietet die Oberflaeche sofort eine Kategorie an, die das
        Modell erst nach einem Neustart kennt — und bis dahin als unbekannt
        verwirft. Siehe `Classifier.setze_kategorien`."""
        setzen = getattr(classifier, "setze_kategorien", None)
        if not callable(setzen):
            return 0
        try:
            return int(setzen(_kategorien()) or 0)
        except Exception as exc:
            logger.warning("Kategorienliste nicht an den Klassifizierer "
                           "durchgereicht: %s", exc)
            return 0

    def _lang(request: Request) -> str:
        return detect_language(
            cookie=request.cookies.get("lang"),
            accept_language=request.headers.get("accept-language"),
            default=settings.web.default_language,
        )

    def _cat_labels(lang: str) -> dict[str, str]:
        from ..finance.categories import TX_CATEGORIES
        out = {c: translate(f"finance.cat.{c}", lang) for c in TX_CATEGORIES}
        for c in db.finance_custom_categories():
            out[c["key"]] = c["label"]
        return out

    def _cat_keys(request: Request) -> list[str]:
        """Category keys sorted by their label in the user's language —
        the selects read like an index, `sonstiges` stays last."""
        labels = _cat_labels(_lang(request))
        keys = db.finance_category_keys()
        body = sorted((k for k in keys if k != "sonstiges"), key=lambda k: labels.get(k, k).casefold())
        return body + (["sonstiges"] if "sonstiges" in keys else [])

    def base_ctx(request: Request) -> dict:
        lang = _lang(request)
        # Pre-compute the localised label map for the JS-driven subcategory
        # dropdown — Alpine looks up sub_labels[category][canonical] = label.
        sub_labels = {
            cat: {sub: subcategory_label(cat, sub, lang) for sub in subs}
            for cat, subs in _subcategory_map(lang).items()
        }
        return {
            "request": request,
            "version": __version__,
            # The signed-in user (None while unauthenticated). Templates
            # hide admin-only controls on this; the server still enforces
            # every rule independently in `auth_gate`.
            "me": getattr(request.state, "user", None),
            "categories": _category_names(lang),
            "subcategory_map": _subcategory_map(lang),
            # Beschriftungen fuer die Auswahlfelder, die Alpine aufbaut.
            # `category_label` faellt bei selbst angelegten auf den Namen
            # zurueck — genau richtig, da gibt es nichts zu uebersetzen.
            "category_labels": {n: category_label(n, lang)
                                for n in _category_names(lang)},
            "subcategory_labels": sub_labels,
            "lang": lang,
            "supported_langs": [(code, LANGUAGE_NAMES[code]) for code in SUPPORTED],
            "t": lambda key, **kw: translate(key, lang, **kw),
            "cat": lambda name: category_label(name, lang),
            "sub": lambda parent, name: subcategory_label(parent, name, lang),
            # 🔑 Ein Hinweistext, der eine Kategorie BEIM NAMEN nennt, braucht
            #    zwei Schritte: erst die Rolle zu dem Namen aufloesen, den DIESE
            #    Installation fuehrt („Kontoauszug" oder „Bank statement"), dann
            #    den Namen in die Sprache des Lesers beschriften. Nur der erste
            #    Schritt waere falsch fuer eine deutsche Bibliothek, die jemand
            #    auf Englisch ansieht; nur der zweite waere falsch fuer eine
            #    Installation, in der die Kategorie umbenannt wurde.
            "kat_text": lambda rolle, rueckfall="": category_label(
                _kat_name(_kategorien(lang), rolle, rueckfall), lang),
            "js_translations": all_translations_for_js(lang),
            # Category labels: built-in via i18n, user-defined from the DB.
            "cat_labels": _cat_labels(lang),
            "custom_categories": db.finance_custom_categories(),
        }

    # ---------- Dashboard ----------
    @app.get("/", response_class=HTMLResponse)
    def dashboard(request: Request):
        stats = db.stats()
        recent = db.list_documents(limit=8, order_by="created_at")
        review_count = db.count_documents(status="review")
        # Die Zahl fuer die Kachel — damit der erste Anstrich schon stimmt
        # und nicht erst die naechste Abfrage sie richtigstellt.
        with db._lock:
            duplicate_groups = _duplicate_group_count_ohne_schloss()
        return templates.TemplateResponse(
            request, "dashboard.html",
            {**base_ctx(request), "stats": stats, "recent": recent,
             "review_count": review_count,
             "duplicate_groups": duplicate_groups},
        )

    # ---------- Library ----------
    # Public sort keys the /library UI may request. Anything else falls
    # back to the library's ground order in db.list_documents (whitelist
    # enforced there as well — never interpolate a sort key into SQL).
    _LIBRARY_SORTS = {
        "doc_date", "created_at", "sender", "subject",
        "category", "file_size", "confidence", "page_count", "relevance",
    }

    # ---------- The slice ----------
    # A library view is a SLICE of the archive: what is filtered out, and in
    # which order what is left appears. The user steps into a document from a
    # slice and expects every way back out — the back button, saving an edit,
    # deleting — to land in that same slice again.
    #
    # 🔴 That only holds while exactly ONE place knows what a slice is made
    # of. It used to be spelled out by hand in two templates and ignored
    # altogether by three exits, so opening a document from the 33 under
    # review and then saving or deleting it dropped the visitor into the whole
    # archive. Both templates and both redirects now read the string built
    # here, so a new filter can never again be carried in on the way in and
    # forgotten on the way out.
    _SLICE_FILTERS = ("category", "subcategory", "tag", "status", "year", "q",
                      "doc_from", "doc_to", "scan_from", "scan_to")

    def _slice_qs(werte: dict) -> str:
        """The slice as a query string — '' when it is the plain library.

        Sort and direction are left out while they are the default, so the
        everyday URL stays short and a later change to the ground order
        cannot be contradicted by a stale link."""
        teile = [f"{k}={quote(str(werte[k]))}"
                 for k in _SLICE_FILTERS if werte.get(k)]
        if werte.get("sort") and werte["sort"] != LIBRARY_SORT_DEFAULT:
            teile.append(f"sort={quote(str(werte['sort']))}")
        if werte.get("dir") and werte["dir"] != LIBRARY_DIR_DEFAULT:
            teile.append(f"dir={quote(str(werte['dir']))}")
        if werte.get("trash"):
            teile.append("trash=1")
        return ("?" + "&".join(teile)) if teile else ""

    def _nav_slice(doc: dict, **roh) -> tuple[dict, bool]:
        """The slice a document page was reached through.

        Returns the slice plus whether it actually came from the URL. That
        second answer matters on save: a slice the visitor chose is a place
        to go back to, while a slice this function invented for a bookmarked
        link is not — bouncing someone into a filter they never picked would
        be a third kind of surprise."""
        slice_ = {k: (roh.get(k) or None) for k in _SLICE_FILTERS}
        aus_url = any(slice_.values())
        # A direct visit (notification, bookmark) still gets sibling nav —
        # inside the document's own category and year, which is the smallest
        # honest guess at "documents like this one".
        if not aus_url:
            slice_["category"] = doc.get("category") or None
            d_date = doc.get("doc_date") or ""
            if len(d_date) >= 4 and d_date[:4].isdigit():
                slice_["year"] = d_date[:4]
        sort_key = roh.get("sort") if roh.get("sort") in _LIBRARY_SORTS else LIBRARY_SORT_DEFAULT
        if sort_key == "relevance" and not (slice_.get("q") or "").strip():
            sort_key = LIBRARY_SORT_DEFAULT
        slice_["sort"] = sort_key
        slice_["dir"] = "asc" if (roh.get("dir") or "").lower() == "asc" else "desc"
        slice_["trash"] = "1" if roh.get("trash") else None
        return slice_, aus_url

    _LIBRARY_PAGE = 60

    @app.get("/library", response_class=HTMLResponse)
    def library(
        request: Request,
        category: str | None = Query(None),
        subcategory: str | None = Query(None),
        tag: str | None = Query(None),
        status: str | None = Query(None),
        year: str | None = Query(None),
        q: str | None = Query(None),
        sort: str | None = Query(None),
        dir: str | None = Query(None),
        doc_from: str | None = Query(None),
        doc_to: str | None = Query(None),
        scan_from: str | None = Query(None),
        scan_to: str | None = Query(None),
        trash: bool = Query(False),
        partial: bool = Query(False),
        more: bool = Query(False),
        offset: int = Query(0, ge=0),
    ):
        # The trash lives at /library?trash=1 — a query parameter, which
        # the path allowlist in auth.py cannot express. Deleted documents
        # are the admin's business, so refuse that view here.
        _me_lib = getattr(request.state, "user", None)
        if trash and _me_lib is not None and not _me_lib.is_admin:
            raise _http_fehler(403, "err.admin_only")

        # Sanitise sort + direction here so the template can echo the
        # exact effective values back into its controls. The ground order
        # is "Eingescannt" (newest arrival first) — see LIBRARY_SORT_DEFAULT.
        sort_key = sort if sort in _LIBRARY_SORTS else LIBRARY_SORT_DEFAULT
        # Relevance only makes sense with an active query.
        if sort_key == "relevance" and not (q or "").strip():
            sort_key = LIBRARY_SORT_DEFAULT
        sort_dir = "asc" if (dir or "").lower() == "asc" else "desc"

        such_bericht: dict[str, Any] = {}
        docs = db.list_documents(
            category=category or None, subcategory=subcategory or None,
            tag=tag or None, status=status or None,
            year=year or None, query=q or None, trash=trash,
            order_by=sort_key, sort_dir=sort_dir,
            doc_from=doc_from or None, doc_to=doc_to or None,
            scan_from=scan_from or None, scan_to=scan_to or None,
            limit=_LIBRARY_PAGE + 1, offset=offset, such_bericht=such_bericht,
            light=True,
        )
        # One row more than a page tells us whether another page exists
        # without a second COUNT query over the whole stock.
        mehr_ab = offset + _LIBRARY_PAGE if len(docs) > _LIBRARY_PAGE else None
        docs = docs[:_LIBRARY_PAGE]
        for d in docs:
            _decode_tags(d)
            _fundstelle_auszeichnen(d)
        if more:
            # Follow-up page: cards + the next marker only, no sidebar data.
            years, tree, tags = [], {}, []
        else:
            years = db.distinct_years()
            tree = db.tree()
            tags = db.all_tags(trash=trash)
        tpl = "_cards.html" if more else ("_card_grid.html" if partial else "library.html")
        filter_ctx = {"category": category, "subcategory": subcategory,
                      "tag": tag, "status": status, "year": year, "q": q,
                      "sort": sort_key, "dir": sort_dir,
                      "doc_from": doc_from, "doc_to": doc_to,
                      "scan_from": scan_from, "scan_to": scan_to}
        # 🔑 Nur melden, wenn wirklich gelockert wurde UND etwas gefunden —
        # eine leere Antwort braucht keine Erklaerung, warum sie weit gesucht
        # hat, und eine genaue erst recht nicht.
        such_stufe = such_bericht.get("stufe") or ""
        if not docs or such_stufe == "genau":
            such_stufe = ""
        qs = _slice_qs({**filter_ctx, "trash": trash})
        # 🔴 WHAT GOES IN THE ADDRESS BAR (04.10.2026)
        #
        # Changing a filter is an htmx GET against `/library?partial=1&…`,
        # which answers with the card grid alone. `hx-push-url="true"` put
        # THAT request URL into the browser history — `partial=1` and all.
        # So the browser's own back button (and reload, and restoring the
        # tab) fetched a URL that answers with a bare fragment: no header,
        # no filter bar, no navigation. That is the "back button does odd
        # things".
        #
        # The address bar must always hold the address of a PAGE. This
        # header overrides what htmx would have pushed, and it is the same
        # slice string the cards carry, so the URL you can bookmark, the
        # list the arrow keys walk and the place the back link returns to
        # are one and the same thing.
        kopf = {"HX-Push-Url": f"/library{qs}"} if partial and not more else None
        # Hit count above the list: exact while everything fits on one page,
        # "more than N" otherwise (no COUNT over the whole stock).
        treffer_n = len(docs) if offset == 0 else None
        treffer_mehr = mehr_ab is not None
        # Empty answer: ways out. Single words of a multi-word query, and one
        # link per active filter that drops just that filter.
        such_woerter: list[dict] = []
        filter_loesen: list[dict] = []
        if not docs:
            roh_q = (q or "").strip()
            woerter = []
            for w in roh_q.split():
                if len(w) >= 3 and w.casefold() not in [x.casefold() for x in woerter]:
                    woerter.append(w)
            if len(woerter) >= 2:
                such_woerter = [
                    {"wort": w, "qs": _slice_qs({**filter_ctx, "trash": trash, "q": w})}
                    for w in woerter[:3]]
            filter_loesen = [
                {"key": k, "wert": filter_ctx[k], "qs": _slice_qs(
                    {**filter_ctx, "trash": trash, k: None})}
                for k in _SLICE_FILTERS if k != "q" and filter_ctx.get(k)]
        return templates.TemplateResponse(
            request, tpl,
            {**base_ctx(request), "docs": docs, "years": years, "tree": tree,
             "treffer_n": treffer_n, "treffer_mehr": treffer_mehr,
             "such_woerter": such_woerter, "filter_loesen": filter_loesen,
             "tags": tags, "trash": trash,
             "filter": filter_ctx,
             # An empty answer to a filter is not an empty library: no upload button.
             "gefiltert": any(filter_ctx[k] for k in
                              ("category", "subcategory", "tag", "status", "year", "q",
                               "doc_from", "doc_to", "scan_from", "scan_to")),
             # The cards hand this straight to /document/<id> so the detail
             # page knows which slice the visitor came from.
             "slice_qs": qs,
             "mehr_ab": mehr_ab,
             # The breadcrumb's ✕ removes ONE filter and keeps everything
             # else. Spelled out by hand in the template it kept only the
             # three filters that existed when it was written, so dropping
             # the year silently threw away the sort and both date ranges.
             "slice_ohne": {k: _slice_qs({**filter_ctx, "trash": trash, k: None})
                            for k in _SLICE_FILTERS},
             # Welche Stufe der Suchleiter geantwortet hat ("" = die genaue,
             # darueber sagt die Seite nichts).
             "such_stufe": such_stufe},
            headers=kopf,
        )

    def _decode_tags(doc: dict) -> dict:
        """Add a `tags_list` Python list alongside the raw JSON `tags` string."""
        import json as _json
        try:
            doc["tags_list"] = _json.loads(doc.get("tags") or "[]") or []
        except Exception:
            doc["tags_list"] = []
        return doc

    # ---------- Vorschlaege beim Tippen (v0.91) ----------
    @app.get("/api/vorschlaege")
    def api_vorschlaege(feld: str = Query("sender"), q: str = Query(""),
                        limit: int = Query(8)):
        """Was es schon gibt, waehrend man tippt.

        🔑 WARUM DAS NOETIG IST (05.10.2026)
        Wer ein Dokument aus der Durchsicht von Hand korrigiert, tippt den
        Absender neu — und weiss in dem Moment nicht, wie er beim letzten Mal
        geschrieben wurde. Ein Feld, das waehrend des Tippens zeigt, was es
        schon gibt, beantwortet das, bevor die Frage entsteht.

        Ohne das entstehen Schreibvarianten: „Sparkasse", „Sparkasse Musterstadt",
        „sparkasse" liegen dann als DREI Absender in der Bibliothek, und jede
        Auswertung zerfaellt an ihnen.

        🔴 GEFILTERT WIRD HIER, NICHT IM BROWSER. Die deutsche Umschrift
        (ä→ae) und das Entakzentuieren stehen in `aehnlichkeit.schlicht` —
        EINMAL. Eine zweite Fassung davon in JavaScript waere zwei Regeln, die
        auseinanderlaufen, sobald eine von beiden angefasst wird.
        """
        from ..aehnlichkeit import schlicht as _schlicht
        roh = (q or "").strip()
        limit = max(1, min(int(limit or 8), 25))
        if feld == "tag":
            paare = [(w, n) for w, n in db.all_tags()]
        elif feld == "subcategory":
            # Alle Unterkategorien aller Kategorien, ohne Zaehlung — sie sind
            # eine Auswahl, keine Haeufigkeit.
            paare = [(u, 0) for c in _kategorien()
                     for u in (c.get("subcategories") or [])]
        else:
            paare = db.senders_with_counts()

        gesucht = _schlicht(roh)
        if not gesucht:
            # Ohne Eingabe: die haeufigsten — das ist die nuetzlichste Antwort
            # auf „was gibt es hier ueberhaupt".
            treffer = paare[:limit]
        else:
            vorn, drin = [], []
            for wert, n in paare:
                s = _schlicht(wert)
                if s.startswith(gesucht):
                    vorn.append((wert, n))
                elif gesucht in s:
                    drin.append((wert, n))
            # 🔑 Wer am Anfang passt, steht oben: „spark" meint eher
            # „Sparkasse" als „Autosparkasse".
            treffer = (vorn + drin)[:limit]
        return {"feld": feld, "q": roh,
                "treffer": [{"wert": w, "anzahl": n} for w, n in treffer]}

    def _fundstelle_auszeichnen(doc: dict) -> dict:
        """Die Fundstelle aus der Suche in sichere Auszeichnung wandeln.

        🔑 Die Datenbank liefert den Ausschnitt mit ‹ › um das gefundene Wort.
        Erst wird der ganze Text ENTSCHAERFT (ein Dokument kann alles
        enthalten, auch `<script>`), danach werden genau diese beiden Zeichen
        zu einer Auszeichnung. Andersherum waere es eine Luecke.
        """
        roh = (doc.get("fundstelle") or "").strip()
        if not roh:
            doc["fundstelle_html"] = ""
            return doc
        # 🔑 Nur zeigen, was die Karte nicht ohnehin zeigt. Die Datenbank
        # nimmt die Spalte mit dem besten Treffer — das ist oft der Absender,
        # und der steht zwei Zeilen darueber. „H‹artley› Hardwa…" unter
        # „Hartley Hardware" ist Rauschen, keine Auskunft.
        nackt = roh.replace("\u2039", "").replace("\u203a", "").replace("…", "").strip()
        schon = " ".join(str(doc.get(f) or "") for f in ("sender", "subject", "filename"))
        if nackt and nackt.casefold() in schon.casefold():
            doc["fundstelle_html"] = ""
            return doc
        from markupsafe import Markup, escape
        sicher = str(escape(roh))
        sicher = (sicher.replace("\u2039", '<mark class="bg-amber-500/25 text-amber-100 rounded px-0.5">')
                        .replace("\u203a", "</mark>"))
        doc["fundstelle_html"] = Markup(sicher)
        return doc

    # ---------- Document detail ----------
    @app.get("/document/{doc_id}", response_class=HTMLResponse)
    def document_detail(
        request: Request,
        doc_id: int,
        # Sibling-nav filters: when the user clicked through from
        # /library?category=Kontoauszug&year=2026 the link forwards
        # those query params here, so ←/→ keys can step through the
        # same filtered slice instead of jumping randomly across the
        # whole archive.
        category: str | None = Query(None),
        subcategory: str | None = Query(None),
        tag: str | None = Query(None),
        status: str | None = Query(None),
        year: str | None = Query(None),
        q: str | None = Query(None),
        # Sort and date ranges belong to the slice too: the arrow keys walk
        # the same order the grid showed, not a second one of their own.
        sort: str | None = Query(None),
        dir: str | None = Query(None),
        doc_from: str | None = Query(None),
        doc_to: str | None = Query(None),
        scan_from: str | None = Query(None),
        scan_to: str | None = Query(None),
        trash: bool = Query(False),
    ):
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        if doc.get("category") == "_csv_container":
            # The per-account CSV-import container is not a document: send
            # the visitor to that account's bookings instead of a page that
            # tries to load a PDF that never existed.
            acc = db._conn.execute(
                "SELECT account_id FROM statements WHERE doc_id = ? LIMIT 1", (doc_id,)
            ).fetchone()
            target = f"/transactions?account_id={acc['account_id']}" if acc and acc["account_id"] else "/transactions"
            return RedirectResponse(target, status_code=302)
        _decode_tags(doc)
        nav_filters, aus_url = _nav_slice(
            doc, category=category, subcategory=subcategory, tag=tag,
            status=status, year=year, q=q, sort=sort, dir=dir,
            doc_from=doc_from, doc_to=doc_to,
            scan_from=scan_from, scan_to=scan_to, trash=trash,
        )
        siblings = db.siblings_of(
            doc_id,
            category=nav_filters["category"],
            subcategory=nav_filters["subcategory"],
            tag=nav_filters["tag"],
            status=nav_filters["status"],
            year=nav_filters["year"],
            query=nav_filters["q"],
            trash=trash,
            order_by=nav_filters["sort"], sort_dir=nav_filters["dir"],
            doc_from=nav_filters["doc_from"], doc_to=nav_filters["doc_to"],
            scan_from=nav_filters["scan_from"], scan_to=nav_filters["scan_to"],
        )
        receipt = db.get_receipt(doc_id) if _kat_ist(doc.get("category"), "kassenzettel") else None
        # Statement card surfaces for Kontoauszug AND any legacy Bank
        # document (the classifier picked Bank for actual statements
        # before v0.13.0, sometimes with subcategory=Konto, sometimes
        # without — depending on which categories.yaml was active at
        # the time). Either way the user gets the manual "extract"
        # button and the privacy preview. Non-statement Bank docs (a
        # contract, a Wertpapier-Abrechnung, …) just return zero
        # transactions on extract — wasted LLM call but not harmful.
        # 🔴 Rollen, keine Woerter — englisch heissen sie „Bank statement" und
        # „Bank" (kategorien.ROLLEN).
        is_statement_candidate = any(_kat_ist(doc.get("category"), r)
                                     for r in ("kontoauszug", "bank"))
        statement = db.get_statement(doc_id) if is_statement_candidate else None
        # 🔴 MEINE EIGENE KARTE AUS 1.0.0 HAT GELOGEN. Sie sagte bei jedem
        #    Auszug ohne eigenen Datensatz „keine einzige Buchung gelesen" —
        #    und am echten Archiv gemessen traf das auf 12 Dokumente zu, deren
        #    Auszug sehr wohl in den Finanzen steht: aus einer ZWEITEN KOPIE
        #    derselben Datei importiert. Der Importeur hatte voellig recht,
        #    den Zeitraum nicht doppelt anzulegen; die Karte machte daraus
        #    eine Fehlermeldung und schickte den Leser auf eine falsche
        #    Faehrte (mich eingeschlossen).
        #
        # 🔑 Drei Lagen, drei Saetze: hier eingelesen — anderswo schon
        #    drin — oder wirklich nicht lesbar.
        statement_woanders = None
        if is_statement_candidate and statement is None:
            statement_woanders = _auszug_schon_woanders(doc)
        from ..receipts import SHOP_TYPES, ITEM_CATEGORIES, PAYMENT_METHODS
        from ..finance.categories import TX_CATEGORIES, TX_TYPES
        return templates.TemplateResponse(
            request, "document.html",
            {**base_ctx(request), "doc": doc, "receipt": receipt,
             "statement": statement,
             "statement_woanders": statement_woanders,
             "datei_fehlt": not doc.get("library_path") or not path_is_file(doc["library_path"]),
             "payment": db.deadline_payment(doc_id),
             "is_statement_candidate": is_statement_candidate,
             "ai_provider": _aktiver_anbieter(),
             "shop_types": list(SHOP_TYPES),
             "item_categories": list(ITEM_CATEGORIES),
             "payment_methods": list(PAYMENT_METHODS),
             "tx_categories": _cat_keys(request),
             "tx_types":      list(TX_TYPES),
             "siblings":      siblings,
             "nav_filters":   nav_filters,
             # Every exit from this page — back, save, delete — appends this.
             "slice_qs":      _slice_qs(nav_filters)},
        )

    def _auszug_schon_woanders(doc: dict) -> dict | None:
        """Steht dieser Auszug schon in den Finanzen — nur an einem anderen
        Dokument?

        Dasselbe Blatt kommt zweimal in die Bibliothek (erneut geladen, aus
        zwei Quellen), und der Importeur nimmt zu Recht nur eines: derselbe
        Zeitraum desselben Kontos wird nicht doppelt gebucht. Fuer das
        zweite Dokument heisst das NICHT „unlesbar", sondern „schon drin".

        Gefragt wird genau das, was der Importeur fragt — sonst erzaehlte
        die Seite wieder etwas anderes als die Wirklichkeit.
        """
        text = doc.get("extracted_text") or ""
        if not text:
            return None
        try:
            from ..finance.pdf_statement import parse_statement_text, known_counterparties
            st = parse_statement_text(text, known_names=known_counterparties(db))
        except Exception:        # noqa: BLE001 — eine Auskunft, kein Arbeitsschritt
            return None
        if st is None or not st.account_iban:
            return None
        with db._lock:
            konto = db._conn.execute(
                "SELECT id FROM accounts WHERE iban = ?", (st.account_iban,)).fetchone()
            if not konto:
                return None
            treffer = db._conn.execute(
                "SELECT id, doc_id, period_start, period_end FROM statements "
                " WHERE account_id = ? AND period_start = ? AND period_end = ?"
                "   AND opening_balance IS NOT NULL",
                (int(konto["id"]), st.opening_date, st.closing_date)).fetchone()
            if not treffer:
                return None
            anzahl = db._conn.execute(
                "SELECT COUNT(*) n FROM transactions WHERE statement_id = ?",
                (int(treffer["id"]),)).fetchone()["n"]
        return {"doc_id": treffer["doc_id"], "von": treffer["period_start"],
                "bis": treffer["period_end"], "transactions": int(anzahl)}

    def path_is_file(p: str) -> bool:
        try:
            return Path(p).is_file()
        except OSError:
            return False

    @app.get("/document/{doc_id}/file")
    def document_file(doc_id: int, download: bool = False):
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        # CSV-import container stubs have no file (library_path ''), and
        # Path('') is '.', which exists → FileResponse on a directory → 500.
        if not doc.get("library_path") or not path_is_file(doc["library_path"]):
            raise _http_fehler(404, "err.file_missing")
        path = Path(doc["library_path"])
        headers = {}
        if download:
            headers["Content-Disposition"] = f'attachment; filename="{path.name}"'
        media = "application/pdf" if path.suffix.lower() == ".pdf" else "application/octet-stream"
        return FileResponse(path, media_type=media, headers=headers)

    @app.get("/document/{doc_id}/fundstellen")
    def document_fundstellen(doc_id: int, q: str = Query("")):
        """Wo im PDF das gesuchte Wort steht — Seite und Rechteck.

        🔑 Die Suche findet ein Dokument an seinem INHALT; danach steht man vor
        einem zwanzigseitigen Bescheid. Diese Auskunft sagt, wo die Stelle ist,
        damit die Seite sie gelb hinterlegen kann.
        """
        from ..fundstellen import finde
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        pfad = doc.get("library_path") or ""
        if not pfad or not path_is_file(pfad) or not pfad.lower().endswith(".pdf"):
            return {"verfuegbar": False, "seiten": 0, "treffer": []}
        return finde(Path(pfad), q or "")

    @app.get("/document/{doc_id}/page.png")
    def document_page_png(doc_id: int, p: int = 1, w: int = 0):
        """Eine Seite des Dokuments als Bild.

        🔴 Der Grund: iOS-Safari ignoriert `#view=Fit` in einem iframe und
        zeigt die Seite in Originalgröße — sichtbar war die linke obere
        Ecke. Ein Bild mit `width: 100%` passt dagegen immer. Siehe
        `docusort/preview.py`.
        """
        from ..preview import render_page, DEFAULT_WIDTH
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        if not doc.get("library_path") or not path_is_file(doc["library_path"]):
            raise _http_fehler(404, "err.file_missing")
        # Die Datenbank kennt ihren wirklichen Ort; `settings.paths.db`
        # kann auf ein Verzeichnis zeigen, das es hier gar nicht gibt.
        img = render_page(Path(doc["library_path"]), Path(getattr(db, "path", settings.paths.db)),
                          page=p, width=w or DEFAULT_WIDTH)
        if not img:
            # Kein Poppler, verschlüsselt oder kaputt — die Seite fällt
            # dann auf den eingebetteten Betrachter zurück.
            raise _http_fehler(404, "err.no_preview")
        return FileResponse(img, media_type="image/png",
                            headers={"Cache-Control": "private, max-age=86400"})

    @app.post("/document/{doc_id}/edit")
    def edit_document(
        doc_id: int,
        # The slice rides along in the form's action URL, so saving returns
        # the visitor to the list they were working through.
        f_category: str | None = Query(None, alias="category"),
        f_subcategory: str | None = Query(None, alias="subcategory"),
        f_tag: str | None = Query(None, alias="tag"),
        f_status: str | None = Query(None, alias="status"),
        f_year: str | None = Query(None, alias="year"),
        f_q: str | None = Query(None, alias="q"),
        f_sort: str | None = Query(None, alias="sort"),
        f_dir: str | None = Query(None, alias="dir"),
        f_doc_from: str | None = Query(None, alias="doc_from"),
        f_doc_to: str | None = Query(None, alias="doc_to"),
        f_scan_from: str | None = Query(None, alias="scan_from"),
        f_scan_to: str | None = Query(None, alias="scan_to"),
        f_trash: bool = Query(False, alias="trash"),
        category: str = Form(...),
        subcategory: str = Form(""),
        tags: str = Form(""),
        doc_date: str = Form(""),
        sender: str = Form(""),
        subject: str = Form(""),
        due_date: str = Form(""),
        due_kind: str = Form(""),
        # 🔴 NICHT VORGEKREUZT, und das ist der ganze Punkt. Bei den
        #    Finanzen stand ein vorgekreuztes „merken" unter der Tabelle und
        #    machte aus jeder Zuweisung eine Regel fuer den ganzen Zahler:
        #    305 Regeln, 2738 umgefaerbte Buchungen. `Form(False)` heisst:
        #    ohne Haken passiert genau das, was der Nutzer sieht — dieses
        #    eine Dokument.
        merken: bool = Form(False),
        merkmal: str = Form(""),
    ):
        from ..organizer import target_path
        from ..finance.dates import normalise_date

        if category not in _category_names():
            raise _http_fehler(400, "err.cat_unknown", name=category)
        allowed_subs = _subcategory_map().get(category, [])
        sub = subcategory.strip()
        if sub and sub not in allowed_subs:
            raise _http_fehler(400, "err.subcat_unknown", sub=sub, name=category)

        # tags: comma-separated text → cleaned list of <=3 lowercase short labels
        tag_list: list[str] = []
        seen: set[str] = set()
        for raw in tags.split(","):
            t = raw.strip().lower()
            if t and t not in seen and len(t) <= 32:
                tag_list.append(t)
                seen.add(t)
            if len(tag_list) >= 8:
                break

        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        if doc.get("deleted_at"):
            raise _http_fehler(400, "err.doc_in_trash")

        old_path = Path(doc["library_path"])
        if not old_path.exists():
            raise _http_fehler(404, "err.file_missing")

        new_path = target_path(
            settings.paths.library,
            doc_date or doc["created_at"][:10],
            category, sender.strip(), subject.strip(),
            settings.filename_template,
            settings.max_filename_length,
            old_path.suffix,
            subcategory=sub,
            current_path=old_path,
        )
        if new_path != old_path:
            shutil.move(str(old_path), str(new_path))

        # Deadline: normalise the entered date; an empty field clears it.
        clean_due = normalise_date(due_date.strip()) if due_date.strip() else ""
        clean_due_kind = due_kind.strip().lower()
        if clean_due_kind not in ("zahlung", "kuendigung"):
            clean_due_kind = ""
        if not clean_due:
            clean_due_kind = ""

        db.update_metadata(
            doc_id,
            category=category,
            subcategory=sub,
            tags=tag_list,
            doc_date=doc_date,
            sender=sender.strip(),
            subject=subject.strip(),
            filename=new_path.name,
            library_path=str(new_path),
            due_date=clean_due,
            due_kind=clean_due_kind,
        )
        logger.info("Edited doc %d -> %s (sub=%s tags=%s)",
                    doc_id, new_path.name, sub, tag_list)

        # 🔑 Und jetzt, nur wenn der Nutzer es ausdruecklich wollte:
        #    lernen. Bis hierher war eine Zuordnung von Hand genau das —
        #    diese eine Zeile, und sonst nichts; derselbe Bericht kam morgen
        #    wieder und wurde wieder geraten.
        #
        # 🔴 NICHTS WIRKT RUECKWIRKEND. Die Regel gilt fuer KUENFTIGE
        #    Dokumente; was abgelegt ist, bleibt liegen, wo es liegt.
        if merken:
            try:
                auszug = " ".join(((db.get(doc_id) or {}).get("extracted_text")
                                   or "")[:1200].split())[:600]
                rid = db.doc_rule_upsert(
                    category=category, subcategory=sub,
                    match_value=merkmal.strip(),
                    sender=sender.strip(), subject=subject.strip(),
                    tags=tag_list, beispiel_text=auszug,
                    source="user", sample_name=new_path.name, doc_id=doc_id,
                )
                hart = len(db._dr_norm(merkmal)) >= 4  # noqa: SLF001
                logger.info("Gelernt aus doc %d: Regel #%s (%s), Ziel %s/%s",
                            doc_id, rid, "mit Merkmal" if hart else "nur Beispiel",
                            category, sub or "-")
                _beispiele_geaendert()
            except Exception as exc:  # noqa: BLE001
                # 🔴 Das Dokument ist schon gespeichert. Ein Fehlschlag
                #    beim Lernen darf die Ablage nicht zurueckdrehen.
                logger.warning("Lernen aus doc %d fehlgeschlagen: %s", doc_id, exc)

        # Where to land. The edit just set the status to 'filed' and may have
        # moved the document to another category, so it can have left the very
        # slice the visitor is working through — which is the normal case when
        # clearing the review list. Staying on a document that is no longer in
        # the list would leave the arrow keys dead and the counter blank, so
        # hand the visitor back to the list instead; it is now one shorter.
        # A slice this app invented for a bookmarked link is not a place to
        # send anybody, hence `aus_url`.
        slice_, aus_url = _nav_slice(
            db.get(doc_id) or {},
            category=f_category, subcategory=f_subcategory, tag=f_tag,
            status=f_status, year=f_year, q=f_q, sort=f_sort, dir=f_dir,
            doc_from=f_doc_from, doc_to=f_doc_to,
            scan_from=f_scan_from, scan_to=f_scan_to, trash=f_trash,
        )
        if not aus_url:
            return RedirectResponse(f"/document/{doc_id}", status_code=303)
        qs = _slice_qs(slice_)
        drin = db.siblings_of(
            doc_id,
            category=slice_["category"], subcategory=slice_["subcategory"],
            tag=slice_["tag"], status=slice_["status"], year=slice_["year"],
            query=slice_["q"], trash=f_trash,
            order_by=slice_["sort"], sort_dir=slice_["dir"],
            doc_from=slice_["doc_from"], doc_to=slice_["doc_to"],
            scan_from=slice_["scan_from"], scan_to=slice_["scan_to"],
        )
        if drin.get("position") is None:
            return RedirectResponse(f"/library{qs}", status_code=303)
        return RedirectResponse(f"/document/{doc_id}{qs}", status_code=303)

    # ---------- Upload ----------
    @app.get("/upload", response_class=HTMLResponse)
    def upload_page(request: Request):
        # Upload is the ONE place: documents, receipts, Kontoauszug-PDFs and
        # bank CSVs all go in here. The only thing the page cannot decide by
        # itself is which account a CSV without its own IBAN belongs to
        # (N26, comdirect) — so it gets the account list and asks inline.
        me = getattr(request.state, "user", None)
        accounts: list[dict] = []
        if me is not None and me.is_admin:
            for a in db.list_accounts():
                iban = str(a.get("iban") or "")
                if not iban or iban.startswith("CARD-"):
                    continue
                accounts.append({
                    "iban": iban,
                    "label": f"{a.get('bank_name') or '?'} ···{iban[-4:]}",
                })
        return templates.TemplateResponse(
            request, "upload.html",
            {**base_ctx(request), "upload_accounts": accounts},
        )

    @app.post("/upload")
    async def upload_file(request: Request,
                          files: list[UploadFile] = File(...),
                          account_iban: str = Form("")):
        saved = []
        rejected = []
        imported = []
        for up in files:
            suffix = Path(up.filename or "").suffix.lower()

            # A bank CSV dropped here goes straight into the finances
            # instead of being refused. the owner asked for "egal wo" — the
            # upload page and the finance page should both work, so the
            # file type decides the route, not the page.
            if suffix == ".csv":
                from ..finance.csv_import import import_csv
                data = up.file.read()
                try:
                    rep = import_csv(db, data, file_label=up.filename or "",
                                     account_iban_hint=account_iban.strip())
                    # 🔴 import_csv reports a missing own IBAN through
                    # `report.errors`, NOT by raising — a file from N26 or
                    # comdirect would otherwise look like a clean import
                    # that silently stored nothing.
                    if rep.errors:
                        # 🔴 `hint_iban` NUR, wenn die fehlende eigene IBAN
                        #    wirklich der Grund war. Vorher stand hier fest
                        #    `True` — ein unbekannter Spaltenkopf oder eine
                        #    Datei, aus der keine einzige Zeile lesbar war, kam
                        #    beim Nutzer als „nennt kein Konto“ an, und der
                        #    echte Grund wurde dabei verworfen. Genau so sieht
                        #    „laedt nicht ein“ aus: es passiert etwas, aber
                        #    nichts davon stimmt.
                        # 🔴 DER GANZE BERICHT, nicht drei Felder. Vorher wurde
                        #    hier ein Minimal-Woerterbuch gebaut und alles andere
                        #    verworfen — wie viele Zeilen gelesen, wie viele
                        #    verworfen, welche Bank. Genau die Zahlen braucht
                        #    aber, wer am Telefon erklaeren soll, was los ist.
                        imported.append({
                            **_report_to_dict(rep),
                            "file_label": up.filename or "",
                            "error": _import_fehler(rep, _lang(request)),
                            "hint_iban": bool(getattr(rep, "needs_account_iban", False)),
                        })
                        logger.warning("CSV-Upload %s nicht eingelesen: %s",
                                       up.filename, rep.errors)
                    else:
                        imported.append(_report_to_dict(rep))
                        logger.info("Uploaded CSV %s -> %d Buchungen",
                                    up.filename, rep.rows_inserted)
                except Exception as exc:  # noqa: BLE001
                    # Hier ist der Importeur wirklich gestolpert — die fehlende
                    # eigene IBAN meldet er ueber `report.errors`, nicht durch
                    # eine Ausnahme. Also den echten Text zeigen und NICHT nach
                    # der Konto-IBAN fragen, die hier nichts heilt.
                    imported.append({
                        "file_label": up.filename or "",
                        "error": f"{type(exc).__name__}: {exc}",
                        "hint_iban": False,
                    })
                    logger.warning("CSV-Upload %s fehlgeschlagen: %s", up.filename, exc)
                continue

            if suffix not in ALLOWED_SUFFIXES:
                rejected.append(up.filename)
                continue

            stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            unique = uuid.uuid4().hex[:6]
            safe_name = f"{stamp}-{unique}{suffix}"
            target = settings.paths.inbox / safe_name
            with target.open("wb") as f:
                shutil.copyfileobj(up.file, f)
            saved.append({"inbox_name": safe_name, "original_name": up.filename})
            logger.info("Uploaded %s -> %s", up.filename, safe_name)

        return {"saved": saved, "rejected": rejected, "imported": imported}

    @app.get("/api/status/{inbox_name}")
    def upload_status(inbox_name: str):
        """Tell a caller whether the pipeline is done with a given file.

        🔴 THIS LIST IS A CONTRACT, AND IT WAS WRONG. It named `done`, which
        this endpoint never returns — the value comes straight from the
        document row, and there it is `filed`. `duplicate` was listed but easy
        to miss. A machine client written against this text waited for states
        that cannot occur and sat out its own timeout on *every* document:
        measured on one install, 60 minutes each, for a batch of 128. The
        upload page had it right all along, because it was written against the
        running system rather than against this paragraph.

        Still running — keep polling:
          queued     — file still sits in inbox/, waiting for stable size
          processing — file still in inbox/ and has been there >5s (OCR running)

        Finished — stop polling:
          filed      — classified and filed, doc_id + category returned
          review     — classified with low confidence, doc_id returned
          failed     — OCR or classification failed, doc_id returned
          duplicate  — SHA256 matched an existing document

        Neither:
          unknown    — not in inbox and not in the DB. 🔴 Briefly normal right
                       after an upload: the file has left the inbox and the row
                       is not written yet. Treat it as finished only if it
                       persists, never on the first sighting.
        """
        inbox_file = settings.paths.inbox / inbox_name
        if inbox_file.exists():
            age = datetime.now().timestamp() - inbox_file.stat().st_mtime
            return {"status": "processing" if age > settings.stable_seconds else "queued"}

        # Not in inbox → search DB by original_name (matches the safe_name we wrote)
        d = db.find_by_original_name(inbox_name)
        if d:
            return {
                # 🔑 Straight from the row — filed | review | failed | duplicate.
                #    NOT "done": that word appears nowhere in the pipeline.
                "status": d["status"],
                "doc_id": d["id"],
                "category": d["category"],
                "confidence": d["confidence"],
                "cost_usd": d["cost_usd"],
            }
        return {"status": "unknown"}

    # ---------- JSON stats (for the cost chart) ----------
    @app.get("/api/stats")
    def api_stats():
        return db.stats()

    @app.get("/api/pricing")
    def api_pricing():
        return {
            "models": {
                prefix: {"input_per_mtok": inp, "output_per_mtok": out}
                for prefix, (inp, out) in MODEL_PRICING.items()
            }
        }

    # ---------- Language ----------
    @app.post("/api/language/{lang}")
    def set_language(lang: str):
        if lang not in SUPPORTED:
            raise _http_fehler(400, "err.lang_unsupported", lang=lang)
        resp = JSONResponse({"lang": lang})
        # one-year cookie; SameSite=Lax plays nice with the PR-style
        # navigation the UI does after switching language.
        resp.set_cookie(
            "lang", lang, max_age=365 * 24 * 3600,
            samesite="lax", httponly=False, path="/",
        )
        return resp

    # ---------- Receipts (Kassenzettel) ----------
    @app.get("/analytics", response_class=HTMLResponse)
    def analytics_page(
        request: Request,
        shop_type: str | None = Query(None),
        start: str | None = Query(None),
        end: str | None = Query(None),
        q: str | None = Query(None),
    ):
        from ..receipts import SHOP_TYPES, ITEM_CATEGORIES
        summary  = db.receipt_summary()
        monthly  = db.receipt_monthly(months=12)
        receipts = db.receipts_list(shop_type=shop_type, start=start, end=end, limit=50)
        items    = db.receipt_items_search(query=q, shop_type=shop_type,
                                            start=start, end=end, limit=200)
        top      = db.top_items(limit=15)
        # v0.55: Wurde der Kassenzettel auf dem Konto wiedergefunden? Wenn
        # nicht — und der Zeitraum ist eingelesen — war es Bargeld, und
        # Bargeld lässt sich hier einer Kategorie zuordnen.
        pay = db.receipt_payment_overview(start=start or "", end=end or "")
        return templates.TemplateResponse(
            request, "analytics.html",
            {**base_ctx(request),
             "summary": summary, "monthly": monthly, "pay": pay,
             "tx_categories": _cat_keys(request),
             "cat_labels": _cat_labels(_lang(request)),
             "receipts": receipts, "items": items, "top_items": top,
             "shop_types": list(SHOP_TYPES),
             "item_categories": list(ITEM_CATEGORIES),
             "filter": {"shop_type": shop_type, "start": start, "end": end, "q": q}},
        )

    @app.post("/api/receipts/{receipt_id}/cash-category")
    def api_receipt_cash_category(receipt_id: int, payload: dict = Body(default={})):
        """Kategorie für einen bar bezahlten Kassenzettel setzen (leer = weg)."""
        cat = str((payload or {}).get("category") or "").strip()
        known = set(db.finance_category_keys())
        if cat and cat not in known:
            raise _http_fehler(400, "err.cat_unknown", name=cat)
        if not db.receipt_set_cash_category(receipt_id, cat):
            raise _http_fehler(404, "err.receipt_missing")
        return {"ok": True, "category": cat}

    @app.get("/api/receipts/stats")
    def api_receipts_stats():
        return {
            "summary": db.receipt_summary(),
            "monthly": db.receipt_monthly(months=12),
            "top_items": db.top_items(limit=15),
        }

    @app.get("/api/receipts/items")
    def api_receipts_items(
        q: str | None = Query(None),
        item_category: str | None = Query(None),
        shop_type: str | None = Query(None),
        start: str | None = Query(None),
        end: str | None = Query(None),
        limit: int = Query(200),
    ):
        return {"items": db.receipt_items_search(
            query=q, item_category=item_category, shop_type=shop_type,
            start=start, end=end, limit=limit,
        )}

    @app.post("/api/receipts/reextract")
    def api_reextract_receipts(force: bool = Query(True)):
        """Start a background job that re-runs the receipt extractor on
        every Kassenzettel doc (force=True) or only on those without a
        receipt row yet (force=False). Single-instance: returns 409 if a
        run is already in flight. Poll /api/receipts/reextract/status."""
        if classifier is None:
            raise _http_fehler(503, "err.ai_setup_first")
        global _receipt_reextract
        with _receipt_reextract_lock:
            if _receipt_reextract is not None and _receipt_reextract.get("running"):
                raise _http_fehler(409, "err.receipt_busy")
            _receipt_reextract = {
                "running": True,
                "force": bool(force),
                "started_at": time.time(),
                "current": 0,
                "total": 0,
                "ok": 0,
                "failed": 0,
                "last_doc_id": None,
                "last_shop": None,
                "last_error": None,
                "finished_at": None,
            }

        def _progress(idx: int, total: int, doc_id: int, receipt, error):
            with _receipt_reextract_lock:
                if _receipt_reextract is None:
                    return
                _receipt_reextract["current"] = idx
                _receipt_reextract["total"] = total
                _receipt_reextract["last_doc_id"] = doc_id
                if error is not None:
                    _receipt_reextract["failed"] += 1
                    _receipt_reextract["last_error"] = error[:200]
                else:
                    _receipt_reextract["ok"] += 1
                    if receipt is not None:
                        _receipt_reextract["last_shop"] = receipt.shop_name

        def _run():
            global _receipt_reextract
            try:
                from ..receipts import backfill_receipts
                backfill_receipts(
                    settings, db, classifier,
                    dry_run=False, force=force, progress_cb=_progress,
                )
            except Exception as exc:
                logger.exception("Receipt re-extract job crashed")
                with _receipt_reextract_lock:
                    if _receipt_reextract is not None:
                        _receipt_reextract["last_error"] = str(exc)[:200]
            finally:
                with _receipt_reextract_lock:
                    if _receipt_reextract is not None:
                        _receipt_reextract["running"] = False
                        _receipt_reextract["finished_at"] = time.time()

        threading.Thread(target=_run, name="receipt-reextract", daemon=True).start()
        return {"started": True, "force": bool(force)}

    @app.get("/api/receipts/reextract/status")
    def api_reextract_receipts_status():
        with _receipt_reextract_lock:
            if _receipt_reextract is None:
                return {"running": False, "started": False}
            return dict(_receipt_reextract)

    @app.get("/api/receipts/salvage/scan")
    def api_receipts_salvage_scan(limit: int = Query(200)):
        """Scan misclassified docs (Rechnungen, Sonstiges, …) for ones
        that look like Kassenzettel based on OCR signals — Bon-Nr.,
        Terminal-ID, ZU ZAHLEN, etc. No LLM call. The frontend shows
        the list and asks the user to confirm a bulk promotion."""
        from ..receipts_salvage import scan_misclassified
        candidates = scan_misclassified(db, limit=limit)
        return {"candidates": candidates, "count": len(candidates)}

    @app.get("/api/document/{doc_id}/merkmal")
    def api_document_merkmal(doc_id: int):
        """Welches Textstueck taugt als Merkmal — und wen wuerde es treffen?

        🔑 Die Messung findet Kandidaten, entschieden wird von einem
        Menschen: der Vorschlag steht im Feld und ist aenderbar, die
        Alternativen stehen mit ihrer Reichweite daneben. Dieselbe Haltung
        wie in `aehnlichkeit.py`, wo aus genau diesem Grund nichts
        automatisch zusammengelegt wird.
        """
        if not db.get(doc_id):
            raise _http_fehler(404, "err.doc_missing")
        v = db.doc_rule_vorschlag(doc_id)
        kand = v.get("kandidaten") or []
        return {
            "vorschlag": (kand[0]["merkmal"] if kand else ""),
            "kandidaten": kand[:8],
            "grund": v.get("grund") or "",
            "grenze": v.get("grenze", 0),
            "dokumente_mit_text": v.get("dokumente_mit_text", 0),
        }

    @app.get("/api/doc-rules")
    def api_doc_rules():
        """Alle gelernten Zuordnungen. Verwalter-Sache — siehe `auth.py`."""
        regeln = db.doc_rules_list()
        return {
            "rules": regeln,
            # Getrennt gezaehlt, weil beides etwas anderes tut: eine Regel
            # ENTSCHEIDET ohne KI, ein Beispiel BELEHRT sie nur.
            "mit_merkmal": sum(1 for r in regeln if r.get("match_value")),
            "nur_beispiel": sum(1 for r in regeln if not r.get("match_value")),
        }

    @app.post("/api/doc-rules/{rule_id}/enabled")
    async def api_doc_rule_enabled(rule_id: int, request: Request):
        """Eine gelernte Zuordnung ab- oder wieder anschalten (Verwalter).

        Abgeschaltet heisst: sie entscheidet nichts mehr und belehrt die KI
        nicht mehr. Bereits abgelegte Dokumente bleiben unberuehrt."""
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        wert = (payload or {}).get("enabled", True)
        wert = bool(wert) if not isinstance(wert, str) else wert.lower() not in ("0", "false", "no")
        if not db.doc_rule_set_enabled(rule_id, wert):
            raise _http_fehler(404, "err.rule_missing")
        _beispiele_geaendert()
        return {"ok": True, "id": rule_id, "enabled": wert}

    @app.delete("/api/doc-rules/{rule_id}")
    def api_doc_rule_delete(rule_id: int):
        """Eine gelernte Zuordnung zuruecknehmen.

        🔑 Es bleibt bei den Dokumenten, die sie schon abgelegt hat —
        die liegen richtig, ein Mensch hat es so entschieden. Weg ist nur die
        Wirkung auf KUENFTIGE Dokumente, und das ist die Umkehrung dessen,
        was das Anlegen getan hat."""
        if not db.doc_rule_delete(rule_id):
            raise _http_fehler(404, "err.rule_missing")
        _beispiele_geaendert()
        return {"ok": True, "deleted": rule_id}

    @app.get("/api/document/{doc_id}/diagnostics")
    def api_document_diagnostics(doc_id: int):
        """Diagnostic dump for one doc — used to figure out why a bon
        wasn't picked up by the salvage banner or why receipt extraction
        produced 0 items. No mutations, no LLM calls."""
        from ..receipts_salvage import (
            text_looks_like_kassenzettel,
            _INVOICE_BLOCKERS,
            _PROMOTABLE_CATEGORIES,
        )
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        text = doc.get("extracted_text") or ""
        is_receipt, signals = text_looks_like_kassenzettel(text)
        blockers_hit = [
            i for i, rx in enumerate(_INVOICE_BLOCKERS) if rx.search(text or "")
        ]
        receipt = db.get_receipt(doc_id)
        items = receipt.get("items", []) if receipt else []
        return {
            "doc_id":            doc_id,
            "category":          doc.get("category"),
            "subcategory":       doc.get("subcategory") or "",
            "status":            doc.get("status"),
            "filename":          doc.get("filename"),
            "library_path":      doc.get("library_path"),
            "deleted_at":        doc.get("deleted_at"),
            "ocr_chars":         len(text),
            "ocr_preview":       text[:1500] if text else "",
            "matched_signals":   signals,
            "signal_count":      len(signals),
            "invoice_blockers_hit": len(blockers_hit),
            "salvage_eligible":  is_receipt and doc.get("category") in _PROMOTABLE_CATEGORIES,
            "salvage_would_promote": is_receipt,
            "salvage_promotable_categories": list(_PROMOTABLE_CATEGORIES),
            "receipt_exists":    receipt is not None,
            "receipt_items":     len(items),
            "receipt_total":     receipt.get("total_amount") if receipt else None,
            "receipt_shop":      receipt.get("shop_name") if receipt else None,
        }

    @app.post("/api/receipts/salvage/promote")
    def api_receipts_salvage_promote(payload: dict = Body(...)):
        """Accept a list of doc IDs the user reviewed and confirmed,
        bulk-update their category to Kassenzettel with status='review'
        so the user double-checks each one. Receipt extraction is NOT
        kicked off automatically — that's a separate user action so the
        token cost is explicit."""
        from ..receipts_salvage import promote_to_kassenzettel
        raw_ids = payload.get("doc_ids") or []
        doc_ids: list[int] = []
        for v in raw_ids:
            try:
                doc_ids.append(int(v))
            except (TypeError, ValueError):
                continue
        if not doc_ids:
            raise _http_fehler(400, "err.doc_ids_list")
        return promote_to_kassenzettel(db, doc_ids)

    @app.post("/api/document/{doc_id}/receipt/extract")
    def api_extract_receipt(doc_id: int):
        if classifier is None:
            raise _http_fehler(503, "err.ai_setup_first")
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        text = doc.get("extracted_text") or ""
        if not text:
            raise _http_fehler(400, "err.no_text_stored")
        if not _doc_job_start(doc_id, "receipt"):
            raise _http_fehler(409, "err.extract_busy")
        try:
            from ..receipts import ReceiptExtractor
            # 🔴 Anbieter UND Modell aus DERSELBEN Quelle, siehe
            #    `ai_targets.aktive_ai`.
            from ..ai_targets import aktive_ai, aufgaben_anbieter
            extractor = ReceiptExtractor(
                aufgaben_anbieter(classifier),
                aktive_ai(classifier, settings.ai).model,
                max_text_chars=settings.ai.max_text_chars,
                holder_names=settings.finance.holder_names,
                pseudonymize=settings.finance.pseudonymize,
            )
            try:
                r = extractor.extract(text)
            except Exception as exc:
                logger.exception("Receipt extract failed for %d", doc_id)
                raise _http_fehler(500, "err.extract_failed", grund=exc)
            db.upsert_receipt(
                doc_id,
                shop_name=r.shop_name, shop_type=r.shop_type,
                payment_method=r.payment_method, total_amount=r.total_amount,
                currency=r.currency,
                receipt_date=r.receipt_date or doc.get("doc_date") or "",
                items=[i.as_dict() for i in r.items],
                extra_json=r.raw_response,
            )
            return {"ok": True, "items": len(r.items),
                    "total": r.total_amount, "shop": r.shop_name}
        finally:
            _doc_job_end(doc_id)

    @app.patch("/api/document/{doc_id}/receipt")
    def api_patch_receipt(doc_id: int, payload: dict):
        """Manual edit: header fields + full items list, atomic replace.

        The frontend always submits the whole list (no per-row PATCH) so we
        keep line ordering deterministic and avoid drift between client and
        server. OCR errors on totals or item names get fixed here without
        a re-extract round trip."""
        from ..receipts import SHOP_TYPES, ITEM_CATEGORIES, PAYMENT_METHODS
        if not db.get(doc_id):
            raise _http_fehler(404, "err.doc_missing")

        def _opt_float(value, name):
            if value in (None, ""):
                return None
            try:
                return float(value)
            except (TypeError, ValueError):
                raise _http_fehler(400, "err.not_a_number", feld=name)

        shop_name = (payload.get("shop_name") or "").strip()[:200]
        shop_type = (payload.get("shop_type") or "").strip().lower()
        if shop_type and shop_type not in SHOP_TYPES:
            raise _http_fehler(400, "err.shop_type_oneof", werte=list(SHOP_TYPES))
        payment_method = (payload.get("payment_method") or "").strip().lower()
        if payment_method and payment_method not in PAYMENT_METHODS:
            raise _http_fehler(400, "err.payment_oneof", werte=list(PAYMENT_METHODS))
        total_amount = _opt_float(payload.get("total_amount"), "total_amount")
        currency = (payload.get("currency") or "EUR").strip()[:8] or "EUR"
        receipt_date = (payload.get("receipt_date") or "").strip()[:10]

        raw_items = payload.get("items") or []
        if not isinstance(raw_items, list):
            raise _http_fehler(400, "err.items_list")
        items = []
        for idx, it in enumerate(raw_items):
            if not isinstance(it, dict):
                raise _http_fehler(400, "err.item_object", nr=idx)
            name = (it.get("name") or "").strip()[:200]
            if not name:
                continue   # skip blank rows silently
            cat = (it.get("item_category") or "").strip().lower()
            if cat and cat not in ITEM_CATEGORIES:
                raise _http_fehler(400, "err.item_cat_oneof", werte=list(ITEM_CATEGORIES))
            items.append({
                "name": name,
                "quantity":     _opt_float(it.get("quantity"),    f"items[{idx}].quantity"),
                "unit_price":   _opt_float(it.get("unit_price"),  f"items[{idx}].unit_price"),
                "total_price":  _opt_float(it.get("total_price"), f"items[{idx}].total_price"),
                "item_category": cat,
            })

        db.upsert_receipt(
            doc_id,
            shop_name=shop_name, shop_type=shop_type,
            payment_method=payment_method, total_amount=total_amount,
            currency=currency, receipt_date=receipt_date,
            items=items, extra_json="manual_edit",
        )
        return {"ok": True, "items": len(items), "total": total_amount}

    # ---------- Monats-Ausgaben dashboard ----------
    # Localised month names, indexed 1..12. Kept here rather than relying on
    # the platform locale (the container ships without German locales), so
    # "2026-08" renders as "August 2026" regardless of host settings.
    _MONTH_NAMES = {
        "de": ["", "Januar", "Februar", "März", "April", "Mai", "Juni", "Juli",
               "August", "September", "Oktober", "November", "Dezember"],
        "en": ["", "January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"],
    }

    def _month_label(ym: str, lang: str) -> str:
        """'2026-08' → 'August 2026' (localised, EN fallback)."""
        try:
            y, m = ym.split("-")
            names = _MONTH_NAMES.get(lang, _MONTH_NAMES["en"])
            return f"{names[int(m)]} {y}"
        except (ValueError, IndexError, KeyError):
            return ym

    def _dmy(iso: str, lang: str = "de") -> str:
        """ISO date in the reading order of the chosen language: 23.11.2026
        (de), 23/11/2026 (fr, es, it), 11/23/2026 (en) — the same order the
        amounts and the chart labels already follow (DS_LOCALE)."""
        if not iso or len(iso) < 10:
            return iso
        d, m, y = iso[8:10], iso[5:7], iso[0:4]
        if lang == "en":
            return f"{m}/{d}/{y}"
        if lang in ("fr", "es", "it"):
            return f"{d}/{m}/{y}"
        return f"{d}.{m}.{y}"

    # Die Zeitraum-Arten, die /ausgaben schneiden kann. `salary` bleibt die
    # Vorgabe — der Gehaltsmonat ist die Frage, die taeglich zaehlt. Die
    # uebrigen beantworten laengere Fragen („was hat 2025 gekostet").
    _SPAN_MODES = ("salary", "calendar", "months", "year", "range")

    def _spending_data(request: Request, month: str | None, mode: str | None,
                       account_ids: list[int] | None = None, *,
                       months: int | None = None, year: int | None = None,
                       start: str | None = None, end: str | None = None,
                       include_special: bool = False) -> dict:
        """Everything /ausgaben shows, as JSON — the page renders it with
        Alpine and refetches after a re-categorisation."""
        from datetime import date as _dt
        from ..finance.periods import window_series
        lang = _lang(request)
        mode = (mode or "").lower()
        if mode not in _SPAN_MODES:
            mode = "salary"
        heute = _dt.today().isoformat()
        periods = None
        windows = None
        span = {"kind": mode, "months": int(months or 12), "year": int(year or 0),
                "start": start or "", "end": end or ""}

        if mode in ("months", "year", "range"):
            if mode == "months":
                windows = window_series("months", months=span["months"], today=heute)
            elif mode == "year":
                jahre = db.finance_available_periods().get("years") or []
                j = span["year"] or (int(jahre[0]) if jahre else _dt.today().year)
                span["year"] = j
                windows = window_series("year", year=j, today=heute)
            else:
                windows = window_series("range", start=span["start"],
                                        end=span["end"], today=heute)
            # 🔴 Ein leerer Zeitraum ist keine Ansicht. Ein unvollstaendiges
            #    Von–Bis faellt auf den Gehaltsmonat zurueck, statt eine
            #    leere Seite zu zeigen, die wie „keine Buchungen" aussieht.
            if not windows:
                mode = "salary"
                span["kind"] = "salary"
            else:
                # Gewaehlt ist das juengste Fenster — es sei denn, es ist
                # ausdruecklich ein aelteres gewaehlt. Sonst koennte man die
                # „12 Monate davor" nie ansehen.
                _wkeys = [w["key"] for w in windows]
                month = month if month in _wkeys else windows[0]["key"]

        if mode == "salary":
            fin = settings.finance
            periods = db.finance_salary_periods(
                salary_match=fin.salary_match, anchor_day=fin.period_anchor_day,
                monthly_budget=fin.monthly_budget, today=heute,
            )
            if not periods:
                mode = "calendar"
                span["kind"] = "calendar"
        data = db.finance_spend_by_category(month=month, periods=periods,
                                            windows=windows,
                                            account_ids=account_ids,
                                            include_special=include_special)
        data["span"] = span

        def _label(key: str, a: str, b: str) -> str:
            if not key:
                return ""
            if data["mode"] == "calendar":
                return _month_label(key, lang)
            # Ein volles Kalenderjahr sagt man als Jahr, nicht als zwei Daten.
            if a and b and a[4:] == "-01-01" and b[4:] == "-12-31" and a[:4] == b[:4]:
                return a[:4]
            return f"{_dmy(a, lang)} – {_dmy(b, lang)}"

        month_options = []
        if data["mode"] == "salary":
            for p in reversed(periods or []):
                month_options.append({"key": p["start"], "label": f"{_dmy(p['start'], lang)} – {_dmy(p['end'], lang)}"
                                      + (" · " + translate("finance.periods.now", lang) if p.get("is_current") else "")})
        elif data["mode"] == "range":
            for w in (windows or []):
                month_options.append({"key": w["key"], "label": _label(w["key"], w["start"], w["end"])})
        else:
            month_options = [{"key": m, "label": _month_label(m, lang)} for m in data["months"]]
        # Welche Jahre hat das Archiv ueberhaupt? Die Jahresauswahl soll nur
        # anbieten, wozu es Buchungen gibt.
        try:
            data["years"] = [str(y) for y in (db.finance_available_periods().get("years") or [])]
        except Exception as exc:  # noqa: BLE001
            logger.warning("available years failed: %s", exc)
            data["years"] = []
        data["month_label"] = _label(data["month"], data["range_start"], data["range_end"])
        data["prev_month_label"] = _label(data["prev_month"], data["prev_range_start"], data["prev_range_end"])
        data["range_label"] = f"{_dmy(data['range_start'], lang)} – {_dmy(data['range_end'], lang)}" if data.get("range_start") else ""
        data["month_options"] = month_options
        data["labels"] = _cat_labels(lang)
        data["cats"] = _cat_keys(request)
        # Spar-Spiel: die Wertung des gezeigten Zeitraums UND die
        # Bestenliste über alle — beide aus derselben Funktion, damit
        # Karte und Liste nicht auseinanderlaufen können.
        from ..finance.game import score_days
        data["game"] = score_days(data.get("days") or [],
                                  float(data.get("income_total") or 0.0))
        try:
            ranking = db.finance_game_ranking(periods=periods, account_ids=account_ids)
        except Exception as exc:  # noqa: BLE001
            logger.warning("game ranking failed: %s", exc)
            ranking = []
        for r in ranking:
            r["label"] = _label(r["key"], r["start"], r["end"])
        data["ranking"] = ranking
        # Welche Konten gibt es, und welche sind gerade gewählt? Die Seite
        # zeigt beides, damit eine gefilterte Zahl nie wie eine Gesamtzahl
        # aussieht.
        data["accounts"] = db.account_picks(account_ids)
        data["accounts_filtered"] = bool(account_ids) and any(
            not a["selected"] for a in data["accounts"])
        return data

    def _span_args(months, year, start, end, sonder) -> dict:
        """Die Zeitraum-Angaben aus der Adresse — an EINER Stelle gelesen,
        damit Seite, JSON und PDF nie verschieden rechnen."""
        return {
            "months": _coerce_int(months) or None,
            "year": _coerce_int(year) or None,
            "start": (start or "").strip()[:10] or None,
            "end": (end or "").strip()[:10] or None,
            # 🔑 Nur fuer die Ansicht, nichts wird gespeichert: der Schalter
            #    steht in der Adresse. Ein Link bleibt damit das, was er
            #    zeigt — auch wenn ihn jemand weitergibt oder als Lesezeichen
            #    ablegt.
            "include_special": (sonder or "").lower() in ("1", "mit", "true", "ja", "yes"),
        }

    @app.get("/api/ausgaben/data")
    def api_spending_data(request: Request, month: str | None = Query(None),
                          mode: str | None = Query(None),
                          accounts: list[int] = Query(default=[]),
                          months: str | None = Query(None),
                          year: str | None = Query(None),
                          start: str | None = Query(None),
                          end: str | None = Query(None),
                          sonder: str | None = Query(None)):
        return _spending_data(request, month, mode, accounts or None,
                              **_span_args(months, year, start, end, sonder))

    @app.get("/ausgaben", response_class=HTMLResponse)
    def spending_page(request: Request, month: str | None = Query(None),
                      mode: str | None = Query(None),
                      accounts: list[int] = Query(default=[]),
                      months: str | None = Query(None),
                      year: str | None = Query(None),
                      start: str | None = Query(None),
                      end: str | None = Query(None),
                      sonder: str | None = Query(None)):
        """Spending of one month by transaction category — the same
        categories as the explorer, so every re-categorisation shows up
        here at once. `mode` = 'salary' (default, Gehalt bis Gehalt) or
        'calendar'. See db.finance_spend_by_category."""
        from ..finance.classify import SOURCE_LABELS
        data = _spending_data(request, month, mode, accounts or None,
                              **_span_args(months, year, start, end, sonder))
        summary = db.finance_summary()
        has_data = bool(db.list_accounts()) and summary.get("tx_count", 0) > 0
        # „wieviel darf ich noch ausgeben" — dieselben Zahlen wie der
        # Budget-Wecker auf /finance, NICHT eine zweite Rechnung daneben.
        # Der Wecker kennt nur den laufenden Gehaltsmonat; deckt sich der
        # gewählte Zeitraum damit, wird er hier gezeigt, sonst nichts.
        budget_period = None
        try:
            fin = settings.finance
            periods = db.finance_salary_periods(
                salary_match=fin.salary_match,
                anchor_day=fin.period_anchor_day,
                monthly_budget=fin.monthly_budget,
                today=datetime.now().date().isoformat(),
            )
            cur = periods[-1] if periods else None
            if (cur and cur.get("is_current") and cur.get("start") == data.get("range_start")
                    and not data.get("accounts_filtered")):
                budget_period = {
                    "remaining":  cur.get("remaining"),
                    "budget":     cur.get("budget"),
                    "expense":    cur.get("expense"),
                    "days_left":  cur.get("days_left"),
                    "due_date":   cur.get("due_date") or "",
                    "fixed":      bool(fin.monthly_budget and fin.monthly_budget > 0),
                }
        except Exception as exc:  # noqa: BLE001
            logger.warning("budget period for /ausgaben failed: %s", exc)
        return templates.TemplateResponse(
            request, "spending.html",
            {**base_ctx(request), "data": data, "has_data": has_data, "mode": data["mode"],
             "budget_period": budget_period, "source_labels": SOURCE_LABELS},
        )

    @app.get("/ausgaben.pdf")
    def spending_pdf(request: Request, month: str | None = Query(None),
                     mode: str | None = Query(None),
                     accounts: list[int] = Query(default=[]),
                     months: str | None = Query(None),
                     year: str | None = Query(None),
                     start: str | None = Query(None),
                     end: str | None = Query(None),
                     sonder: str | None = Query(None)):
        """Der gewaehlte Zeitraum als EIN Blatt A4.

        🔑 Dieselbe Rechnung wie die Seite — `_spending_data`, nicht eine
        zweite daneben. Ein Bericht, der etwas anderes sagt als der
        Bildschirm, ist schlimmer als keiner.
        """
        from ..finance.report import spending_pdf as _zeichne
        lang = _lang(request)
        data = _spending_data(request, month, mode, accounts or None,
                              **_span_args(months, year, start, end, sonder))
        etiketten = _cat_labels(lang)
        konten = ""
        if data.get("accounts_filtered"):
            namen = ", ".join(a["label"] for a in data.get("accounts") or []
                              if a.get("selected"))
            konten = translate("spending.pdf_accounts", lang).replace("{list}", namen)
        try:
            blatt = _zeichne(
                data,
                t=lambda k: translate(k, lang),
                label=lambda k: etiketten.get(k, k),
                geld=_money,
                erzeugt=_dmy(datetime.now().date().isoformat(), lang),
                konten=konten,
            )
        except ImportError as exc:
            # 🔴 Eine fehlende Bibliothek darf die Seite nicht mitnehmen —
            #    sie wurde erst mit 0.94.0 verlangt, und es gibt
            #    Installationen aus dem Quelltext, die `pip install` nicht
            #    wiederholt haben.
            logger.warning("PDF nicht moeglich: %s", exc)
            raise _http_fehler(503, "err.pdf_lib_missing")
        name = "ausgaben-%s.pdf" % (data.get("range_start") or "zeitraum")
        return Response(
            content=blatt, media_type="application/pdf",
            headers={"Content-Disposition": 'inline; filename="%s"' % name},
        )

    # ---------- Finance (Kontoauszüge) ----------
    @app.get("/finance", response_class=HTMLResponse)
    def finance_page(
        request: Request,
        # account_id is declared as a string and parsed manually because the
        # filter form sends an empty value when "All accounts" is selected,
        # and FastAPI's strict int coercion 422s on "" instead of treating
        # it as None.
        account_id: str | None = Query(None),
        category: str | None = Query(None),
        direction: str | None = Query(None),
        start: str | None = Query(None),
        end: str | None = Query(None),
        q: str | None = Query(None),
        heatmap_year:  str | None = Query(None),
        heatmap_month: str | None = Query(None),
        cat_start:     str | None = Query(None),
        cat_end:       str | None = Query(None),
    ):
        account_id = _coerce_int(account_id)
        from ..finance.categories import TX_CATEGORIES, TX_TYPES
        from datetime import date as _today_date
        today_iso = _today_date.today().isoformat()
        # Net worth ("Gesamtvermögen") + salary-period cashflow — the new
        # primary view. Uses the accounts' is_savings flag + start_balance
        # and the salary-detection settings.
        fin = settings.finance
        net_worth = db.finance_net_worth()
        try:
            saved_external = db.finance_saved_external()
        except Exception as exc:  # noqa: BLE001
            logger.warning("saved_external failed: %s", exc)
            saved_external = {"total": 0.0, "by_category": [], "first": "", "last": ""}
        salary_periods = db.finance_salary_periods(
            salary_match=fin.salary_match,
            anchor_day=fin.period_anchor_day,
            monthly_budget=fin.monthly_budget,
            today=today_iso,
        )
        current_period = salary_periods[-1] if salary_periods else None
        # Reverse so the period cashflow list reads newest-first in the UI.
        periods_recent = list(reversed(salary_periods))[:18]
        finance_cfg = {
            "salary_match": fin.salary_match,
            "period_anchor_day": fin.period_anchor_day,
            "monthly_budget": fin.monthly_budget,
        }
        summary       = db.finance_summary()
        # v0.43: unpaired transfer legs = gaps in the exports; open „sonstiges"
        try:
            transfer_check = db.finance_transfer_check()
            transfer_check["synthetic"] = db.finance_synthetic_legs()
        except Exception as exc:  # noqa: BLE001
            logger.warning("transfer check failed: %s", exc)
            transfer_check = {"pairs": 0, "unpaired": [], "gaps": [], "gap_sum_by_account": {}, "synthetic": []}
        try:
            _open = db.finance_unresolved_merchants(limit=2000)
            open_categories = {
                "count": sum(m["count"] for m in _open),
                "merchants": len(_open),
                "amount": sum(m["total"] for m in _open),
            }
        except Exception as exc:  # noqa: BLE001
            logger.warning("open categories failed: %s", exc)
            open_categories = {"count": 0, "merchants": 0, "amount": 0.0}
        # months=None → full timeline; the chart renderer scales itself.
        monthly       = db.finance_monthly()
        accounts      = db.list_accounts()
        top_outgoing  = db.finance_top_counterparties(direction="expense", limit=10)
        top_incoming  = db.finance_top_counterparties(direction="income",  limit=10)
        recurring     = db.finance_recurring(min_months=3, limit=20)
        transactions  = db.transactions_list(
            account_id=account_id, category=category, direction=direction,
            start=start, end=end, query=q, limit=200,
        )
        periods = db.finance_available_periods()
        # If the user hasn't explicitly picked a range for the category-
        # trend chart, default to the most recent 12 months that actually
        # contain bookings — full-history bars get too narrow to read on
        # accounts with several years of data, but the user can still
        # open the range to "all" via the dropdown.
        if not cat_start and not cat_end and periods.get("months"):
            visible_months = periods["months"][:12]
            if visible_months:
                cat_start = visible_months[-1]
                cat_end   = visible_months[0]
        # Charts data — only computed when there's actually something
        # to plot, otherwise the empty-state card on /finance covers it.
        heatmap_grid: dict[str, Any] = {
            "mode": "year", "year": "", "month": "",
            "weeks": [], "max_spend": 0.0,
        }
        if summary.get("tx_count", 0) > 0 or summary.get("transfer_count", 0) > 0:
            mode = "month" if heatmap_month else "year"
            heatmap_data    = db.finance_heatmap(year=heatmap_year, month=heatmap_month)
            cat_monthly     = db.finance_category_monthly(start=cat_start, end=cat_end)
            cat_pie_spend   = db.finance_category_totals(start=cat_start, end=cat_end, direction="spend")
            cat_pie_income  = db.finance_category_totals(start=cat_start, end=cat_end, direction="income")
            by_weekday       = db.finance_by_weekday()
            by_day_of_month  = db.finance_by_day_of_month()
            by_tx_type       = db.finance_by_tx_type()
            largest_tx       = db.finance_largest_tx(limit=15)
            balance_history  = db.finance_balance_history(account_id=account_id)
            cp_treemap       = db.finance_counterparty_treemap(limit=24)
            kpis             = db.finance_kpis()

            # Reshape the daily heatmap rows into a week × weekday
            # grid the template can render with a plain double loop.
            # Year mode walks Jan 1 → Dec 31 of the chosen year;
            # month mode walks the whole month with leading blanks
            # so the first day lines up with its weekday column.
            from datetime import date as _date, timedelta as _td
            spend_by_date = {r["date"]: float(r["spend"]) for r in heatmap_data["days"]}
            heatmap_grid = {
                "mode":  heatmap_data["mode"],
                "year":  heatmap_data["year"],
                "month": heatmap_data["month"],
                "weeks": [], "max_spend": 0.0,
            }
            if heatmap_data["days"] or heatmap_data["year"]:
                if heatmap_data["mode"] == "year" and heatmap_data["year"]:
                    yr = int(heatmap_data["year"])
                    start_dt = _date(yr, 1, 1)
                    end_dt   = _date(yr, 12, 31)
                elif heatmap_data["mode"] == "month" and heatmap_data["month"]:
                    ym = heatmap_data["month"]
                    yr_ = int(ym[:4]); mo_ = int(ym[5:7])
                    start_dt = _date(yr_, mo_, 1)
                    if mo_ == 12:
                        end_dt = _date(yr_, 12, 31)
                    else:
                        end_dt = _date(yr_, mo_ + 1, 1) - _td(days=1)
                else:
                    start_dt = end_dt = None

                if start_dt and end_dt:
                    first_monday = start_dt - _td(days=start_dt.weekday())
                    last_sunday  = end_dt + _td(days=6 - end_dt.weekday())
                    # Skip the absolute max — a single end-of-quarter
                    # transfer or account closure can be 100x normal
                    # daily spend, which then squashes every other day
                    # into the lowest colour bin. Use the 90th
                    # percentile so 90 % of days spread across all five
                    # bins; days above p90 get clamped to the brightest
                    # colour.
                    vals = sorted(v for v in spend_by_date.values() if v > 0)
                    if vals:
                        p90_idx = max(0, int(len(vals) * 0.9) - 1)
                        max_spend = max(vals[p90_idx], 1.0)
                    else:
                        max_spend = 0.0
                    weeks = []
                    cur = first_monday
                    while cur <= last_sunday:
                        cells = []
                        for d in range(7):
                            cell_date = cur + _td(days=d)
                            iso = cell_date.isoformat()
                            if cell_date < start_dt or cell_date > end_dt:
                                cells.append({"date": iso, "spend": None, "out": True})
                            else:
                                cells.append({
                                    "date": iso,
                                    "spend": spend_by_date.get(iso, 0.0),
                                    "out": False,
                                })
                        weeks.append({
                            "label": cur.strftime("%d.%m"),
                            "month_label": cur.strftime("%b"),
                            "cells": cells,
                        })
                        cur = cur + _td(weeks=1)
                    heatmap_grid["weeks"]     = weeks
                    heatmap_grid["max_spend"] = max_spend

            # Pre-compute the max-month total for the stacked category
            # chart so the template doesn't need a Jinja namespace just
            # to track a max across an outer loop.
            if cat_monthly["matrix"]:
                cat_monthly["max_total"] = max(
                    (sum(row["values"]) for row in cat_monthly["matrix"]),
                    default=0.0,
                )
            else:
                cat_monthly["max_total"] = 0.0
        else:
            cat_monthly = {"months": [], "categories": [], "matrix": [], "max_total": 0.0}
            cat_pie_spend = []; cat_pie_income = []
            by_weekday = []; by_day_of_month = []; by_tx_type = []
            largest_tx = []; balance_history = []; cp_treemap = []
            kpis = {}
        try:
            statements_overview = [a for a in db.finance_statement_overview() if a["statements"] or a["gaps"]]
        except Exception as exc:  # noqa: BLE001
            logger.warning("statement overview failed: %s", exc)
            statements_overview = []
        return templates.TemplateResponse(
            request, "finance.html",
            {**base_ctx(request),
             "transfer_check": transfer_check,
             "statements_overview": statements_overview,
             "open_categories": open_categories,
             "saved_external": saved_external,
             "net_worth": net_worth,
             "salary_periods": periods_recent,
             "current_period": current_period,
             "finance_cfg": finance_cfg,
             "today_iso": today_iso,
             "summary": summary, "monthly": monthly, "accounts": accounts,
             "top_outgoing": top_outgoing, "top_incoming": top_incoming,
             "recurring": recurring, "transactions": transactions,
             "tx_categories": _cat_keys(request),
             "tx_types": list(TX_TYPES),
             "has_data": bool(accounts) and summary.get("tx_count", 0) > 0,
             "heatmap_grid":    heatmap_grid,
             "heatmap_periods": periods,
             "cat_monthly":     cat_monthly,
             "cat_pie_spend":   cat_pie_spend,
             "cat_pie_income":  cat_pie_income,
             "cat_range":       {"start": cat_start, "end": cat_end},
             "by_weekday":      by_weekday,
             "by_day_of_month": by_day_of_month,
             "by_tx_type":      by_tx_type,
             "largest_tx":      largest_tx,
             "balance_history": balance_history,
             "cp_treemap":      cp_treemap,
             "kpis":            kpis,
             "filter": {"account_id": account_id, "category": category,
                        "direction": direction, "start": start, "end": end, "q": q}},
        )

    @app.get("/api/finance/stats")
    def api_finance_stats():
        return {
            "summary": db.finance_summary(),
            "monthly": db.finance_monthly(),
            "accounts": db.list_accounts(),
            "recurring": db.finance_recurring(),
        }

    @app.get("/api/dashboard")
    def api_dashboard():
        """Live state aggregator for the activity hub on /. Pulls
        every signal the dashboard needs in one round-trip so the
        page can poll cheaply (every 2-3s) without firing six
        independent calls. All counts honor `deleted_at IS NULL`."""
        from .. import activity as _activity
        bridge_status = {"connected": False, "info": None}
        try:
            from ..bridge.server import get_bridge
            bridge = get_bridge()
            bridge_status["connected"] = bridge.is_connected()
            # 🔴 `last_client_info` ist kein Attribut der Bruecke — dieser
            #    getattr lieferte still IMMER None, und das Abzeichen nannte
            #    darum nie einen Mac. Die Auskunft heisst `info()`.
            client_info = (bridge.info() or {}).get("client")
            if client_info:
                bridge_status["info"] = {
                    "host":  client_info.get("host"),
                    "model": client_info.get("model"),
                }
        except Exception:
            pass

        with db._lock:
            counts = {
                "total":     int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents WHERE deleted_at IS NULL AND category != '_csv_container'"
                ).fetchone()[0]),
                # 🔑 Ohne 'filed' geht die Aufstellung nicht auf: 'total' enthielt
                #    auch Duplikate, und die Startseite zeigte 681 Dokumente, von
                #    denen 122 gar keine eigenen waren.
                "filed":     int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents "
                    "WHERE deleted_at IS NULL AND category != '_csv_container' AND status = 'filed'"
                ).fetchone()[0]),
                "review":    int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents "
                    "WHERE deleted_at IS NULL AND category != '_csv_container' AND status = 'review'"
                ).fetchone()[0]),
                "pending_review": int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents "
                    "WHERE deleted_at IS NULL AND category != '_csv_container' AND status = 'pending_review'"
                ).fetchone()[0]),
                "failed":    int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents "
                    "WHERE deleted_at IS NULL AND category != '_csv_container' AND status = 'failed'"
                ).fetchone()[0]),
                "duplicate": int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents "
                    "WHERE deleted_at IS NULL AND category != '_csv_container' AND status = 'duplicate'"
                ).fetchone()[0]),
                # Was /duplicates wirklich auflistet. `duplicate` daneben
                # beantwortet eine andere Frage — wie oft etwas erneut
                # hochgeladen wurde — und bleibt als Nebenzeile sichtbar.
                # 🔴 Ohne Schloss: dieser Block laeuft bereits unter db._lock.
                "duplicate_groups": _duplicate_group_count_ohne_schloss(),
                "kontoauszug": int(db._conn.execute(
                    "SELECT COUNT(*) FROM documents "
                    "WHERE deleted_at IS NULL AND category = 'Kontoauszug'"
                ).fetchone()[0]),
                "empty_statements": int(db._conn.execute(
                    "SELECT COUNT(*) FROM statements s "
                    "JOIN documents d ON d.id = s.doc_id "
                    "WHERE d.deleted_at IS NULL "
                    "  AND COALESCE(s.acknowledged_empty,0) = 0 "
                    "  AND s.id NOT IN (SELECT statement_id FROM transactions)"
                ).fetchone()[0]),
            }
            # 12 most-recent docs (regardless of status) — feed.
            recent = [dict(r) for r in db._conn.execute(
                "SELECT id, filename, original_name, category, subcategory, "
                "       sender, subject, doc_date, status, confidence, "
                "       created_at, content_hash "
                "FROM documents WHERE deleted_at IS NULL AND category != '_csv_container' "
                "ORDER BY datetime(created_at) DESC LIMIT 12"
            ).fetchall()]
            # Failed docs (always relevant, small list)
            failed = [dict(r) for r in db._conn.execute(
                "SELECT id, filename, original_name, sender, subject, "
                "       doc_date, status, reasoning, created_at "
                "FROM documents WHERE deleted_at IS NULL AND category != '_csv_container' "
                "  AND status IN ('failed','review','pending_review') "
                "ORDER BY datetime(created_at) DESC LIMIT 50"
            ).fetchall()]

        bulk_job = _activity.get_job("analyze-statements").as_dict()
        snap = _activity.snapshot()
        in_flight = int(snap.get("in_flight") or 0)

        try:
            deadlines = db.upcoming_deadlines(within_days=30, overdue_grace_days=21)
        except Exception:
            deadlines = []

        # Einmal gemessen, zweimal gebraucht: die Ampel bestimmt auch, ueber
        # welchen Rechner „Das Modell laeuft auf" berichtet.
        ai_ziel = _ai_ziel_kurz()
        return {
            "now":           datetime.now().isoformat(timespec="seconds"),
            "counts":        counts,
            "bridge":        bridge_status,
            # Worueber das Abzeichen auf der Startseite wirklich berichten soll.
            "ki":            _ki_lage(settings, bridge_status, classifier),
            "in_flight":     in_flight,
            "bulk_job":      bulk_job,
            "recent":        recent,
            "failed":        failed,
            "deadlines":     deadlines,
            # Was die Maschine gerade tut. Haengt bewusst an DIESER Antwort und
            # nicht an einem eigenen Endpunkt: die Startseite fragt ohnehin alle
            # 2-3 s, ein zweiter Takt waere nur mehr Verkehr fuer dieselbe Sicht.
            # Wer macht gerade was — Stufe je Dokument, aelteste zuerst.
            "work":          _activity.work_snapshot(),
            # 🔑 WO rechnet das Modell? Das weiss nur der Anbieter: auf diesem
            #    Rechner (Ollama daneben), im LAN, auf einem Mac hinter der
            #    Bruecke oder in der Wolke. DocuSorts /proc beschreibt immer nur
            #    SEINEN Wirt — ohne diese Auskunft stuende auf der Seite eine
            #    wahre Zahl ueber das falsche Geraet.
            "modell_laeuft_auf": _modell_laeuft_auf(
                (ai_ziel.get("ampel") or {}).get("ort") or ""),
            # 🔴 HIER STEHT ABSICHTLICH KEINE ADRESSE. Das Blatt sieht jedes
            #    angemeldete Konto; die Adressen der eigenen Rechner gehen nur
            #    an einen Admin, und zwar ueber `GET /api/ai/targets`. Hier
            #    steht nur, WELCHES Ziel rechnet und ob es mehr als eines gibt
            #    — daran entscheidet die Seite, ob sie einen Umschalter zeigt.
            "ai_ziel":       ai_ziel,
            "system":        _system_stats.snapshot(),
            "version":       __version__,
        }

    @app.get("/api/document/{doc_id}/status")
    def api_doc_status(doc_id: int):
        """Snapshot of everything the document page needs to render the
        right state without having to refresh by hand. Returned on first
        load and polled while a job is running so the user can see live
        progress instead of a stale "klick Auswerten" prompt after
        navigating away mid-extraction."""
        doc = db.get(doc_id)
        if not doc:
            raise _http_fehler(404, "err.doc_missing")
        running = _doc_job_status(doc_id)
        # When the bulk worker is currently processing THIS doc, the
        # per-doc registry is empty (the bulk path uses the activity
        # tracker instead). Synthesise an equivalent running-snapshot
        # so the doc-detail page shows "wird im Bulk-Run analysiert ·
        # Seite 3/9" without the user having to know which entry
        # point started the work.
        from .. import activity as _activity
        bulk = _activity.get_job("analyze-statements")
        bulk_status: dict | None = None
        if bulk.running or bulk.paused:
            # Snapshot the bulk job so every doc-detail page shows
            # whether a bulk run is in flight, even if THIS doc isn't
            # the current one. Approved + failed lists tell the user
            # whether their doc is already done.
            bulk_status = {
                "running":        bool(bulk.running),
                "paused":         bool(bulk.paused),
                "done":           int(bulk.done or 0),
                "total":          int(bulk.total or 0),
                "current_doc_id": int(bulk.current_doc_id or 0),
                "current_page":   int(bulk.current_page or 0),
                "total_pages":    int(bulk.total_pages or 0),
                # Has THIS specific doc already been processed in
                # this bulk run? approved + failed are doc_ids.
                "this_doc_done":   int(doc_id) in (bulk.approved or []),
                "this_doc_failed": any(
                    isinstance(f, dict) and f.get("doc_id") == int(doc_id)
                    for f in (bulk.failed or [])
                ),
                "this_doc_current": int(bulk.current_doc_id or 0) == int(doc_id),
            }
        if running is None and bulk.running and int(bulk.current_doc_id or 0) == int(doc_id):
            started_at = float(bulk.started_at or 0.0)
            running = {
                "kind":        "statement",
                "started_at":  started_at,
                "elapsed_s":   max(0.0, time.time() - started_at) if started_at else 0.0,
                "current_page": int(bulk.current_page or 0),
                "total_pages":  int(bulk.total_pages or 0),
                "via_bulk":    True,
                "bulk_done":   int(bulk.done or 0),
                "bulk_total":  int(bulk.total or 0),
            }
        category = doc.get("category") or ""
        statement = None
        receipt = None
        if any(_kat_ist(category, r) for r in ("kontoauszug", "bank")):
            stmt = db.get_statement(doc_id)
            if stmt:
                statement = {
                    "transactions":   len(stmt.get("transactions") or []),
                    "period_start":   stmt.get("period_start"),
                    "period_end":     stmt.get("period_end"),
                    "iban_last4":     stmt.get("iban_last4"),
                    "bank_name":      stmt.get("bank_name"),
                    "acknowledged_empty": bool(stmt.get("acknowledged_empty") or 0),
                }
        if any(_kat_ist(category, r) for r in ("rechnung", "quittung", "kassenzettel")):
            r = db.get_receipt(doc_id)
            if r:
                receipt = {
                    "items": len(r.get("items") or []),
                    "total": r.get("total_amount"),
                    "shop":  r.get("shop_name"),
                }
        return {
            "doc_id":   doc_id,
            "status":   doc.get("status"),
            "category": category,
            "running":  running,
            "statement": statement,
            "receipt":   receipt,
            "bulk":      bulk_status,
        }

    @app.delete("/api/finance/account/{account_id}")
    def api_delete_account(account_id: int):
        """Delete a bogus account (typically the "Unbekannt" entry that
        came from a counterparty IBAN being mistakenly used as the user's
        account in older versions). Statements currently pointing at this
        account get their `account_id` set to NULL via the FK ON DELETE
        SET NULL — they stay in the DB so re-extraction can re-attach
        them properly."""
        with db._lock:
            row = db._conn.execute(
                "SELECT id FROM accounts WHERE id = ?", (account_id,)
            ).fetchone()
            if not row:
                raise _http_fehler(404, "err.account_missing")
            tx_count = db._conn.execute(
                "SELECT COUNT(*) FROM transactions WHERE account_id = ?", (account_id,)
            ).fetchone()[0]
            db._conn.execute("DELETE FROM accounts WHERE id = ?", (account_id,))
        return {"ok": True, "deleted_account_id": account_id, "freed_transactions": int(tx_count)}

    @app.get("/api/finance/transactions")
    def api_finance_transactions(
        account_id: str | None = Query(None),
        category: str | None = Query(None),
        direction: str | None = Query(None),
        start: str | None = Query(None),
        end: str | None = Query(None),
        q: str | None = Query(None),
        limit: int = Query(200),
    ):
        return {"transactions": db.transactions_list(
            account_id=_coerce_int(account_id), category=category,
            direction=direction, start=start, end=end, query=q, limit=limit,
        )}

    # ---------- Transactions explorer ----------
    # The /transactions page renders a static shell; everything dynamic
    # (filter, list, aggregates) is fetched live from the endpoints
    # below so the user can iterate on the filter without a full page
    # round-trip.

    def _tx_explorer_filters(
        account_id: str | None, category: str | None, direction: str | None,
        start: str | None, end: str | None, q: str | None,
        amount_min: str | None, amount_max: str | None,
    ) -> dict:
        return {
            "account_id": _coerce_int(account_id),
            "category":   (category or "") or None,
            "direction":  (direction or "") or None,
            "start":      start or None,
            "end":        end or None,
            "query":      q or None,
            "amount_min": _coerce_float(amount_min),
            "amount_max": _coerce_float(amount_max),
        }

    @app.get("/api/transactions/search")
    def api_transactions_search(
        account_id: str | None = Query(None),
        category: str | None = Query(None),
        direction: str | None = Query(None),
        start: str | None = Query(None),
        end: str | None = Query(None),
        q: str | None = Query(None),
        amount_min: str | None = Query(None),
        amount_max: str | None = Query(None),
        limit: int = Query(500),
        offset: int = Query(0),
        with_aggregates: int = Query(1),
    ):
        f = _tx_explorer_filters(account_id, category, direction, start, end,
                                 q, amount_min, amount_max)
        rows = db.transactions_list(limit=limit, offset=offset, **f)
        result: dict = {
            "transactions": rows,
            "filter": {
                **{k: v for k, v in f.items()},
                "limit": limit, "offset": offset,
            },
        }
        if with_aggregates:
            result["aggregate"] = db.transactions_aggregate(**f)
        return result

    @app.patch("/api/transaction/{tx_id}")
    def api_transaction_update(request: Request, tx_id: int, payload: dict = Body(...)):
        """Edit a single transaction. Body fields are all optional —
        only the keys present in `payload` get updated. Allowed:
        booking_date, value_date, amount, counterparty,
        counterparty_iban, purpose, tx_type, category.

        Recomputes tx_hash whenever amount / booking_date / purpose
        change so future re-extracts dedup against the corrected
        row. Used by the per-statement editor on /document/{id}."""
        from ..finance.categories import TX_CATEGORIES, TX_TYPES
        from hashlib import sha256
        with db._lock:
            row = db._conn.execute(
                "SELECT t.*, a.iban_hash AS account_iban_hash "
                "FROM transactions t "
                "LEFT JOIN accounts a ON a.id = t.account_id "
                "WHERE t.id = ?",
                (tx_id,),
            ).fetchone()
        if row is None:
            raise _http_fehler(404, "err.tx_missing", tx_id=tx_id)
        if not isinstance(payload, dict):
            raise _http_fehler(400, "err.payload_object")

        allowed = {"booking_date", "value_date", "amount",
                   "counterparty", "counterparty_iban", "purpose",
                   "tx_type", "category"}
        # A non-admin may categorise a booking but not rewrite the
        # bookkeeping itself — amount, date and counterparty stay put.
        _me_tx = getattr(request.state, "user", None)
        if _me_tx is not None and not _me_tx.is_admin:
            allowed = allowed & _auth.USER_TX_FIELDS
        updates: dict = {}
        for k, v in payload.items():
            if k not in allowed:
                continue
            if k == "amount":
                try:
                    updates[k] = round(float(v), 2)
                except (TypeError, ValueError):
                    raise _http_fehler(400, "err.amount_not_number", wert=v) from None
                if abs(updates[k]) > 10_000_000:
                    raise _http_fehler(400, "err.amount_range")
            elif k == "category":
                cat = str(v).strip().lower()
                if cat and cat not in db.finance_category_keys():
                    raise _http_fehler(400, "err.cat_oneof", werte=db.finance_category_keys())
                updates[k] = cat
            elif k == "tx_type":
                t = str(v).strip().lower()
                if t and t not in TX_TYPES:
                    raise _http_fehler(400, "err.tx_type_oneof", werte=list(TX_TYPES))
                updates[k] = t
            elif k in ("booking_date", "value_date"):
                from ..finance.dates import normalise_date as _normalise_date
                updates[k] = _normalise_date(str(v or "").strip())
            else:
                updates[k] = str(v or "").strip()[:500]
        if not updates:
            return {"ok": True, "updated": 0, "tx_id": tx_id}

        # Recompute tx_hash when amount / booking_date / purpose
        # change. Keep account_iban_hash from the existing row.
        new_amount = updates.get("amount", row["amount"])
        new_bd = updates.get("booking_date", row["booking_date"])
        new_pp = updates.get("purpose", row["purpose"])
        h_iban = row["account_iban_hash"] or "no-iban"
        key = f"{h_iban}|{new_bd or ''}|{float(new_amount):.2f}|{new_pp or ''}"
        updates["tx_hash"] = sha256(key.encode("utf-8")).hexdigest()

        cols = ", ".join(f"{k} = ?" for k in updates)
        params = list(updates.values()) + [tx_id]
        with db._lock:
            try:
                db._conn.execute(
                    f"UPDATE transactions SET {cols} WHERE id = ?",
                    params,
                )
                db._conn.commit()
            except Exception as exc:  # noqa: BLE001
                raise _http_fehler(500, "err.update_failed", grund=exc) from exc
        return {"ok": True, "updated": 1, "tx_id": tx_id, "fields": list(updates)}

    @app.delete("/api/transaction/{tx_id}")
    def api_transaction_delete(tx_id: int):
        """Hard-delete a transaction. Used by the manual editor when
        a row is wrong / a duplicate that the dedup tool didn't
        catch / a balance row that snuck in."""
        with db._lock:
            cur = db._conn.execute(
                "DELETE FROM transactions WHERE id = ?", (tx_id,),
            )
            db._conn.commit()
        if cur.rowcount == 0:
            raise _http_fehler(404, "err.tx_missing", tx_id=tx_id)
        return {"ok": True, "deleted": 1, "tx_id": tx_id}

    @app.post("/api/account/{account_id}/transaction")
    def api_transaction_create(account_id: int, payload: dict = Body(...)):
        """Add a manual transaction to an account. Required body
        fields: booking_date, amount. Optional: value_date,
        counterparty, counterparty_iban, purpose, tx_type, category.

        Used when a CSV import missed a booking and the user wants
        to enter it by hand."""
        from ..finance.categories import TX_CATEGORIES, TX_TYPES
        from ..finance.dates import normalise_date as _normalise_date
        from hashlib import sha256
        if not isinstance(payload, dict):
            raise _http_fehler(400, "err.payload_object")
        with db._lock:
            account = db._conn.execute(
                "SELECT * FROM accounts WHERE id = ?", (account_id,),
            ).fetchone()
        if account is None:
            raise _http_fehler(404, "err.account_missing", account_id=account_id)

        try:
            amount = round(float(payload.get("amount")), 2)
        except (TypeError, ValueError):
            raise _http_fehler(400, "err.amount_required") from None
        if abs(amount) > 10_000_000:
            raise _http_fehler(400, "err.amount_range")
        booking_date = _normalise_date(str(payload.get("booking_date") or "").strip())
        if not booking_date:
            raise _http_fehler(400, "err.booking_date_required")
        value_date = _normalise_date(str(payload.get("value_date") or "").strip())
        counterparty = str(payload.get("counterparty") or "").strip()[:200]
        counterparty_iban = str(payload.get("counterparty_iban") or "").strip()[:34]
        purpose = str(payload.get("purpose") or "").strip()[:500]
        tx_type = str(payload.get("tx_type") or "").strip().lower()
        if tx_type and tx_type not in TX_TYPES:
            raise _http_fehler(400, "err.tx_type_oneof", werte=list(TX_TYPES))
        category = str(payload.get("category") or "").strip().lower()
        if category and category not in db.finance_category_keys():
            raise _http_fehler(400, "err.cat_oneof", werte=db.finance_category_keys())

        h_iban = account["iban_hash"] or "no-iban"
        key = f"{h_iban}|{booking_date}|{amount:.2f}|{purpose}"
        tx_hash = sha256(key.encode("utf-8")).hexdigest()

        with db._lock:
            try:
                cur = db._conn.execute(
                    "INSERT INTO transactions (statement_id, account_id, "
                    " booking_date, value_date, amount, currency, "
                    " counterparty, counterparty_iban, purpose, tx_type, "
                    " category, tx_hash) "
                    "VALUES (NULL,?,?,?,?,?,?,?,?,?,?,?)",
                    (account_id, booking_date, value_date,
                     amount, account["currency"] or "EUR", counterparty,
                     counterparty_iban, purpose, tx_type or "sonstiges",
                     category or "sonstiges", tx_hash),
                )
                db._conn.commit()
            except Exception as exc:  # noqa: BLE001
                raise _http_fehler(500, "err.insert_failed", grund=exc) from exc
        return {"ok": True, "tx_id": cur.lastrowid, "tx_hash": tx_hash}

    # 🔴 HIER STAND EIN ZWEITER IMPORTWEG: `POST /api/finance/import-csv`.
    #    Rund 70 Zeilen, die `/upload` nachbauten — `multipart/form-data`
    #    UND rohes CSV im Rumpf, laut eigenem Docstring „curl-friendly" —
    #    mitsamt einer DRITTEN Kopie der Inbox-Ablage fuer PDF-Auszuege und
    #    OHNE die uebersetzten Fehlermeldungen aus 0.98.3. Aufgerufen hat ihn
    #    niemand: nicht die Oberflaeche, nicht die Postwache, nichts.
    #
    # 🔑 ES GIBT EINEN WEG HINEIN, UND DAS IST `/upload`. Die Route dort
    #    entscheidet am Dateityp, was in die Bibliothek und was in die
    #    Finanzen geht; die Postwache liefert durch dieselbe Tuer. Ein
    #    zweiter Eingang ist kein Komfort, sondern eine zweite Stelle, an der
    #    sich das Verhalten auseinanderentwickelt — hier nachweislich
    #    geschehen. `probe_csv_upload.py` bewacht jetzt nicht mehr nur, DASS
    #    `/upload` funktioniert, sondern dass es der EINZIGE Weg ist.

    @app.post("/api/finance/reset")
    def api_finance_reset(payload: dict = Body(default={})):
        """Wipe transactions / statements / accounts so the user can
        re-import their CSV exports from a clean slate. Requires
        explicit confirmation: pass `{"confirm": true}`. Pass
        `{"dry_run": true}` for a preview."""
        from ..finance.reset import reset_finance_data
        dry = bool(payload.get("dry_run") or False) if isinstance(payload, dict) else False
        confirmed = bool(payload.get("confirm") or False) if isinstance(payload, dict) else False
        if not dry and not confirmed:
            raise _http_fehler(400, "err.reset_needs_confirm")
        try:
            return reset_finance_data(db, dry_run=dry)
        except Exception as exc:  # noqa: BLE001
            raise _http_fehler(500, "err.reset_failed", art=type(exc).__name__, grund=exc) from exc

    @app.post("/api/transactions/categorize")
    def api_transactions_categorize(payload: dict):
        """Bulk-recategorise. Body: {"ids": [int, ...], "category": str}.
        The category must be one of the canonical TX_CATEGORIES so the
        existing per-category dashboards keep working."""
        from ..finance.categories import TX_CATEGORIES
        ids = payload.get("ids") or []
        cat = (payload.get("category") or "").strip()
        if not isinstance(ids, list) or not ids:
            raise _http_fehler(400, "err.ids_list")
        if cat not in db.finance_category_keys():
            raise _http_fehler(400, "err.cat_unknown_oneof", name=cat, werte=db.finance_category_keys())
        try:
            int_ids = [int(i) for i in ids]
        except (TypeError, ValueError):
            raise _http_fehler(400, "err.ids_integers")
        from ..finance.categories import INCOME_CATEGORIES
        if cat in INCOME_CATEGORIES:
            marks = ",".join("?" * len(int_ids))
            with db._lock:
                debits = db._conn.execute(
                    f"SELECT COUNT(*) FROM transactions WHERE id IN ({marks}) AND amount < 0", int_ids
                ).fetchone()[0]
            if debits:
                raise _http_fehler(400, "err.expense_no_income_cat")
        # v0.43: a manual assignment teaches a rule for the counterparty
        # (IBAN + name) and applies it to that counterparty's other bookings
        # — unless the caller says learn=false („nur diese Buchung").
        learn = payload.get("learn", True)
        learn = bool(learn) if not isinstance(learn, str) else learn.lower() not in ("0", "false", "no")
        scope = (payload.get("scope") or "auto")
        if scope not in ("auto", "merchant", "amount"):
            scope = "auto"
        res = db.transactions_set_category_learn(int_ids, cat, learn=learn, scope=scope)
        return {"ok": True, "category": cat, **res}

    # ---------- v0.43: explainable categories, learned rules, gaps, fixed costs ----------

    @app.get("/api/finance/categories")
    def api_finance_categories(request: Request):
        lang = _lang(request)
        return {"keys": _cat_keys(request), "labels": _cat_labels(lang),
                "custom": db.finance_custom_categories()}

    @app.post("/api/finance/categories")
    def api_finance_category_add(payload: dict, request: Request):
        try:
            c = db.finance_category_add(str(payload.get("label") or ""), is_fixed=bool(payload.get("is_fixed")),
                                        is_saving=bool(payload.get("is_saving")))
        except ValueError as exc:
            raise _http_aus(400, exc)
        return {"ok": True, "category": c, "keys": _cat_keys(request), "labels": _cat_labels(_lang(request))}

    @app.patch("/api/finance/categories/{key}")
    def api_finance_category_update(key: str, payload: dict, request: Request):
        ok = db.finance_category_update(
            key, label=payload.get("label"),
            is_fixed=(bool(payload["is_fixed"]) if "is_fixed" in payload else None),
            is_saving=(bool(payload["is_saving"]) if "is_saving" in payload else None),
        )
        if not ok:
            raise _http_fehler(404, "err.cat_missing")
        return {"ok": True, "labels": _cat_labels(_lang(request))}

    @app.delete("/api/finance/categories/{key}")
    def api_finance_category_delete(key: str, request: Request):
        res = db.finance_category_delete(key)
        if not res["deleted"]:
            raise _http_fehler(404, "err.cat_missing")
        return {"ok": True, **res, "keys": _cat_keys(request), "labels": _cat_labels(_lang(request))}

    @app.get("/api/finance/unresolved")
    def api_finance_unresolved(category: str = Query("sonstiges"), start: str | None = Query(None),
                               end: str | None = Query(None), limit: int = Query(300)):
        """Counterparties whose bookings sit in `category` — the work list
        for „Sonstiges aufdröseln"."""
        return {"merchants": db.finance_unresolved_merchants(
            limit=max(1, min(2000, limit)), category=category or "sonstiges",
            start=start or None, end=end or None,
        )}

    @app.get("/api/finance/rules")
    def api_finance_rules():
        return {"rules": db.finance_rules_list()}

    @app.post("/api/finance/rules")
    def api_finance_rule_set(payload: dict):
        """Teach one rule for a counterparty and apply it to every unpinned
        booking of that counterparty. Body: {kind: 'iban'|'merchant',
        value, category, name?}. Bookings the user pinned by hand stay."""
        from ..finance.categories import TX_CATEGORIES
        kind = (payload.get("kind") or "").strip()
        value = (payload.get("value") or "").strip()
        cat = (payload.get("category") or "").strip()
        name = (payload.get("name") or "").strip()
        if kind not in ("iban", "merchant", "merchant_amount") or not value:
            raise _http_fehler(400, "err.rule_kind_invalid")
        if cat not in db.finance_category_keys():
            raise _http_fehler(400, "err.cat_unknown", name=cat)
        direction = (payload.get("direction") or "").strip()
        rid = db.finance_rule_upsert(kind, value, cat, source="user", sample_name=name, direction=direction)
        # A merchant with an IBAN gets both keys so name variants are covered.
        targets = [(kind, value)]
        extra_iban = (payload.get("iban") or "").replace(" ", "").upper()
        if kind == "merchant" and extra_iban and len(extra_iban) >= 8:
            db.finance_rule_upsert("iban", extra_iban, cat, source="user", sample_name=name, direction=direction)
            targets.append(("iban", extra_iban))
        applied = db._apply_rules_to_merchants(targets)
        return {"ok": True, "rule_id": rid, "applied": applied, "category": cat}

    @app.delete("/api/finance/rules/{rule_id}")
    def api_finance_rule_delete(rule_id: int):
        rules = {r["id"]: r for r in db.finance_rules_list()}
        r = rules.get(int(rule_id))
        if not r:
            raise _http_fehler(404, "err.rule_missing")
        db.finance_rule_delete(int(rule_id))
        # Bookings of that counterparty fall back to the built-in patterns.
        reverted = db._apply_rules_to_merchants([(r["match_kind"], r["match_value"])])
        return {"ok": True, "reverted": reverted}

    @app.post("/api/finance/reclassify")
    def api_finance_reclassify(payload: dict | None = None):
        """Re-run the explainable classifier over all bookings (manual pins,
        transfers and learned rules keep their say)."""
        force = bool((payload or {}).get("force"))
        return {"ok": True, **db.finance_reclassify(force=force)}

    @app.post("/api/finance/ai-categorize")
    def api_finance_ai_categorize(payload: dict | None = None):
        """Let the local AI propose a category for every counterparty still
        in „sonstiges". Proposals become rules with source='ai' (a manual
        rule always wins) and are applied immediately. Background job,
        progress via /api/finance/ai-progress."""
        if classifier is None:
            raise _http_fehler(503, "err.ai_setup_first")
        from .. import activity
        existing = activity.get_job("kategorien-ai")
        if existing.running:
            return {"started": False, "reason": "already running", **existing.as_dict()}
        cat = (payload or {}).get("category") or "sonstiges"
        merchants = db.finance_unresolved_merchants(limit=400, category=cat)
        merchants = [m for m in merchants if not m["key"].startswith("purpose:")]
        if not merchants:
            return {"started": False, "reason": "nothing to classify", "total": 0}
        activity.start_job("kategorien-ai", total=len(merchants))
        from ..finance import merchant_ai

        def worker():
            done_count = 0
            applied = 0
            try:
                def _progress(done, total):
                    activity.update_job("kategorien-ai", done=done)
                mapping = merchant_ai.classify_categories(
                    classifier.provider, classifier.settings.model, merchants, progress=_progress,
                )
                by_key = {m["key"]: m for m in merchants}
                targets = []
                for key, category in mapping.items():
                    m = by_key.get(key, {})
                    kind, value = ("iban", key[5:]) if key.startswith("iban:") else ("merchant", key)
                    if db.finance_rule_upsert(kind, value, category, source="ai",
                                              sample_name=(m.get("name") or "")[:200]):
                        targets.append((kind, value))
                        done_count += 1
                if targets:
                    applied = db._apply_rules_to_merchants(targets)
            except Exception as exc:  # noqa: BLE001
                activity.update_job("kategorien-ai", last_error=str(exc))
            finally:
                activity.finish_job("kategorien-ai", current="")
                try:
                    from .. import notifier as _n
                    _n.fire(_n.NotificationEvent(
                        kind="bulk_done",
                        title=f"Kategorien-KI fertig — {done_count} Empfänger vorgeschlagen",
                        body=f"{applied} Buchungen neu zugeordnet. Vorschläge sind als „KI“ markiert und lassen sich überstimmen.",
                    ))
                except Exception:
                    pass

        threading.Thread(target=worker, name="kategorien-ai", daemon=True).start()
        return {"started": True, "total": len(merchants), **activity.get_job("kategorien-ai").as_dict()}

    @app.get("/api/finance/ai-progress")
    def api_finance_ai_progress():
        from .. import activity
        job = activity.get_job("kategorien-ai").as_dict()
        job["available"] = classifier is not None
        return job

    @app.get("/api/finance/statements")
    def api_finance_statements():
        """Imported Kontoauszüge per account + the holes between them."""
        return {"accounts": db.finance_statement_overview()}

    @app.post("/api/finance/import-statements")
    def api_finance_import_statements():
        """Read every Kontoauszug-PDF in the library into the finances that
        is not in yet (v0.47.0). Safe to repeat."""
        from ..finance.pdf_statement import backfill_library_statements
        try:
            out = backfill_library_statements(db, settings=settings)
        except Exception as exc:  # noqa: BLE001
            raise _http_fehler(500, "err.statements_read", grund=exc) from exc
        db.meta_set("finance.statement_backfill", "2")
        return out

    @app.post("/api/finance/match-deadlines")
    def api_finance_match_deadlines():
        """Read the invoice amounts and re-check which booking settled which
        bill — the same pass that runs at start-up, after an import and a
        few seconds after a document is filed, here on demand.

        Safe to repeat: an existing link stays, a link whose booking is gone
        is dropped, a bill nothing settles stays open.
        """
        from .. import deadline_match
        try:
            return {"ok": True, **deadline_match.run_now(db)}
        except Exception as exc:  # noqa: BLE001
            raise _http_fehler(500, "err.finance_match", grund=exc) from exc

    @app.post("/api/finance/gap-ack")
    def api_finance_gap_ack(payload: dict = Body(...)):
        """Tick off a hole in the statement chain that cannot be filled.

        The bridging booking stays, so balances keep adding up — this only
        stops the chain from asking for a statement that does not exist.
        """
        try:
            account_id = int(payload.get("account_id"))
        except (TypeError, ValueError):
            raise _http_fehler(400, "err.account_id_number") from None
        after = str(payload.get("after") or "").strip()
        before = str(payload.get("before") or "").strip()
        if not after or not before:
            raise _http_fehler(400, "err.after_before_required")
        ack = bool(payload.get("acknowledged", True))
        db.finance_gap_acknowledge(account_id, after, before, ack)
        return {"ok": True, "acknowledged": ack}

    @app.get("/api/finance/transfer-check")
    def api_finance_transfer_check():
        out = db.finance_transfer_check()
        out["synthetic"] = db.finance_synthetic_legs()
        return out

    @app.post("/api/finance/fill-gaps")
    def api_finance_fill_gaps():
        return {"ok": True, **db.finance_fill_transfer_gaps()}

    @app.get("/api/finance/periods")
    def api_finance_periods():
        """Salary periods (Gehaltsmonate) as pickable ranges, newest first."""
        from datetime import date as _dt
        fin = settings.finance
        periods = db.finance_salary_periods(
            salary_match=fin.salary_match, anchor_day=fin.period_anchor_day,
            monthly_budget=fin.monthly_budget, today=_dt.today().isoformat(),
        )
        out = []
        for p in reversed(periods):
            out.append({"start": p["start"], "end": p["end"], "is_current": p["is_current"],
                        "income": p["income"], "expense": p["expense"], "salary": p["salary"],
                        "label": f"{p['start'][8:10]}.{p['start'][5:7]}.{p['start'][0:4]} – "
                                 f"{p['end'][8:10]}.{p['end'][5:7]}.{p['end'][0:4]}"})
        return {"periods": out, "anchor_day": fin.period_anchor_day, "salary_match": fin.salary_match}

    @app.get("/api/finance/fixed-costs")
    def api_finance_fixed_costs(months: int = Query(24),
                                accounts: list[int] = Query(default=[])):
        return db.finance_fixed_costs(months_back=max(1, min(60, months)),
                                      account_ids=accounts or None)

    @app.get("/api/finance/fixed-costs/categories")
    def api_finance_fixed_categories(request: Request):
        return {"categories": db.finance_fixed_categories(), "all": _cat_keys(request),
                "default": list(db.DEFAULT_FIXED_CATEGORIES)}

    @app.post("/api/finance/fixed-costs/categories")
    def api_finance_fixed_categories_set(payload: dict):
        cats = payload.get("categories")
        if not isinstance(cats, list):
            raise _http_fehler(400, "err.categories_list")
        return {"ok": True, "categories": db.finance_set_fixed_categories([str(c) for c in cats])}

    # ---------- Sonderausgaben ----------
    # 🔑 Zwei Wege zum selben Ziel, weil es zwei Fragen sind:
    #    „dieser ganze Topf zählt nicht" (Kategorien) und
    #    „ausgerechnet diese Buchung nicht" (Schalter je Zeile).

    @app.get("/api/finance/special-categories")
    def api_finance_special_categories(request: Request):
        return {"categories": db.finance_special_categories(),
                "all": _cat_keys(request),
                "default": list(db.DEFAULT_SPECIAL_CATEGORIES)}

    @app.post("/api/finance/special-categories")
    def api_finance_special_categories_set(payload: dict):
        cats = payload.get("categories")
        if not isinstance(cats, list):
            raise _http_fehler(400, "err.categories_list")
        return {"ok": True,
                "categories": db.finance_set_special_categories([str(c) for c in cats])}

    @app.post("/api/transactions/special")
    def api_transactions_special(payload: dict):
        """Einzelne Buchungen als Sonderausgabe markieren — oder zurücknehmen.

        🔴 Es wird nichts gelöscht und nichts verschoben: die Buchung bleibt
        in jeder Liste stehen und wird nur aus den Summen genommen.
        """
        ids = payload.get("ids")
        if not isinstance(ids, list) or not ids:
            raise _http_fehler(400, "err.ids_list")
        an = bool(payload.get("besonders", True))
        n = db.transactions_set_special([int(i) for i in ids], an)
        logger.info("Sonderausgabe %s: %d Buchung(en)",
                    "gesetzt" if an else "zurückgenommen", n)
        return {"ok": True, "changed": n, "besonders": an}

    @app.get("/api/finance/pending")
    def api_finance_pending(account_id: int | None = None):
        """Bookings the bank still lists as „vorgemerkt" — shown on
        /transactions, counted nowhere, replaced by every newer export."""
        rows = db.pending_list(account_id)
        return {"pending": rows, "count": len(rows),
                "sum_out": round(sum(r["amount"] for r in rows if r["amount"] < 0), 2)}

    @app.post("/api/finance/fixed-costs/override")
    def api_finance_fixed_costs_override(payload: dict):
        key = (payload.get("key") or "").strip()
        mode = (payload.get("mode") or "").strip()
        if not key or mode not in ("in", "out", ""):
            raise _http_fehler(400, "err.key_and_mode_required")
        return {"ok": True, "overrides": db.finance_fixed_cost_override(key, mode)}

    @app.get("/fixkosten", response_class=HTMLResponse)
    def fixkosten_page(request: Request):
        from ..finance.categories import TX_CATEGORIES
        return templates.TemplateResponse(
            request, "fixkosten.html",
            {**base_ctx(request), "tx_categories": _cat_keys(request),
             "accounts": db.account_picks(None)},
        )

    # ── Budgetplaner: was ist frei, und wo kommt mehr her ─────────────────
    # 🔑 WARUM EINE EIGENE SEITE UND NICHT EIN KASTEN AUF /ausgaben
    # /ausgaben beantwortet „wohin ist es geflossen" — rueckwaerts, fertig,
    # nicht verhandelbar. Hier ist die Frage nach VORNE gerichtet: was waere,
    # wenn. Dafuer braucht es Regler, ein Ziel und eine Luecke, und das ist
    # eine andere Seite, kein weiterer Kasten.
    _BUDGET_KI_SCHLUESSEL = "finance.budgetplan_ki"

    def _regler_lesen(roh: Any) -> dict[str, float]:
        """Reglerstellungen aus einer Anfrage — alles, was keine Zahl ist,
        faellt still weg und der Topf bleibt auf seinem heutigen Wert."""
        raus: dict[str, float] = {}
        if isinstance(roh, dict):
            for k, v in roh.items():
                try:
                    raus[str(k)] = float(v)
                except (TypeError, ValueError):
                    continue
        return raus

    def _budget_bauen(request: Request, monate: int, account_ids: list[int] | None):
        from ..finance import budget as _b
        lg = _b.lage(db, monate=monate, account_ids=account_ids)
        gespeichert = _b.plan_lesen(db)
        ziel = _b.ziel_lesen(gespeichert.get("ziel"), lg)
        regler = gespeichert.get("regler") or {}
        gekuendigt = gespeichert.get("gekuendigt") or []
        rechnung = _b.rechnen(lg, ziel, regler, gekuendigt)
        try:
            ki = json.loads(db.meta_get(_BUDGET_KI_SCHLUESSEL) or "{}")
        except ValueError:
            ki = {}
        return {
            "lage": lg, "ziel": ziel, "regler": regler, "gekuendigt": gekuendigt,
            "notizen": gespeichert.get("notizen") or "",
            "rechnung": rechnung,
            "vorschlaege": _b.vorschlaege(lg),
            "ki": ki if isinstance(ki, dict) else {},
            "labels": _cat_labels(_lang(request)),
            "ki_verfuegbar": classifier is not None,
        }

    @app.get("/api/budget/data")
    def api_budget_data(request: Request, monate: int = Query(12),
                        accounts: list[int] = Query(default=[])):
        return _budget_bauen(request, max(3, min(36, monate)), accounts or None)

    @app.post("/api/budget/plan")
    def api_budget_plan(request: Request, payload: dict = Body(default={}),
                        monate: int = Query(12), accounts: list[int] = Query(default=[])):
        """Ziel, Reglerstellungen und Kuendigungen sichern — und gleich
        zurueckrechnen, damit die Seite nie eine Summe zeigt, die der Server
        nicht selbst gebildet hat."""
        from ..finance import budget as _b
        lg = _b.lage(db, monate=max(3, min(36, monate)), account_ids=accounts or None)
        ziel = _b.ziel_lesen((payload or {}).get("ziel"), lg)
        regler = _regler_lesen((payload or {}).get("regler"))
        gekuendigt = [str(x) for x in ((payload or {}).get("gekuendigt") or [])][:200]
        gespeichert = _b.plan_schreiben(db, ziel, regler,
                                        (payload or {}).get("notizen") or "",
                                        gekuendigt)
        return {"ok": True, "plan": gespeichert,
                "rechnung": _b.rechnen(lg, ziel, regler, gekuendigt)}

    @app.post("/api/budget/preview")
    def api_budget_preview(request: Request, payload: dict = Body(default={}),
                           monate: int = Query(12), accounts: list[int] = Query(default=[])):
        """Nur rechnen, nichts sichern.

        🔴 Warum das vom Sichern getrennt ist: die Regler fragen bei JEDER
           Bewegung nach der neuen Summe. Ginge das ueber dieselbe Route wie
           das Sichern, schriebe ein einziges Ziehen Dutzende Male in die
           Datenbank — und der Plan waere gespeichert, ohne dass jemand auf
           „sichern" gedrueckt hat. Rechnen ist eine Frage, Sichern eine
           Entscheidung.
        """
        from ..finance import budget as _b
        lg = _b.lage(db, monate=max(3, min(36, monate)), account_ids=accounts or None)
        ziel = _b.ziel_lesen((payload or {}).get("ziel"), lg)
        regler = _regler_lesen((payload or {}).get("regler"))
        gekuendigt = [str(x) for x in ((payload or {}).get("gekuendigt") or [])][:200]
        return {"ok": True, "rechnung": _b.rechnen(lg, ziel, regler, gekuendigt), "ziel": ziel}

    @app.post("/api/budget/ai")
    def api_budget_ai(request: Request, monate: int = Query(12),
                      accounts: list[int] = Query(default=[])):
        """Den lokalen Verstand nach Sparideen fragen. Hintergrundauftrag —
        auf einer NAS dauert ein einziger Aufruf Minuten."""
        if classifier is None:
            raise HTTPException(503, translate("budget.ai_missing", _lang(request)))
        from .. import activity
        laeuft = activity.get_job("budget-ki")
        if laeuft.running:
            return {"started": False, "reason": "already running", **laeuft.as_dict()}
        daten = _budget_bauen(request, max(3, min(36, monate)), accounts or None)
        labels = daten["labels"]
        ziel_text = daten["ziel"].get("titel") or ""
        activity.start_job("budget-ki", total=1)
        from ..finance import budget_ai as _ki

        def worker():
            ergebnis: dict[str, Any] = {"stand": "", "ideen": [], "fehler": ""}
            try:
                ideen = _ki.vorschlagen(
                    classifier.provider, classifier.settings.model,
                    daten["lage"], daten["rechnung"], labels=labels, ziel_text=ziel_text)
                ergebnis = {"stand": datetime.now().isoformat(timespec="seconds"),
                            "ideen": ideen, "fehler": ""}
            except Exception as exc:  # noqa: BLE001
                ergebnis = {"stand": datetime.now().isoformat(timespec="seconds"),
                            "ideen": [], "fehler": str(exc)[:300]}
                activity.update_job("budget-ki", last_error=str(exc))
            finally:
                try:
                    db.meta_set(_BUDGET_KI_SCHLUESSEL, json.dumps(ergebnis, ensure_ascii=False))
                except Exception:  # noqa: BLE001
                    pass
                activity.update_job("budget-ki", done=1)
                activity.finish_job("budget-ki", current="")

        threading.Thread(target=worker, name="budget-ki", daemon=True).start()
        return {"started": True, **activity.get_job("budget-ki").as_dict()}

    @app.get("/api/budget/ai-progress")
    def api_budget_ai_progress():
        from .. import activity
        job = activity.get_job("budget-ki").as_dict()
        job["available"] = classifier is not None
        try:
            job["ergebnis"] = json.loads(db.meta_get(_BUDGET_KI_SCHLUESSEL) or "{}")
        except ValueError:
            job["ergebnis"] = {}
        return job

    @app.get("/budget", response_class=HTMLResponse)
    def budget_page(request: Request, monate: int = Query(12),
                    accounts: list[int] = Query(default=[])):
        daten = _budget_bauen(request, max(3, min(36, monate)), accounts or None)
        return templates.TemplateResponse(
            request, "budget.html", {**base_ctx(request), "daten": daten},
        )

    # ── Rechnungen: was gefordert wurde, was offen ist, was belegt ist ─────
    # 🔑 WARUM EINE EIGENE SEITE UND NICHT EIN FILTER AUF /library
    # Die Bibliothek beantwortet „wo liegt dieses Papier". Hier ist die Frage
    # eine andere: wie viel ist offen, bei wem, seit wann — und WOHER weiss ich,
    # dass etwas bezahlt ist. Das sind Summen und Belege, keine Dateiliste.
    @app.get("/rechnungen", response_class=HTMLResponse)
    def rechnungen_page(request: Request):
        return templates.TemplateResponse(
            request, "rechnungen.html", {**base_ctx(request)},
        )

    @app.get("/api/rechnungen")
    def api_rechnungen(
        von: str = Query(""),
        bis: str = Query(""),
        kategorie: str = Query(""),
        zustand: str = Query(""),
        art: str = Query(""),
        q: str = Query(""),
        gruppe: str = Query("kategorie"),
    ):
        """Die ganze Seite in einer Runde.

        🔑 Die Mehrfachauswahlen kommen als KOMMALISTE und nicht als wiederholter
        Parameter: die Seite baut die Adresse selbst zusammen, und eine Adresse,
        die man in die Zwischenablage legen und jemandem schicken kann, ist mehr
        wert als ein formal schoeneres Schema.
        """
        from ..finance.invoices import auswerten

        def liste(w: str) -> tuple[str, ...]:
            return tuple(x.strip() for x in (w or "").split(",") if x.strip())

        # 🔑 `alle` ist die Abkuerzung fuer: auch die Betraege, die keine
        #    Forderung sind. Welche Arten es gibt, weiss der Server — eine
        #    Aufzaehlung in der Adresse waere eine Liste, die in dem Moment
        #    veraltet, in dem eine Art dazukommt.
        arten = ("forderung", "gutschrift", "hinweis", "unbekannt") \
            if (art or "").strip() == "alle" else liste(art)

        # 🔴 DIE SUCHE GEHT UEBER DIESELBE LEITER WIE DIE BIBLIOTHEK.
        #    Gemeldet wurde, dass diese Seite bei einer Suche nicht alles
        #    anzeigt, anders als die Bibliothek. Vorher wurde die Eingabe
        #    als Teilzeichenkette mit sechs Feldern verglichen — zwei Woerter
        #    fanden nie etwas, der Inhalt eines Scans wurde gar nicht gelesen.
        #
        # 🔑 Die Leiter wird auf die Dokumente eingegrenzt, die diese Seite
        #    ueberhaupt zeigt (einen gelesenen Betrag haben). Sonst gewaenne
        #    eine Stufe mit Treffern, die hier alle herausfallen, und die
        #    Antwort waere leer, obwohl die naechste Stufe geliefert haette.
        such = (q or "").strip()
        stufe, ids = ("", None)
        nur_bibliothek = 0
        if such:
            stufe, ids = db.such_dokument_ids(
                such, zusatz="d.due_amount IS NOT NULL")
            # Was die Suche sonst noch gefunden haette — in der Bibliothek,
            # ohne gelesenen Betrag. Nur die Zahl, nie die Dokumente.
            _, alle_ids = db.such_dokument_ids(such)
            nur_bibliothek = len(alle_ids - ids)

        return auswerten(
            db.invoice_rows(),
            von=(von or "").strip(), bis=(bis or "").strip(),
            kategorien=liste(kategorie), zustaende=liste(zustand),
            arten=arten, suche=such,
            gruppe=(gruppe or "kategorie").strip(),
            ids=ids, stufe=stufe, nur_bibliothek=nur_bibliothek,
        )

    # ── Steuerjahr: die Belege eines Jahres als geprueft abhakbare Liste ───
    # Nur vorhandene Daten, keine Steuerberatung. Welche Kategorien zaehlen,
    # ist einstellbar (meta `steuer_kategorien`); Export nur fuer Verwalter.
    from .. import steuerjahr as _steuer

    def _steuer_jahr(jahr: str) -> str:
        import re as _re
        j = (jahr or "").strip()
        if not j:
            from datetime import date as _d
            ys = _steuer.jahre(db)
            return ys[0] if ys else str(_d.today().year)
        if not _re.fullmatch(r"\d{4}", j):
            raise _http_fehler(400, "err.ids_invalid")
        return j

    @app.get("/steuerjahr", response_class=HTMLResponse)
    def steuerjahr_page(request: Request):
        return templates.TemplateResponse(
            request, "steuerjahr.html", {**base_ctx(request)},
        )

    @app.get("/api/steuerjahr")
    def api_steuerjahr(jahr: str = Query("")):
        j = _steuer_jahr(jahr)
        alle = [c["name"] for c in _kategorien()]
        gew = _steuer.gewaehlte_kategorien(db, alle)
        zeilen = _steuer.dokumente(db, j, gew)
        res = _steuer.auswerten(zeilen)
        res.update({
            "jahr": j, "jahre": _steuer.jahre(db), "alle_kategorien": alle,
            "gewaehlt": gew, "dateien": _steuer.vorhanden(zeilen),
            "zeilen": [{k: z[k] for k in (
                "id", "datum", "category", "subcategory", "sender", "subject",
                "due_amount", "geprueft", "mitgezaehlt", "vorbehalt")} for z in zeilen],
        })
        return res

    @app.post("/api/steuerjahr/geprueft")
    def api_steuerjahr_geprueft(payload: dict = Body(...)):
        ids = payload.get("ids")
        if not isinstance(ids, list) or not all(isinstance(i, int) for i in ids):
            raise _http_fehler(400, "err.ids_invalid")
        return {"ok": True, "geaendert": db.steuer_geprueft_setzen(ids[:5000], bool(payload.get("an")))}

    @app.post("/api/steuerjahr/kategorien")
    def api_steuerjahr_kategorien(payload: dict = Body(...)):
        namen = payload.get("kategorien")
        if not isinstance(namen, list):
            raise _http_fehler(400, "err.ids_invalid")
        alle = [c["name"] for c in _kategorien()]
        return {"ok": True, "gewaehlt": _steuer.setze_kategorien(db, namen, alle)}

    def _steuer_zeilen(jahr: str):
        j = _steuer_jahr(jahr)
        alle = [c["name"] for c in _kategorien()]
        return j, _steuer.dokumente(db, j, _steuer.gewaehlte_kategorien(db, alle))

    @app.get("/api/steuerjahr/export.csv")
    def api_steuerjahr_csv(jahr: str = Query("")):
        j, zeilen = _steuer_zeilen(jahr)
        return Response(
            _steuer.csv_text(zeilen), media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="steuerjahr-{j}.csv"'})

    @app.get("/api/steuerjahr/export.zip")
    def api_steuerjahr_zip(jahr: str = Query("")):
        j, zeilen = _steuer_zeilen(jahr)
        return StreamingResponse(
            _steuer.zip_stream(zeilen, j), media_type="application/zip",
            headers={"Content-Disposition": f'attachment; filename="steuerjahr-{j}.zip"'})

    @app.get("/transactions", response_class=HTMLResponse)
    def transactions_page(request: Request):
        from ..finance.categories import TX_CATEGORIES
        accounts = db.list_accounts()
        from ..finance.classify import SOURCE_LABELS
        return templates.TemplateResponse(
            request, "transactions.html",
            {**base_ctx(request),
             "accounts": accounts,
             "tx_categories": _cat_keys(request),
             "source_labels": SOURCE_LABELS},
        )

    @app.post("/api/settings/finance")
    def api_save_finance(payload: dict):
        """Persist the finance settings. Handles two callers: the privacy
        card in /settings and the salary-period tracker card in /finance.
        Every field is optional and only written when present, so the
        tracker card can save its three fields without clobbering the
        privacy toggles (and vice versa)."""
        from ..settings_writer import update_finance
        if not isinstance(payload, dict):
            raise _http_fehler(400, "err.payload_object")

        kwargs: dict = {"config_dir": settings.config_dir}

        if "local_only" in payload:
            kwargs["local_only"] = bool(payload.get("local_only"))
        if "pseudonymize" in payload:
            kwargs["pseudonymize"] = bool(payload.get("pseudonymize"))
        if "review_before_send" in payload:
            kwargs["review_before_send"] = bool(payload.get("review_before_send"))
        if "salary_match" in payload:
            kwargs["salary_match"] = str(payload.get("salary_match") or "").strip()[:120]
        if "period_anchor_day" in payload:
            kwargs["period_anchor_day"] = payload.get("period_anchor_day")
        if "monthly_budget" in payload:
            from ..config import _safe_float
            kwargs["monthly_budget"] = _safe_float(payload.get("monthly_budget"))

        holder_names: list[str] | None = None
        if "holder_names" in payload:
            holder_names_raw = payload.get("holder_names")
            # Accept the field as either a list (UI) or a comma/newline
            # separated string (legacy clients).
            if holder_names_raw is None:
                holder_names = None
            elif isinstance(holder_names_raw, list):
                holder_names = [str(n) for n in holder_names_raw]
            else:
                import re as _re
                holder_names = [s for s in _re.split(r"[\n,;]+", str(holder_names_raw))]
            kwargs["holder_names"] = holder_names

        update_finance(**kwargs)

        # Reflect the change in-process so the next request / pipeline run
        # picks it up without a service restart.
        if "local_only" in kwargs:
            settings.finance.local_only = kwargs["local_only"]
        if "pseudonymize" in kwargs:
            settings.finance.pseudonymize = kwargs["pseudonymize"]
        if "review_before_send" in kwargs:
            settings.finance.review_before_send = kwargs["review_before_send"]
        if "salary_match" in kwargs:
            settings.finance.salary_match = kwargs["salary_match"]
        if "period_anchor_day" in kwargs:
            try:
                settings.finance.period_anchor_day = max(1, min(31, int(kwargs["period_anchor_day"])))
            except (TypeError, ValueError):
                settings.finance.period_anchor_day = 23
        if "monthly_budget" in kwargs:
            settings.finance.monthly_budget = float(kwargs["monthly_budget"] or 0.0)
        if holder_names is not None:
            settings.finance.holder_names = [n.strip() for n in holder_names if (n or "").strip()]
        return {
            "ok": True,
            "local_only": settings.finance.local_only,
            "pseudonymize": settings.finance.pseudonymize,
            "holder_names": settings.finance.holder_names,
            "review_before_send": settings.finance.review_before_send,
            "salary_match": settings.finance.salary_match,
            "period_anchor_day": settings.finance.period_anchor_day,
            "monthly_budget": settings.finance.monthly_budget,
        }

    @app.post("/api/finance/account/{account_id}/meta")
    def api_account_meta(account_id: int, payload: dict = Body(...)):
        """Set the savings flag / opening balance / display name of an
        account. Body: any of {is_savings: bool, start_balance: number,
        bank_name: str}. Drives the net-worth split and lets the user
        mark which accounts are Sparkonten."""
        if not isinstance(payload, dict):
            raise _http_fehler(400, "err.payload_object")
        is_savings = payload.get("is_savings")
        start_balance = payload.get("start_balance")
        bank_name = payload.get("bank_name")
        sb: float | None = None
        if start_balance is not None and start_balance != "":
            sb = _coerce_float(start_balance)
            if sb is None:
                raise _http_fehler(400, "err.start_balance_number")
        row = db.set_account_meta(
            account_id,
            is_savings=None if is_savings is None else bool(is_savings),
            start_balance=sb,
            bank_name=None if bank_name is None else str(bank_name),
        )
        if row is None:
            raise _http_fehler(404, "err.account_missing", account_id=account_id)
        return {"ok": True, "account": {
            "id": row["id"],
            "bank_name": row["bank_name"],
            "is_savings": int(row["is_savings"] or 0),
            "start_balance": float(row["start_balance"] or 0.0),
        }}

    @app.get("/duplicates", response_class=HTMLResponse)
    def duplicates_page(request: Request):
        groups = _duplicate_groups()
        return templates.TemplateResponse(
            request, "duplicates.html",
            {**base_ctx(request),
             "groups":     groups,
             "group_count": len(groups),
             "doc_count":   sum(len(g["docs"]) for g in groups),
             "extra_count": sum(len(g["docs"]) - 1 for g in groups),
             "wasted_bytes": sum(g["docs"][0]["file_size"] * (len(g["docs"]) - 1)
                                 for g in groups if g["docs"][0].get("file_size")),
            },
        )

    # 🔑 Die Zahl auf der Kachel und die Liste auf /duplicates MUESSEN
    # dieselbe Frage beantworten. Die Kachel zaehlte Zeilen mit
    # status='duplicate' — das ist die Notiz „du hast diese Datei nochmal
    # hochgeladen", eine Spur aus der Vergangenheit — und verlinkte auf
    # /duplicates, das etwas anderes auflistet: Dateien, die sich JETZT
    # Byte fuer Byte gleichen. Beide Zahlen koennen beliebig auseinander
    # laufen; am 04.10.2026 sagte die Kachel 3, und die Seite dahinter war
    # leer. Eine Kachel, die Arbeit anzeigt, die es nicht gibt, schickt
    # einen in eine Sackgasse.
    #
    # Darum hier EINE Stelle fuer die Bedingung, von der Zaehlung und der
    # Liste gelesen. Nicht `_duplicate_groups()` fuer die Zaehlung nehmen:
    # die Startseite fragt alle 2-3 s, und die Liste holt alle Spalten
    # jeder Kopie.
    _DUP_GRUPPEN_WHERE = ("deleted_at IS NULL "
                          "AND content_hash IS NOT NULL AND content_hash != ''")

    def _duplicate_group_count_ohne_schloss() -> int:
        """Wie viele Hash-Gruppen /duplicates gerade auflisten wuerde.

        🔴 DER AUFRUFER MUSS `db._lock` HALTEN — daher der Name.

        Die erste Fassung nahm das Schloss selbst. Einer der beiden Aufrufer
        sitzt aber mitten in einem `with db._lock:`-Block (die Zaehler in
        /api/dashboard), und `db._lock` ist ein `threading.Lock`, kein
        `RLock`: dieselbe Sperre ein zweites Mal zu nehmen blockiert fuer
        immer. Die Startseite fragt diese Antwort alle 2-3 s ab, also waere
        die Anwendung binnen Minuten an haengenden Threads erstickt.

        Gefunden, weil der Pruefstand nicht rot wurde, sondern STEHEN BLIEB —
        darum misst er diesen Aufruf jetzt mit einer Zeitgrenze."""
        row = db._conn.execute(
            f"""SELECT COUNT(*) AS n FROM (
                  SELECT 1 FROM documents WHERE {_DUP_GRUPPEN_WHERE}
                  GROUP BY content_hash HAVING COUNT(*) > 1
                )"""
        ).fetchone()
        return int(row["n"]) if row else 0

    def _duplicate_groups() -> list[dict]:
        """Return all hash collisions across non-deleted documents.
        Each group is sorted oldest → newest so the UI can default to
        'keep first, trash rest' without further work."""
        with db._lock:
            hash_rows = db._conn.execute(
                f"""SELECT content_hash, COUNT(*) AS n FROM documents
                    WHERE {_DUP_GRUPPEN_WHERE}
                    GROUP BY content_hash HAVING n > 1
                    ORDER BY n DESC, content_hash"""
            ).fetchall()
            groups: list[dict] = []
            for hr in hash_rows:
                rows = db._conn.execute(
                    """SELECT id, filename, doc_date, created_at, category,
                              subcategory, sender, subject, file_size,
                              status, library_path
                       FROM documents
                       WHERE content_hash = ? AND deleted_at IS NULL
                       ORDER BY datetime(created_at) ASC""",
                    (hr["content_hash"],),
                ).fetchall()
                groups.append({
                    "content_hash": hr["content_hash"],
                    "n":            int(hr["n"]),
                    "docs":         [dict(r) for r in rows],
                })
        return groups

    @app.get("/api/library/duplicates")
    def api_library_duplicates():
        groups = _duplicate_groups()
        return {
            "groups":      groups,
            "group_count": len(groups),
            "doc_count":   sum(len(g["docs"]) for g in groups),
            "extra_count": sum(len(g["docs"]) - 1 for g in groups),
        }

    # ---------- Absender: Schreibweisen zusammenlegen ----------
    # 🔑 WARUM (04.10.2026, aus dem Audit am echten Archiv): dort standen
    #    „Ostsächsische Sparkasse Musterstadt" (271 Dokumente), die gleiche Bank
    #    ohne Umlaut (10) und „Ihre Ostsächsische …" (3) nebeneinander. Wer
    #    nach der ersten Schreibweise filtert, bekommt 13 Dokumente seiner
    #    Hausbank nicht zu sehen — und merkt es nicht, denn eine Liste sagt
    #    nie, was ihr fehlt.
    #
    # 🔴 ES WIRD NICHTS AUTOMATISCH ZUSAMMENGELEGT. Zwei Versicherungssparten
    #    desselben Hauses liegen dicht beieinander und sind trotzdem zwei
    #    Absender. Die Messung findet Kandidaten; entscheiden tut ein Mensch.
    @app.get("/api/senders/groups")
    def api_sender_groups():
        from .. import aehnlichkeit as _ae
        gruppen = _ae.gruppen(db.senders_with_counts())
        return {"gruppen": gruppen,
                "umzuziehen": sum(g["umzuziehen"] for g in gruppen)}

    @app.post("/api/senders/merge")
    def api_sender_merge(payload: dict):
        """Mehrere Schreibweisen auf eine zusammenlegen.

        Benennt auch die DATEIEN um — der Absender steht im Dateinamen, und
        zwei Wahrheiten darueber, wie jemand heisst, waren der ganze Anlass.
        Jedes Dokument einzeln: scheitert eines, laufen die anderen weiter
        und das gescheiterte wird benannt."""
        from ..organizer import target_path
        nach = " ".join(str(payload.get("nach") or "").split())
        von = [" ".join(str(v).split()) for v in (payload.get("von") or [])]
        von = [v for v in von if v and v != nach]
        if not nach or not von:
            raise _http_fehler(400, "err.merge_needs_two")
        if len(nach) > 120:
            raise _http_fehler(400, "err.name_too_long")

        bewegt, fehler = [], []
        for schreibweise in von:
            for doc in db.documents_by_sender(schreibweise):
                try:
                    alt_pfad = Path(doc["library_path"])
                    neu_pfad = target_path(
                        settings.paths.library,
                        doc.get("doc_date") or doc["created_at"][:10],
                        doc["category"], nach, doc.get("subject") or "",
                        settings.filename_template,
                        settings.max_filename_length,
                        alt_pfad.suffix,
                        subcategory=doc.get("subcategory") or "",
                        current_path=alt_pfad,
                    )
                    if neu_pfad != alt_pfad and alt_pfad.exists():
                        neu_pfad.parent.mkdir(parents=True, exist_ok=True)
                        shutil.move(str(alt_pfad), str(neu_pfad))
                    elif not alt_pfad.exists():
                        # 🔑 Die Zeile trotzdem richtigstellen. Eine fehlende
                        #    Datei ist ein eigenes Problem und kein Grund,
                        #    den Absender falsch stehen zu lassen.
                        neu_pfad = alt_pfad
                    db.update_sender_only(doc["id"], sender=nach,
                                          filename=neu_pfad.name,
                                          library_path=str(neu_pfad))
                    bewegt.append(doc["id"])
                except Exception as exc:          # noqa: BLE001
                    fehler.append({"doc_id": doc["id"], "error": str(exc)})
                    logger.warning("Absender %r -> %r fuer Dokument %s "
                                   "fehlgeschlagen: %s",
                                   schreibweise, nach, doc["id"], exc)
        logger.info("Absender zusammengelegt: %s -> %r (%d Dokument(e), "
                    "%d Fehler)", ", ".join(repr(v) for v in von), nach,
                    len(bewegt), len(fehler))
        return {"ok": True, "nach": nach, "bewegt": len(bewegt),
                "ids": bewegt, "fehler": fehler}

    # ---------- Kategorien anlegen, bestaetigen, entfernen ----------
    @app.get("/api/categories")
    def api_categories(request: Request):
        """Alles, was eine Auswahlliste braucht — und was noch wartet.

        🔑 In der Reihenfolge der Oberflaeche, nicht in der der Datei: wer
        diese Antwort in eine Auswahlliste schuettet, bekommt dieselbe
        Sortierung wie auf der Seite, von der er kommt.
        """
        kats = _kategorien(_lang(request))
        eigene = {(c["parent"], c["name"]) for c in db.doc_categories_custom()}
        return {
            "categories": [
                {"name": c["name"],
                 "subcategories": list(c.get("subcategories") or []),
                 # Woran die Oberflaeche erkennt, was sie entfernen darf:
                 # die eingebauten aus `categories.yaml` gehoeren ihr nicht.
                 "eigen": ("", c["name"]) in eigene,
                 "eigene_unter": [s for s in (c.get("subcategories") or [])
                                  if (c["name"], s) in eigene]}
                for c in kats
            ],
            "vorschlaege": db.doc_categories_custom(status="vorschlag"),
        }

    @app.post("/api/categories")
    def api_category_add(payload: dict, request: Request):
        """Eine Kategorie oder Unterkategorie von Hand anlegen."""
        parent = " ".join(str(payload.get("parent") or "").split())
        kats = _kategorien()
        if parent:
            unter = _kat.unterkategorien(kats)
            if parent not in unter:
                raise _http_fehler(400, "err.cat_unknown", name=parent)
            # 🔑 Eine Unterkategorie muss sich nur von ihren GESCHWISTERN
            #    unterscheiden. „Sonstiges" unter zwei Daechern ist richtig.
            gegen = unter[parent]
        else:
            gegen = _kat.namen(kats)
        try:
            name = _kat.pruefe_namen(str(payload.get("name") or ""), gegen)
        except _kat.NameFehler as exc:
            raise _http_aus(400, exc)
        db.doc_category_add(
            name, parent=parent,
            description=_kat.pruefe_beschreibung(payload.get("description") or ""),
        )
        n = _kategorien_geaendert()
        logger.info("Kategorie angelegt: %r (unter %r), an %d Klassifizierer",
                    name, parent or "-", n)
        # 🔴 In der Sprache des Anfragenden sortiert. Die Oberflaeche setzt
        #    diese Liste an die Stelle der alten — kaeme sie anders sortiert
        #    zurueck, spraenge die Auswahl beim Anlegen einmal um.
        lang = _lang(request)
        return {"ok": True, "name": name, "parent": parent,
                "categories": _category_names(lang),
                "subcategory_map": _subcategory_map(lang)}

    @app.post("/api/categories/approve")
    def api_category_approve(payload: dict, request: Request):
        """Einen Vorschlag des Modells annehmen — danach ist er eine ganz
        normale Kategorie, die das Modell von sich aus benutzen darf."""
        name = " ".join(str(payload.get("name") or "").split())
        parent = " ".join(str(payload.get("parent") or "").split())
        offen = [v for v in db.doc_categories_custom(status="vorschlag")
                 if v["name"] == name and (v["parent"] or "") == parent]
        if not offen:
            raise _http_fehler(404, "err.suggestion_gone")
        # 🔴 Noch einmal pruefen. Zwischen Vorschlag und Bestaetigung koennen
        #    Tage liegen, und in der Zeit kann jemand genau diese Kategorie
        #    von Hand angelegt haben.
        gegen = (_kat.unterkategorien(_kategorien()).get(parent, []) if parent
                 else _kat.namen(_kategorien()))
        try:
            _kat.pruefe_namen(name, gegen)
        except _kat.NameFehler as exc:
            db.doc_category_delete(name, parent)
            raise _http_fehler(400, "err.suggestion_rejected", grund=exc)
        db.doc_category_set_status(name, parent, "aktiv")
        n = _kategorien_geaendert()
        logger.info("Vorschlag angenommen: %r (unter %r), an %d Klassifizierer",
                    name, parent or "-", n)
        lang = _lang(request)
        return {"ok": True, "name": name, "parent": parent,
                "categories": _category_names(lang),
                "subcategory_map": _subcategory_map(lang)}

    @app.delete("/api/categories")
    def api_category_delete(request: Request, payload: dict = Body(default={})):
        """Eine selbst angelegte Kategorie (oder einen Vorschlag) entfernen.

        🔴 Dokumente werden NICHT angefasst — die Antwort sagt nur, wie viele
        es betrifft. Eine Kategorie aus der Auswahl zu nehmen und Dokumente
        umzusortieren sind zwei Entscheidungen."""
        name = " ".join(str(payload.get("name") or "").split())
        parent = " ".join(str(payload.get("parent") or "").split())
        res = db.doc_category_delete(name, parent)
        if not res["deleted"]:
            raise _http_fehler(404, "err.cat_builtin")
        n = _kategorien_geaendert()
        logger.info("Kategorie entfernt: %r (unter %r), %d Dokument(e) tragen "
                    "sie weiter, an %d Klassifizierer",
                    name, parent or "-", res["documents"], n)
        lang = _lang(request)
        return {"ok": True, **res,
                "categories": _category_names(lang),
                "subcategory_map": _subcategory_map(lang)}

    @app.post("/api/library/duplicates/clean")
    def api_library_duplicates_clean(payload: dict):
        """Trash every duplicate except one keeper per group.

        Body shape: ``{"keepers": {"<hash>": <doc_id>, ...}}``. The keys
        of `keepers` ARE the scope — only those groups are touched.

        🔴 WHY THE SCOPE IS EXPLICIT (04.10.2026)

        This used to read a missing hash as "no keeper picked, so keep the
        oldest and trash the rest". That made a missing key mean two
        opposite things: the all-groups button sent `{}` and meant "every
        group", while the per-group button sent one hash and meant "only
        this one" — and the endpoint could not tell them apart. Clicking
        the button on ONE group therefore trashed the extras of EVERY
        group: 127 documents in one minute, measured in the live database.
        Nothing was destroyed (they were content-identical copies and the
        delete is reversible), but it was not what the visitor asked for.

        So: a group that is not named is not touched. The all-groups button
        names every group — it always did; the `{}` shortcut was the only
        caller that relied on the guess, and a request that names nothing
        now correctly does nothing.
        """
        from ..trash import delete_document
        keepers: dict[str, int] = {
            str(k): int(v) for k, v in (payload.get("keepers") or {}).items()
        }
        groups = [g for g in _duplicate_groups() if g["content_hash"] in keepers]
        trashed: list[int] = []
        failed: list[dict]  = []
        for g in groups:
            doc_ids = [d["id"] for d in g["docs"]]
            keeper  = keepers[g["content_hash"]]
            if keeper not in doc_ids:
                # Caller picked an id that isn't part of this group —
                # safer to skip the whole group than to wipe a row by
                # accident.
                failed.append({"hash": g["content_hash"],
                               "error": f"keeper {keeper} not in group"})
                continue
            for doc_id in doc_ids:
                if doc_id == keeper:
                    continue
                try:
                    delete_document(doc_id, settings, db)
                    trashed.append(doc_id)
                except Exception as exc:
                    failed.append({"doc_id": doc_id, "error": str(exc)})
        return {"trashed":  trashed,
                "trashed_n": len(trashed),
                "failed":    failed,
                "remaining_groups": len(_duplicate_groups())}

    @app.post("/api/library/retry-all-review")
    def api_retry_all_review():
        """Re-classify every document currently in `status='review'` —
        useful after the AI provider was switched (e.g. cloud → local
        bridge) so the existing review pile gets a fresh look without
        the user having to click each one. Returns immediately; work
        runs in a background thread. Poll /api/library/retry-progress."""
        if classifier is None:
            raise _http_fehler(503, "err.ai_setup_first")
        from .. import activity
        existing = activity.get_job("retry-review")
        if existing.running:
            return {"started": False, "reason": "already running",
                    **existing.as_dict()}
        with db._lock:
            rows = db._conn.execute(
                """SELECT id, COALESCE(subject, filename) AS subject FROM documents
                   WHERE status = 'review' AND deleted_at IS NULL
                   ORDER BY created_at ASC"""
            ).fetchall()
        if not rows:
            return {"started": False, "reason": "queue empty",
                    "total": 0, "approved": [], "failed": []}

        doc_ids = [(int(r["id"]), r["subject"] or f"doc {r['id']}") for r in rows]
        activity.start_job("retry-review", total=len(doc_ids))

        from ..retry import retry_document

        def worker():
            import time as _time
            for idx, (doc_id, subject) in enumerate(doc_ids):
                if idx > 0:
                    _time.sleep(0.8)  # gentle pacing — local is slower per call
                activity.update_job(
                    "retry-review",
                    current=str(subject)[:120], current_doc_id=doc_id,
                )
                try:
                    retry_document(doc_id, settings, classifier, db)
                    job = activity.get_job("retry-review")
                    job.approved.append(doc_id)
                    activity.update_job("retry-review", done=idx + 1)
                except ValueError as exc:
                    # Bad input (no text, file missing) — skip, keep going.
                    job = activity.get_job("retry-review")
                    job.failed.append({"doc_id": doc_id, "error": str(exc)})
                    activity.update_job(
                        "retry-review", done=idx + 1, last_error=str(exc),
                    )
                except Exception as exc:
                    job = activity.get_job("retry-review")
                    job.failed.append({"doc_id": doc_id, "error": str(exc)})
                    activity.update_job(
                        "retry-review", done=idx + 1, last_error=str(exc),
                    )
            activity.finish_job("retry-review", current="")
            try:
                from .. import notifier as _n
                job = activity.get_job("retry-review")
                ok, fail_n = len(job.approved), len(job.failed)
                _n.fire(_n.NotificationEvent(
                    kind="bulk_done",
                    title=f"Review re-queue done — {ok} ok, {fail_n} failed",
                    body=f"Re-classified {ok + fail_n} review documents.",
                ))
            except Exception:
                pass

        threading.Thread(target=worker, name="retry-review",
                         daemon=True).start()
        return {"started": True, **activity.get_job("retry-review").as_dict()}

    @app.get("/api/library/retry-progress")
    def api_retry_progress():
        from .. import activity
        return activity.get_job("retry-review").as_dict()

    @app.get("/api/activity")
    def api_activity():
        """Global AI-activity snapshot used by the header indicator.
        Returns the in-flight provider-call counter, the timestamp of
        the most-recent provider call, and the current state of every
        named background job."""
        from .. import activity
        snap = activity.snapshot()
        with db._lock:
            # 🔴 HIER STAND `status IN ('pending_review','processing')` — und
            #    `processing` wird in diese Spalte NIE geschrieben. Es gibt
            #    das Wort nur als Antwort von `/api/status/<name>` fuer eine
            #    Datei, die noch im Eingang liegt und ueberhaupt keine Zeile
            #    in der Datenbank hat. Die Bedingung konnte also nie greifen.
            #
            #    Dieselbe Familie wie der Vertrag, der `done` beschrieb und
            #    `filed` lieferte: ein Name, den man fuer einen Zustand haelt,
            #    weil er anderswo einer ist. Ein Zaehler, der einen Wert
            #    abfragt, den niemand setzt, ist still falsch — er ist nicht
            #    leer, er ist UNVOLLSTAENDIG, und das sieht man ihm nicht an.
            #
            #    Was uebrig bleibt, ist ein echter Zustand: ein Auszug, der
            #    auf die Freigabe wartet, bevor er an einen Wolken-Anbieter
            #    geht (`finance.review_before_send`). Die Dokumente, die
            #    gerade WIRKLICH gerechnet werden, stehen seit 0.88.1 je
            #    Rechenort darunter — gemessen, nicht aus der Spalte geraten.
            queue = db._conn.execute(
                """SELECT COUNT(*) FROM documents
                   WHERE deleted_at IS NULL AND status = 'pending_review'"""
            ).fetchone()[0]
        snap["pending_or_processing"] = int(queue or 0)

        # WO gerechnet wird — nicht nur OB.
        #
        # 🔴 Das Abzeichen in der Kopfleiste sagte im Leerlauf dreimal
        #    dasselbe: Leerlauf, 0 aktive Aufrufe, 0 wartend. Drei Zeilen fuer
        #    „es passiert nichts". Seit es mehrere Rechenorte gibt, ist die
        #    nuetzliche Frage eine andere — welcher Rechner arbeitet, wie
        #    schnell ist er, wie viele warten dort. Auf der Startseite steht
        #    das auf den Maschinenkarten; dieses Abzeichen haengt aber in
        #    JEDER Seite, und genau deshalb lohnt es sich dort.
        #
        # 🔑 Nur `ai_pool.stand()`, NICHT `_ai_ziel_kurz()`. Letzteres misst
        #    die Rechenorte ueber das Netz; diese Antwort wird von jeder
        #    offenen Seite alle drei Sekunden geholt, und das waere dann
        #    Messverkehr ohne Anlass. `stand()` liest nur, was ohnehin im
        #    Speicher steht: gemessene Dauern, belegte Tore, laufende Arbeit.
        try:
            from .. import ai_pool as _p
            liste, key = _ai_ziele_jetzt()
            roh = _p.stand(liste)
            snap["orte"] = [
                {"key": t.key,
                 "label": t.label or t.model or t.provider,
                 "aktiv": t.key == key,
                 "s_pro_dokument": (roh.get(t.key) or {}).get("s_pro_dokument"),
                 "wartend": (roh.get(t.key) or {}).get("wartend") or 0,
                 "rechnet_seit_s": (roh.get(t.key) or {}).get("rechnet_seit_s"),
                 "rechnet_an": (roh.get(t.key) or {}).get("rechnet_an") or "",
                 "zustand": (roh.get(t.key) or {}).get("zustand") or ""}
                for t in liste
            ]
            snap["verteilen"] = getattr(settings.ai, "verteilen", "auto")
        except Exception:
            # 🔴 Nie werfen. Dieses Abzeichen haengt in jeder Seite — ein
            #    Fehler hier duerfte nie eine Seite kosten.
            snap["orte"] = []
        return snap

    # ---------- Bulk operations ----------
    @app.post("/api/bulk/delete")
    def bulk_delete(payload: dict):
        from ..trash import delete_document as _delete
        ids = payload.get("ids") or []
        ok, errors = [], []
        for doc_id in ids:
            try:
                _delete(int(doc_id), settings, db)
                ok.append(int(doc_id))
            except Exception as exc:
                errors.append({"id": int(doc_id), "error": str(exc)})
        return {"ok": ok, "errors": errors}

    @app.post("/api/bulk/restore")
    def bulk_restore(payload: dict):
        from ..trash import restore_document as _restore
        ids = payload.get("ids") or []
        ok, errors = [], []
        for doc_id in ids:
            try:
                _restore(int(doc_id), settings, db)
                ok.append(int(doc_id))
            except Exception as exc:
                errors.append({"id": int(doc_id), "error": str(exc)})
        return {"ok": ok, "errors": errors}

    @app.post("/api/bulk/purge")
    def bulk_purge(payload: dict):
        from ..trash import purge_document as _purge
        ids = payload.get("ids") or []
        ok, errors = [], []
        for doc_id in ids:
            try:
                _purge(int(doc_id), settings, db)
                ok.append(int(doc_id))
            except Exception as exc:
                errors.append({"id": int(doc_id), "error": str(exc)})
        return {"ok": ok, "errors": errors}

    @app.post("/api/bulk/recategorize")
    def bulk_recategorize(payload: dict):
        ids = payload.get("ids") or []
        category = payload.get("category", "")
        if category not in _category_names():
            raise _http_fehler(400, "err.cat_unknown", name=category)
        ok, errors = [], []
        for doc_id in ids:
            try:
                doc = db.get(int(doc_id))
                if not doc:
                    raise ValueError("not found")
                old_path = Path(doc["library_path"])
                if not old_path.exists():
                    raise ValueError("library file missing")
                year = (doc["doc_date"] or doc["created_at"])[:4]
                new_dir = settings.paths.library / year / category
                new_dir.mkdir(parents=True, exist_ok=True)
                new_path = new_dir / old_path.name
                if new_path.exists() and new_path != old_path:
                    # uniquify
                    i = 2
                    while True:
                        cand = new_dir / f"{old_path.stem}-{i}{old_path.suffix}"
                        if not cand.exists():
                            new_path = cand
                            break
                        i += 1
                shutil.move(str(old_path), str(new_path))
                db.update_category(int(doc_id), category)
                db.update_paths(int(doc_id), str(new_path))
                ok.append(int(doc_id))
            except Exception as exc:
                errors.append({"id": int(doc_id), "error": str(exc)})
        return {"ok": ok, "errors": errors}

    # ---------- Trash: delete / restore / purge ----------
    @app.post("/api/document/{doc_id}/delete")
    def delete_document(doc_id: int):
        from ..trash import delete_document as _delete
        try:
            return _delete(doc_id, settings, db)
        except ValueError as exc:
            raise _http_aus(400, exc)

    @app.post("/api/document/{doc_id}/restore")
    def restore_document(doc_id: int):
        from ..trash import restore_document as _restore
        try:
            return _restore(doc_id, settings, db)
        except ValueError as exc:
            raise _http_aus(400, exc)

    @app.post("/api/document/{doc_id}/purge")
    def purge_document(doc_id: int):
        from ..trash import purge_document as _purge
        try:
            return _purge(doc_id, settings, db)
        except ValueError as exc:
            raise _http_aus(400, exc)

    @app.post("/api/trash/empty")
    def empty_trash_route():
        from ..trash import empty_trash
        return empty_trash(settings, db)

    # ---------- Export ----------
    @app.get("/api/export.zip")
    def export_zip(
        category: str | None = Query(None),
        year: str | None = Query(None),
        ids: str | None = Query(None, description="comma-separated doc IDs"),
        include_trash: bool = Query(False),
    ):
        from ..export import stream_zip, suggested_filename
        id_list: list[int] | None = None
        if ids:
            try:
                id_list = [int(x) for x in ids.split(",") if x.strip()]
            except ValueError:
                raise _http_fehler(400, "err.ids_invalid")
        name = suggested_filename(category=category, year=year, trash=include_trash)
        return StreamingResponse(
            stream_zip(
                settings, db, category=category, year=year,
                include_trash=include_trash, ids=id_list,
            ),
            media_type="application/zip",
            headers={"Content-Disposition": f'attachment; filename="{name}"'},
        )

    # ---------- Sync ----------
    @app.get("/api/sync/status")
    def sync_status():
        from .. import sync as sync_mod
        from .. import rclone_setup
        base = sync_mod.status(settings)
        base["rclone_version"] = rclone_setup.rclone_version()
        return base

    @app.post("/api/sync/run")
    def sync_run():
        from .. import sync as sync_mod
        if not settings.sync.enabled:
            raise _http_fehler(400, "err.sync_disabled")
        # rclone is only needed for the cloud backend. A local-folder mirror
        # uses rsync (with a pure-Python fallback), so don't gate it on rclone.
        if settings.sync.target_type == "rclone" and not sync_mod.rclone_available():
            raise _http_fehler(503, "err.rclone_missing")
        return sync_mod.run_sync_async(settings)

    # ---------- Sync: headless rclone remote setup ----------
    @app.get("/api/sync/remotes")
    def sync_list_remotes():
        from .. import rclone_setup
        return {
            "rclone_installed": rclone_setup.rclone_available(),
            "rclone_version": rclone_setup.rclone_version(),
            "conf_path": str(rclone_setup.conf_path()),
            "remotes": rclone_setup.list_remotes(),
            "supported_backends": list(rclone_setup.SUPPORTED_BACKENDS),
            "oauth_backends": sorted(rclone_setup.OAUTH_BACKENDS),
        }

    @app.get("/api/sync/authorize-command/{backend}")
    def sync_authorize_command(backend: str):
        from .. import rclone_setup
        try:
            return {"command": rclone_setup.authorize_command(backend),
                    "backend": backend}
        except ValueError as exc:
            raise _http_aus(400, exc)

    @app.post("/api/sync/remote/oauth")
    def sync_add_oauth_remote(payload: dict):
        from .. import rclone_setup
        try:
            path = rclone_setup.add_oauth_remote(
                name=payload.get("name", ""),
                backend=payload.get("backend", ""),
                token_json=payload.get("token", ""),
            )
        except ValueError as exc:
            raise _http_aus(400, exc)
        return {"ok": True, "conf_path": str(path)}

    @app.post("/api/sync/remote/s3")
    def sync_add_s3_remote(payload: dict):
        from .. import rclone_setup
        try:
            path = rclone_setup.add_s3_remote(
                name=payload.get("name", ""),
                access_key_id=payload.get("access_key_id", ""),
                secret_access_key=payload.get("secret_access_key", ""),
                region=payload.get("region", ""),
                endpoint=payload.get("endpoint", ""),
                provider=payload.get("provider", "Other"),
            )
        except ValueError as exc:
            raise _http_aus(400, exc)
        return {"ok": True, "conf_path": str(path)}

    @app.post("/api/sync/remote/webdav")
    def sync_add_webdav_remote(payload: dict):
        from .. import rclone_setup
        try:
            path = rclone_setup.add_webdav_remote(
                name=payload.get("name", ""),
                url=payload.get("url", ""),
                user=payload.get("user", ""),
                password=payload.get("password", ""),
                vendor=payload.get("vendor", "other"),
            )
        except ValueError as exc:
            raise _http_aus(400, exc)
        return {"ok": True, "conf_path": str(path)}

    @app.post("/api/sync/remote/sftp")
    def sync_add_sftp_remote(payload: dict):
        from .. import rclone_setup
        try:
            path = rclone_setup.add_sftp_remote(
                name=payload.get("name", ""),
                host=payload.get("host", ""),
                user=payload.get("user", ""),
                port=int(payload.get("port", 22) or 22),
                password=payload.get("password", ""),
                key_file=payload.get("key_file", ""),
            )
        except ValueError as exc:
            raise _http_aus(400, exc)
        return {"ok": True, "conf_path": str(path)}

    @app.delete("/api/sync/remote/{name}")
    def sync_delete_remote(name: str):
        from .. import rclone_setup
        ok = rclone_setup.remove_remote(name)
        if not ok:
            raise _http_fehler(404, "err.rclone_remote_missing", name=name)
        return {"ok": True}

    @app.post("/api/sync/test/{name}")
    def sync_test_remote(name: str):
        from .. import rclone_setup
        return rclone_setup.test_remote(name)

    # ---------- Setup wizard + Settings page ----------
    @app.get("/setup", response_class=HTMLResponse)
    def setup_page(request: Request):
        return templates.TemplateResponse(
            request, "setup.html",
            {**base_ctx(request),
             "providers": list(PROVIDERS),
             "configured": is_configured(settings),
             "current_provider": settings.ai.provider,
             "current_model": settings.ai.model,
             "current_base_url": settings.ai.base_url,
             "current_min_confidence": settings.ai.min_confidence,
             "library_path": str(settings.paths.library),
             "inbox_path": str(settings.paths.inbox),
             "web_host": settings.web.host,
             "web_port": settings.web.port},
        )

    @app.get("/settings", response_class=HTMLResponse)
    def settings_page(request: Request):
        from .. import rclone_setup
        # Build a per-provider "do we have a key?" map covering BOTH the
        # secrets.yaml store and legacy env vars (ANTHROPIC_API_KEY etc.) so
        # an instance configured the old way doesn't show "no key stored".
        masked: dict[str, str] = {}
        for prov in PROVIDERS:
            key = get_api_key(settings, prov)
            if key:
                tail = key[-4:] if len(key) > 4 else ""
                masked[f"{prov}_api_key"] = ("•" * 8 + tail) if tail else ("•" * len(key))
        return templates.TemplateResponse(
            request, "settings.html",
            {**base_ctx(request),
             "providers": list(PROVIDERS),
             "current_provider": settings.ai.provider,
             "current_model": settings.ai.model,
             "current_base_url": settings.ai.base_url,
             "current_min_confidence": settings.ai.min_confidence,
             "library_path": str(settings.paths.library),
             "inbox_path": str(settings.paths.inbox),
             "stored_secrets": masked,
             "web_host":         settings.web.host,
             "web_port":         settings.web.port,
             "web_ssl_enabled":  bool(settings.web.ssl_cert and settings.web.ssl_key),
             "sync_enabled":     settings.sync.enabled,
             "sync_target_type": settings.sync.target_type,
             "sync_local_path":  settings.sync.local_path,
             "sync_remote":      settings.sync.remote,
             "sync_source":      settings.sync.source,
             "rclone_installed": rclone_setup.rclone_available(),
             "rclone_version":   rclone_setup.rclone_version(),
             "rclone_remotes":   rclone_setup.list_remotes(),
             "supported_backends": list(rclone_setup.SUPPORTED_BACKENDS),
             "oauth_backends":   sorted(rclone_setup.OAUTH_BACKENDS),
             "finance_local_only":   settings.finance.local_only,
             "finance_pseudonymize": settings.finance.pseudonymize,
             "finance_holder_names": list(settings.finance.holder_names),
             "finance_review_before_send": settings.finance.review_before_send,
             "has_local_provider":   settings.ai.provider == "openai_compat"},
        )

    # ----------------------------------------------------------- Local Ollama
    # Same-host shortcut: if DocuSort is running directly on a Mac /
    # Linux box / Windows machine that ALSO has Ollama installed,
    # there's no point in routing through the bridge — the simplest
    # path is the openai_compat provider pointing at localhost:11434.
    # These two endpoints (probe + apply) make that a one-click setup.
    @app.get("/api/local-ai/probe")
    def api_local_ai_probe(request: Request, url: str = "", scan: int = 0):
        """Where can DOCUSORT reach an Ollama?

        🔴 Asked from the server's side, never from the browser's. The browser
        runs on the machine where Ollama is installed and would report
        "reachable" while DocuSort — on a VM, in a container — cannot get
        there at all. Addresses asked: the configured one, localhost, the
        container host, and the machine that has this page open. No scan.
        """
        from .. import local_ai
        client = request.client.host if request.client else ""
        configured = url.strip() or (settings.ai.base_url or "")
        finds = local_ai.discover(configured, client)
        # 🔑 Der zweite, ausdrueckliche Schritt: das Netz absuchen. Ohne ihn
        #    findet die Einrichtung nur Rechner, die sich ohnehin zu erkennen
        #    geben — ein Windows-PC mit Grafikkarte irgendwo im Haus gehoert
        #    nicht dazu. 🔴 Nie von allein: 254 Verbindungen in ein Netz sehen
        #    von aussen aus wie ein Portscan.
        if scan:
            bekannt = {e["url"].rstrip("/") for e in finds}
            _hinweise = [settings.ai.base_url or ""] + [
                str(r.get("base_url") or "")
                for r in (getattr(settings.ai, "targets", None) or [])
                if isinstance(r, dict)]
            for e in local_ai.scan_netz(client_ip=client, hinweise=_hinweise):
                if e["url"].rstrip("/") not in bekannt:
                    finds.append(e)
                    bekannt.add(e["url"].rstrip("/"))
        best = finds[0] if finds else None
        return {
            "finds": finds,
            # Kept for anything still reading the old shape.
            "reachable": bool(best),
            "url": best["url"] if best else (configured or
                                             "http://127.0.0.1:%d" % local_ai.OLLAMA_PORT),
            "models": best["models"] if best else [],
            "suggested": best["suggested"] if best else "",
        }

    def _local_ai_apply(url: str, model: str, *, erreichbar: bool | None = None,
                        versucht: list | None = None) -> dict:
        """Write the setting AND ask the model whether it actually answers.

        🔴 "Saved" is not "works" — the same separation the upload path uses.
        The check goes straight at the address, so it holds even though the
        running classifier still references the old provider until a restart.
        """
        from .. import local_ai, settings_writer
        url = (url or "").strip().rstrip("/")
        model = (model or "").strip()
        if not url or not model:
            raise _http_fehler(400, "err.url_model_required")
        # The openai_compat provider expects an OpenAI-style /v1 base URL;
        # Ollama exposes that at /v1.
        base_url = url if url.endswith("/v1") else url + "/v1"
        ok, said = local_ai.ask(base_url, model)
        settings_writer.update_ai(
            provider="openai_compat", model=model, base_url=base_url,
            api_key=None, config_dir=settings.config_dir,
        )
        settings.ai.provider = "openai_compat"
        settings.ai.model    = model
        settings.ai.base_url = base_url

        # 🔴 HIER ENDETE DIESER WEG FRUEHER MIT `restart_required: True` — und
        #    damit gab es ZWEI Welten, die dasselbe beschrieben: die
        #    Grundeinstellung hier und die Rechenorte auf der Startseite. Wer
        #    hier einen Rechner waehlte, sah ihn dort nicht, und umgekehrt.
        #    Zwei Stellen fuer dieselbe Einstellung, und keine Antwort
        #    darauf, welche gilt — genau das.
        #
        # 🔑 Es ist EIN Zustand mit zwei Ansichten: der hier gewaehlte Rechner
        #    wird auch als Rechenort eingetragen (falls er noch nicht
        #    dasteht) und sofort aktiv — ohne Neustart, denn der Halter kann
        #    tauschen. Die Einstellungsseite ist damit der Weg fuer die ERSTE
        #    Einrichtung, die Startseite der fuers taegliche Umschalten; beide
        #    zeigen dieselbe Wahrheit.
        from .. import ai_targets as _t
        neu_aktiv, eingetragen = "", False
        # 🔴 EINE UNERREICHBARE ADRESSE WIRD NIE DAS AKTIVE ZIEL. Sie wird
        #    eingetragen (der Rechner kann spaeter hochfahren), aber gerechnet
        #    wird weiter dort, wo es geht. Anders herum stand eine
        #    Installation schon einmal ganz ohne Rechner da.
        if erreichbar is False:
            try:
                vorhandene = [dict(r) for r in
                              (getattr(settings.ai, "targets", None) or [])
                              if isinstance(r, dict)]
                if not any((r.get("base_url") or "").rstrip("/")
                           == base_url.rstrip("/") for r in vorhandene):
                    from urllib.parse import urlsplit as _us
                    rechner = _us(url).hostname or url
                    belegt = {r.get("key") for r in vorhandene}
                    sch, n = rechner, 2
                    while sch in belegt:
                        sch = f"{rechner}-{n}"; n += 1
                    vorhandene.append({"key": sch, "label": rechner,
                                       "provider": "openai_compat",
                                       "model": model, "base_url": base_url})
                    settings_writer.update_ai_targets(
                        targets=vorhandene, config_dir=settings.config_dir)
                    settings.ai.targets = vorhandene
                    eingetragen = True
            except Exception as exc:  # noqa: BLE001
                logger.warning("Ziel liess sich nicht eintragen: %s", exc)
            grund = ("DocuSort cannot reach this machine on any of its "
                     "addresses: " + ", ".join(versucht or [url]))
            return {"ok": True, "restart_required": False, "verified": False,
                    # 🔑 Die Begruendung gehoert in dasselbe Feld wie sonst die
                    #    Antwort des Modells — der Aufrufer liest EIN Feld.
                    "answer": grund, "provider": "openai_compat",
                    "base_url": base_url, "model": model,
                    "active": "", "added_target": eingetragen,
                    "reachable": False, "tried": versucht or [url],
                    "detail": grund}
        try:
            vorhandene = [dict(r) for r in
                          (getattr(settings.ai, "targets", None) or [])
                          if isinstance(r, dict)]
            schon = next(
                (r for r in vorhandene
                 if (r.get("base_url") or "").rstrip("/") == base_url.rstrip("/")),
                None)
            if schon is None and vorhandene:
                # Nur ergaenzen, wenn der Benutzer ueberhaupt Rechenorte fuehrt.
                # Wer keine hat, braucht keine — dann ist die Grundeinstellung
                # die ganze Wahrheit und eine Liste mit einem Eintrag waere
                # eine Auswahl ohne Wahl.
                from urllib.parse import urlsplit
                rechner = urlsplit(url).hostname or url
                belegt = {r.get("key") for r in vorhandene}
                schluessel, n = rechner, 2
                while schluessel in belegt:
                    schluessel = f"{rechner}-{n}"
                    n += 1
                vorhandene.append({"key": schluessel, "label": rechner,
                                   "provider": "openai_compat", "model": model,
                                   "base_url": base_url})
                settings_writer.update_ai_targets(
                    targets=vorhandene, config_dir=settings.config_dir)
                settings.ai.targets = vorhandene
                schon = vorhandene[-1]
                eingetragen = True
            elif schon is not None and schon.get("model") != model:
                schon["model"] = model
                settings_writer.update_ai_targets(
                    targets=vorhandene, config_dir=settings.config_dir)
                settings.ai.targets = vorhandene
            if schon and hasattr(classifier, "wechsle"):
                classifier.wechsle(schon["key"])
                settings_writer.update_ai_active_target(
                    key=schon["key"], config_dir=settings.config_dir)
                settings.ai.active_target = schon["key"]
                neu_aktiv = schon["key"]
        except Exception as exc:  # noqa: BLE001
            # 🔴 Das Speichern selbst ist schon passiert und gilt. Scheitert
            #    nur das Umschalten, ist der alte Rechenort weiter aktiv — und
            #    DANN stimmt „Neustart noetig" wieder, also sagen wir es.
            logger.warning("Grundeinstellung gespeichert, Umschalten ging "
                           "nicht: %s", exc)

        # Ohne Halter (KI war noch gar nicht eingerichtet) greift die neue
        # Einstellung erst beim naechsten Start — das ist dann die Wahrheit.
        sofort = bool(neu_aktiv) or hasattr(classifier, "wechsle")
        return {"ok": True, "restart_required": not sofort, "verified": ok,
                "answer": said, "provider": "openai_compat",
                "base_url": base_url, "model": model,
                "active": neu_aktiv, "added_target": eingetragen}

    # ------------------------------------------------- Rechenort umschalten
    # Gefordert: eilt ein Dokument, soll der schnelle Rechner es nehmen; hat
    # man Zeit und der andere nachts ohnehin nichts zu tun, soll er dort
    # laufen.
    #
    # 🔴 UND DAS MUSS BEI FREMDEN GENAUSO GEHEN. Hier steht keine Adresse und
    #    kein Rechnername — alles kommt aus `ai.targets` der config.yaml bzw.
    #    aus dem, was messbar vorhanden ist (siehe `ai_targets.py`). Wer nur
    #    einen Anbieter eingerichtet hat, bekommt eine Liste mit einem Eintrag
    #    und die Seite zeigt keinen Umschalter.
    #
    # 🔑 Beide Wege sind ADMIN-ONLY, und zwar ohne eine Zeile Arbeit: die
    #    Rechteverwaltung ist eine ERLAUBNISLISTE (`auth.USER_ALLOW`), also ist
    #    jede neue Route admin-only, bis jemand sie absichtlich oeffnet. Ein
    #    `deliver`-Konto (die Postwache) darf ohnehin nur `POST /upload`.

    def _ai_ziele_jetzt() -> tuple[list, str]:
        """Die waehlbaren Ziele und der Schluessel des laufenden."""
        from .. import ai_targets as _t
        verbunden = False
        try:
            from ..bridge.server import get_bridge
            verbunden = bool((get_bridge().info() or {}).get("connected"))
        except Exception:  # noqa: BLE001
            pass
        liste = _t.ziele(settings, bridge_verbunden=verbunden)
        laufend = getattr(classifier, "ziel", None)
        key = (getattr(laufend, "key", "")
               or _t.aktiver_schluessel(settings, liste))
        return liste, key

    def _aktiver_anbieter() -> str:
        """Welcher Anbieter rechnet GERADE. 🔴 Nie werfen — eine Seite ohne
        diese Angabe ist unvollstaendig, eine Seite mit Ausnahme ist kaputt."""
        try:
            from ..ai_targets import aktive_ai
            return (getattr(aktive_ai(classifier, settings.ai), "provider", "")
                    or "")
        except Exception:  # noqa: BLE001
            return getattr(settings.ai, "provider", "") or ""

    def _ai_ziel_kurz() -> dict[str, Any]:
        """Fuer die Startseite: nur Name und Anzahl, keine Adressen. Nie
        werfen — eine Seite ohne diese Angabe ist unvollstaendig, eine Seite
        mit Ausnahme ist kaputt."""
        try:
            liste, key = _ai_ziele_jetzt()
            jetzt = next((t for t in liste if t.key == key), None)
            # 🔴 Gemessen, nicht geraten — und OHNE Adresse: diese Antwort
            #    sieht jedes angemeldete Konto.
            from .. import ai_targets as _t
            from .. import ai_pool as _p
            lage = _t.zustaende(liste)
            # 🔑 Dieselbe Messung dient zwei Zwecken. Die Startseite fragt
            #    ohnehin im Sekundentakt nach — der Verteiler bekommt damit
            #    einen viel frischeren Blick, als der Waechter im
            #    Zwei-Minuten-Takt liefern koennte, und ein Rechner, der
            #    zurueckkommt, wird fast sofort wieder benutzt.
            _p.setze_zustaende(lage)
            meiner = lage.get(key) or {}
            tot = sum(1 for z in lage.values()
                      if z.get("zustand") == _t.ZUSTAND_TOT)
            stand = _p.stand(liste)
            # WAS JEDER RECHENORT GERADE TUT UND WIE SCHNELL ER IST — der Teil,
            # der „ruhig schnattern" darf. Er haengt an DIESER Abfrage, weil
            # die Startseite sie ohnehin alle zweieinhalb Sekunden stellt; die
            # Karten sind damit so lebendig wie die Arbeit selbst.
            #
            # 🔴 HIER STEHT KEINE ADRESSE. Diese Antwort sieht jedes
            #    angemeldete Konto, nicht nur ein Admin — Name, Zustand und
            #    Geschwindigkeit ja, wo der Rechner im Netz steht nicht.
            orte = {}
            for t in liste:
                z = lage.get(t.key) or {}
                l = stand.get(t.key) or {}
                orte[t.key] = {
                    "label": t.label or t.model or t.provider,
                    "zustand": z.get("zustand") or _t.ZUSTAND_OFFEN,
                    "geladen": z.get("geladen"),
                    "rechenwerk": z.get("rechenwerk") or "",
                    "s_pro_dokument": l.get("s_pro_dokument"),
                    "verlauf": l.get("verlauf") or [],
                    "wartend": l.get("wartend") or 0,
                    "rechnet_seit_s": l.get("rechnet_seit_s"),
                    "rechnet_an": l.get("rechnet_an") or "",
                }
            # 🔑 Die Ampel fuer die KI als Ganzes — gruen, gelb, rot. Sie
            #    fragt, ob IRGENDEIN Rechenort rechnen kann, nicht nur der
            #    gewaehlte; siehe `ai_pool.ampel`.
            gesamt = _p.ampel(orte, key)
            gesamt["modell"] = next((t.model for t in liste
                                     if t.key == gesamt.get("ort")), "") or ""
            return {
                "key": key,
                "label": getattr(jetzt, "label", "") or "",
                "anzahl": len(liste),
                "ampel": gesamt,
                "zustand": meiner.get("zustand") or _t.ZUSTAND_OFFEN,
                "geladen": meiner.get("geladen"),
                "rechenwerk": meiner.get("rechenwerk") or "",
                "tot": tot,
                # „auto" = DocuSort waehlt je Dokument selbst; „fest" = der
                # gewaehlte Rechner, mit Ausweichweg.
                "verteilen": getattr(settings.ai, "verteilen", "auto"),
                "orte": orte,
                "bereit": sum(1 for z in lage.values()
                              if z.get("zustand") == _t.ZUSTAND_BEREIT),
                # Ohne Halter kann nicht gewechselt werden (etwa in Tests, die
                # einen echten Classifier einsetzen). Das ehrlich sagen, statt
                # einen Umschalter zu zeigen, der nichts tut.
                "umschaltbar": hasattr(classifier, "wechsle"),
            }
        except Exception:  # noqa: BLE001
            return {"key": "", "label": "", "anzahl": 0, "umschaltbar": False,
                    "zustand": "offen", "tot": 0, "verteilen": "auto",
                    "orte": {}, "bereit": 0, "rechenwerk": "",
                    "ampel": {"farbe": "offen", "ort": "", "label": "",
                              "fehlt": [], "s_pro_dokument": None,
                              "modell": ""}}

    @app.get("/api/ai/targets")
    def api_ai_targets():
        """Alle Rechenorte dieser Installation, samt dem laufenden — und was
        jeder gerade MACHT.

        🔴 Ein Name ist kein Zustand. Vorher nannten die Knoepfe nur, wie ein
        Ziel heisst; ob dort etwas antwortet, erfuhr man erst, wenn ein
        Dokument darauf scheiterte. Die Zustaende werden hier gemessen, nicht
        aus der Konfiguration geschlossen — nebeneinander, mit kurzer
        Zeitgrenze, damit ein toter Rechner die Seite nicht aufhaelt.
        """
        from .. import ai_targets as _t
        from .. import ai_pool as _p
        liste, key = _ai_ziele_jetzt()
        lage = _t.zustaende(liste)
        _p.setze_zustaende(lage)
        stand = _p.stand(liste)
        raus = []
        for ziel in liste:
            d = ziel.as_dict()
            d["state"] = lage.get(ziel.key) or {"zustand": _t.ZUSTAND_OFFEN}
            # 🔑 WAS DIESER RECHNER WIRKLICH LEISTET — gemessen an den echten
            #    Einordnungen dieser Installation, nicht an Kernen oder RAM.
            #    Von einer fremden Maschine ist CPU und Speicher nicht zu
            #    erfahren, ohne dort etwas zu installieren; die Sekunden je
            #    Dokument dagegen gehoeren uns, denn wir warten darauf.
            d["last"] = stand.get(ziel.key) or {}
            raus.append(d)
        return {
            "active": key,
            "switchable": hasattr(classifier, "wechsle"),
            "verteilen": getattr(settings.ai, "verteilen", "auto"),
            "targets": raus,
        }

    @app.post("/api/ai/target/wake")
    def api_ai_target_wake(payload: dict):
        """Das Modell eines Ziels in den Speicher holen — ohne einzuordnen.

        🔑 Ein kaltes Modell kostet rund 30 Sekunden zusaetzlich auf die erste
        Anfrage. Wer gleich ein Dokument durchschicken will, weckt vorher.
        """
        from .. import ai_targets as _t
        key = str((payload or {}).get("key") or "").strip()
        liste, _ = _ai_ziele_jetzt()
        ziel = next((t for t in liste if t.key == key), None)
        if ziel is None:
            raise _http_fehler(404, "err.target_unknown", key=key)
        ergebnis = _t.aufwecken(ziel)
        if not ergebnis.get("ok"):
            raise _http_fehler(502, "err.wake_failed") if not ergebnis.get("grund") else HTTPException(502, str(ergebnis["grund"]))
        return {"ok": True, "state": _t.zustand(ziel)}

    @app.post("/api/ai/target/pull")
    def api_ai_target_pull(payload: dict):
        """Das fehlende Modell auf den Zielrechner holen.

        🔴 Das dauert Minuten bis Stunden. Es laeuft deshalb in einem eigenen
        Faden UND steht im Werkregister — sonst sagt die Startseite „aktuell
        laeuft nichts", waehrend mehrere Gigabyte ueber die Leitung gehen.
        """
        import threading
        from .. import activity as _activity, ai_targets as _t
        key = str((payload or {}).get("key") or "").strip()
        liste, _ = _ai_ziele_jetzt()
        ziel = next((t for t in liste if t.key == key), None)
        if ziel is None:
            raise _http_fehler(404, "err.target_unknown", key=key)
        marke = f"{ziel.model} → {ziel.label or ziel.key}"
        laufend = any(w.get("name") == marke
                      for w in _activity.work_snapshot())
        if laufend:
            return {"ok": True, "schon_dabei": True, "name": marke}

        def _holen():
            _activity.work_begin(marke)
            _activity.work_stage(marke, _activity.STAGE_MODEL)
            try:
                ergebnis = _t.modell_holen(ziel)
                if ergebnis.get("ok"):
                    logger.info("Modell %s auf %s geholt", ziel.model, ziel.key)
                else:
                    logger.error("Modell %s auf %s: %s", ziel.model, ziel.key,
                                 ergebnis.get("grund"))
            finally:
                _activity.work_end(marke)

        threading.Thread(target=_holen, daemon=True,
                         name="modell-holen").start()
        return {"ok": True, "schon_dabei": False, "name": marke}

    @app.post("/api/ai/target")
    def api_ai_target(payload: dict):
        """Auf einen anderen Rechenort umstellen — OHNE Neustart.

        🔴 Deshalb meldet diese Antwort kein `restart_required`, anders als
        `/api/local-ai/apply`: dort wird die GRUNDEINSTELLUNG geschrieben, hier
        wird nur das laufende Ziel getauscht. Ein Neustart wuerde jede laufende
        Texterkennung wegwerfen — und genau fuer „mal schnell den anderen
        Rechner" ist dieser Weg gedacht.
        """
        from .. import ai_targets as _t, settings_writer
        key = str((payload or {}).get("key") or "").strip()
        if not key:
            raise _http_fehler(400, "err.key_required")
        if not hasattr(classifier, "wechsle"):
            # Kein Halter — etwa weil die KI nicht eingerichtet ist.
            raise _http_fehler(409, "err.no_switchable")
        try:
            ziel = classifier.wechsle(key)
        except KeyError:
            raise _http_fehler(404, "err.target_unknown", key=key)
        except Exception as exc:  # noqa: BLE001
            # 🔑 Der Halter laesst bei einem Baufehler das ALTE Ziel stehen, die
            #    Installation bleibt also arbeitsfaehig. Das gehoert in die
            #    Antwort, damit niemand glaubt, es sei nun gar nichts aktiv.
            logger.error("KI-Ziel %s laesst sich nicht aufbauen: %s", key, exc)
            raise _http_fehler(502, "err.target_build_failed", key=key, grund=exc)
        # Merken, damit der Wechsel einen Neustart uebersteht. Scheitert das
        # Schreiben, ist der Wechsel trotzdem schon wirksam — das sagen wir,
        # statt ihn zurueckzunehmen.
        gemerkt = True
        try:
            settings_writer.update_ai_active_target(
                key=ziel.key, config_dir=settings.config_dir)
            settings.ai.active_target = ziel.key
            # Der Halter hat beim Wechsel schon auf „fest" gestellt — eine
            # Wahl von Hand ist eine Wahl. Hier wird sie nur haltbar gemacht,
            # damit sie einen Neustart uebersteht.
            settings_writer.update_ai_verteilen(
                modus="fest", config_dir=settings.config_dir)
        except Exception as exc:  # noqa: BLE001
            gemerkt = False
            logger.warning("KI-Ziel %s laeuft, liess sich aber nicht merken: %s",
                           ziel.key, exc)
        liste, _ = _ai_ziele_jetzt()
        return {
            "ok": True, "active": ziel.key, "label": ziel.label,
            "provider": ziel.provider, "model": ziel.model,
            "verteilen": getattr(settings.ai, "verteilen", "fest"),
            "persisted": gemerkt, "restart_required": False,
            "runtime": _modell_laeuft_auf(),
            "targets": [t.as_dict() for t in liste],
        }

    @app.post("/api/ai/verteilen")
    def api_ai_verteilen(payload: dict):
        """Selbst verteilen oder bei einem Rechner bleiben.

        Gefordert war, dass DocuSort selbst umschaltet: faellt ein Rechenort
        aus, rechnet der andere; ist er wieder da, wieder er — und bei viel
        Last beide.

        🔑 Das ist die Vorgabe und braucht keine Bedienung — der Schalter ist
        fuer den anderen Fall da: wer aus einem Grund, den nur er kennt, genau
        einen Rechner will — etwa, weil nachts ohnehin der langsamere laufen
        soll —, stellt auf `fest`. Auch dann bleibt der Ausweichweg:
        faellt der gewaehlte Rechner aus, rechnet ein anderer, statt das
        Dokument liegen zu lassen.
        """
        from .. import settings_writer
        modus = str((payload or {}).get("modus") or "").strip().lower()
        if modus not in ("auto", "fest"):
            raise _http_fehler(400, "err.modus_invalid")
        # 🔴 Erst die laufende Einstellung, dann die Datei. Scheitert das
        #    Schreiben, arbeitet DocuSort trotzdem schon so — das sagen wir,
        #    statt die Aenderung stillschweigend zurueckzunehmen.
        settings.ai.verteilen = modus
        gemerkt = True
        try:
            settings_writer.update_ai_verteilen(
                modus=modus, config_dir=settings.config_dir)
        except Exception as exc:  # noqa: BLE001
            gemerkt = False
            logger.warning("Verteilmodus %s laeuft, liess sich aber nicht "
                           "merken: %s", modus, exc)
        logger.info("Rechenort-Wahl: %s", modus)
        return {"ok": True, "verteilen": modus, "persisted": gemerkt}

    # ------------------------------- Rechner finden, anlegen, wieder loswerden
    # Der Weg, den der Auftrag beschreibt: ein Knopfdruck ermittelt, welche
    # Hardware in der Umgebung ueberhaupt da ist, laedt das Modell und benutzt
    # es kuenftig — oder laesst zwischen mehreren Geraeten waehlen.
    #
    # 🔴 UND WIEDER WEG: die Modelle muessen sich ohne groessere Umstaende
    #    von der Hardware loeschen lassen. Mehrere Gigabyte,
    #    die niemand mehr braucht, auf einem Rechner, zu dem man sich sonst
    #    erst per SSH verbinden muesste.

    def _ziel_konfig() -> list[dict]:
        """Die Rechenorte, wie sie in der config.yaml STEHEN — nicht die
        abgeleiteten. Nur diese lassen sich aendern."""
        return [dict(r) for r in (getattr(settings.ai, "targets", None) or [])
                if isinstance(r, dict)]

    @app.post("/api/ai/targets/discover")
    def api_ai_discover(request: Request, payload: dict | None = None):
        """Welche Rechner im Haus koennen rechnen?

        Ohne `scan` werden nur die Adressen gefragt, die sich ohnehin zu
        erkennen geben — darunter die Gegenstelle dieses Browsers, also der
        Rechner, an dem gerade jemand sitzt. Das fasst kein fremdes Geraet an.

        🔴 Mit `scan` wird das eigene /24 abgesucht. Das ist ein bewusster
        Schritt und darum ein eigener Schalter: 254 Verbindungen in ein Netz
        sehen von aussen aus wie ein Portscan, und in einem Firmennetz ist das
        ein Vorfall. Niemals beim Laden einer Seite, immer nur auf Knopfdruck.
        """
        from .. import local_ai
        scan = bool((payload or {}).get("scan"))
        klient = getattr(getattr(request, "client", None), "host", "") or ""
        gefunden = local_ai.discover(settings.ai.base_url or "", klient)
        bekannt = {e["url"].rstrip("/") for e in gefunden}
        if scan:
            # 🔴 Das Netz des BROWSERS, nicht das eigene: DocuSort läuft meist
            #    in einem Container, dessen eigene Adresse im Docker-Netz liegt
            #    (irgendwo in 172.16/12). Von dort „das eigene /24" zu scannen
            #    durchsucht das Docker-Netz und findet darin das Gateway — den
            #    eigenen Wirt, angezeigt als eine Adresse, die zu keinem
            #    Geraet im Haus passt. Die Rechner im Haus
            #    findet man so nie.
            # 🔑 Die schon eingetragenen Rechner als Hinweis mitgeben: sie
            #    verraten das Hausnetz, wenn der Browser ueber einen Tunnel
            #    kommt und seine Adresse nichts darueber sagt.
            _hinweise = [settings.ai.base_url or ""] + [
                str(r.get("base_url") or "") for r in _ziel_konfig()]
            for e in local_ai.scan_netz(client_ip=klient, hinweise=_hinweise):
                if e["url"].rstrip("/") not in bekannt:
                    gefunden.append(e)
                    bekannt.add(e["url"].rstrip("/"))
        # Was davon ist schon eingetragen? Sonst legt jemand denselben Rechner
        # zweimal an und waehlt danach zwischen zwei gleichen Knoepfen.
        schon = {(r.get("base_url") or "").rstrip("/").removesuffix("/v1").rstrip("/")
                 for r in _ziel_konfig()}
        for e in gefunden:
            e["known"] = e["url"].rstrip("/") in schon
        return {"found": gefunden, "scanned": scan}

    @app.post("/api/ai/targets/add")
    def api_ai_target_add(payload: dict):
        """Einen gefundenen Rechner als Rechenort eintragen."""
        from .. import ai_targets as _t, settings_writer
        url = str((payload or {}).get("url") or "").strip().rstrip("/")
        model = str((payload or {}).get("model") or "").strip()
        label = str((payload or {}).get("label") or "").strip()
        if not url or not model:
            raise _http_fehler(400, "err.url_model_required")
        basis = url if url.endswith("/v1") else url + "/v1"
        from urllib.parse import urlsplit
        rechner = urlsplit(url).hostname or url
        # 🔑 Ein Fund im Tailnet heisst sonst nur „100.x.y.z" — Tailscale
        #    kennt den Namen des Rechners, also steht der auf der Karte.
        if not label or label == rechner:
            try:
                from .. import tailscale as _ts
                label = _ts.name_von(rechner) or label
            except Exception:  # noqa: BLE001 — ein Name ist Zierde, kein Muss
                pass
        schluessel = str((payload or {}).get("key") or "").strip() or rechner
        # 🔑 Schluessel muessen eindeutig sein — sonst zeigt ein gemerkter
        #    Wechsel spaeter auf den falschen Rechner.
        vorhanden = _ziel_konfig()
        belegt = {r.get("key") for r in vorhanden}
        grund, n = schluessel, 2
        while schluessel in belegt:
            schluessel = f"{grund}-{n}"
            n += 1
        vorhanden.append({
            "key": schluessel, "label": label or rechner,
            "provider": "openai_compat", "model": model, "base_url": basis,
        })
        settings_writer.update_ai_targets(targets=vorhanden,
                                          config_dir=settings.config_dir)
        settings.ai.targets = vorhanden
        # Ein gleich benannter Schluessel koennte frueher auf etwas anderes
        # gezeigt haben — den alten Bau wegwerfen, statt ihn zu erben.
        if hasattr(classifier, "vergiss"):
            classifier.vergiss(schluessel)
        liste, aktiv = _ai_ziele_jetzt()
        return {"ok": True, "key": schluessel,
                "targets": [t.as_dict() for t in liste], "active": aktiv}

    @app.post("/api/ai/targets/remove")
    def api_ai_target_remove(payload: dict):
        """Einen Rechenort aus der Liste nehmen. Das loescht nichts auf dem
        Rechner selbst — nur DocuSort hoert auf, ihn anzubieten."""
        from .. import settings_writer
        key = str((payload or {}).get("key") or "").strip()
        if not key:
            raise _http_fehler(400, "err.key_required")
        vorhanden = _ziel_konfig()
        bleibt = [r for r in vorhanden if r.get("key") != key]
        if len(bleibt) == len(vorhanden):
            raise _http_fehler(404, "err.target_unknown", key=key)
        settings_writer.update_ai_targets(targets=bleibt,
                                          config_dir=settings.config_dir)
        settings.ai.targets = bleibt
        # 🔴 Lief dieser Rechenort gerade, muss etwas anderes uebernehmen —
        #    sonst zeigt die Installation auf einen Ort, den es nicht mehr gibt.
        liste, aktiv = _ai_ziele_jetzt()
        # Der gebaute Klassifizierer dieses Ziels ist jetzt wertlos.
        if hasattr(classifier, "vergiss"):
            classifier.vergiss(key)
        if (getattr(classifier, "ziel", None)
                and classifier.ziel.key == key and liste):
            try:
                # 🔴 `von_hand=False`: hier loescht jemand einen Rechner, er
                #    waehlt keinen. Ein Zwangswechsel darf die automatische
                #    Verteilung nicht stillschweigend abschalten.
                classifier.wechsle(liste[0].key, von_hand=False)
                settings_writer.update_ai_active_target(
                    key=liste[0].key, config_dir=settings.config_dir)
                settings.ai.active_target = liste[0].key
                aktiv = liste[0].key
            except Exception as exc:  # noqa: BLE001
                logger.error("Nach dem Entfernen von %s liess sich nicht "
                             "umschalten: %s", key, exc)
        return {"ok": True, "targets": [t.as_dict() for t in liste],
                "active": aktiv}

    @app.post("/api/ai/target/model/delete")
    def api_ai_model_delete(payload: dict):
        """Ein Modell auf dem Zielrechner loeschen — gibt Gigabyte frei.

        🔴 Nicht rueckgaengig zu machen. Die Oberflaeche fragt vorher nach;
        hier wird zusaetzlich das Modell verweigert, das dieser Rechenort
        gerade BENUTZT, solange er der aktive ist — sonst loescht ein Klick
        die Grundlage der laufenden Einordnung.
        """
        from .. import local_ai
        key = str((payload or {}).get("key") or "").strip()
        model = str((payload or {}).get("model") or "").strip()
        liste, aktiv = _ai_ziele_jetzt()
        ziel = next((t for t in liste if t.key == key), None)
        if ziel is None:
            raise _http_fehler(404, "err.target_unknown", key=key)
        if not model:
            raise _http_fehler(400, "err.model_required")
        if key == aktiv and model.split(":latest")[0] == (
                ziel.model or "").split(":latest")[0]:
            raise _http_fehler(409, "err.model_in_use")
        ok, grund = local_ai.modell_loeschen(ziel.base_url, model)
        if not ok:
            raise _http_fehler(502, "err.delete_failed") if not grund else HTTPException(502, str(grund))
        logger.info("Modell %s auf %s geloescht", model, key)
        from .. import ai_targets as _t
        return {"ok": True, "state": _t.zustand(ziel)}

    # ------------------------------------------- Der eine Knopf: lokal rechnen
    # Die Vorgabe: jemand installiert das Programm, ohne zu wissen, dass auf
    # seinem Rechner ueberhaupt ein lokales Modell laufen koennte. Ein Klick
    # soll ihm zeigen, dass es geht, das Modell holen — und danach muss alles
    # sofort funktionieren.
    #
    # 🔑 DAS GEHT NUR, WEIL DER OLLAMA-DIENST SCHON DA IST. DocuSort hat
    #    bewusst KEINEN Zugriff auf Docker — der Socket waere root auf dem
    #    Wirt. Es kann also keinen Container starten. Was es kann: einen
    #    laufenden Ollama finden und ihm sagen, er soll ein Modell holen. Der
    #    Dienst steht darum in der ausgelieferten compose-Datei und laeuft von
    #    Anfang an mit; geladen wird erst auf diesen Knopf.
    #
    # 🔴 Und wenn die Maschine es nicht kann, wird das GESAGT — vor dem
    #    Download, nicht danach. Ein Modell, das nicht hineinpasst, ist nicht
    #    langsam, es ist kaputt: das System lagert aus, ein Dokument dauert
    #    Stunden, und von aussen sieht das aus, als sei DocuSort defekt.

    @app.get("/api/local-ai/offer")
    def api_local_ai_offer(request: Request):
        """Kann dieser Rechner lokal rechnen — und lohnt es, das anzubieten?

        Beantwortet alles, was die Karte auf der Startseite braucht, in einer
        Anfrage: Hardware, ein erreichbarer Ollama, laeuft schon etwas.
        """
        from .. import hardware, local_ai, ai_targets as _t
        # 🔑 Gemessen wird der Rechner, auf dem DOCUSORT laeuft. Genau dort
        #    steht beim Ein-Knopf-Weg auch der Ollama-Dienst — derselbe Wirt,
        #    also dieselben Grenzen. Laeuft das Modell spaeter woanders, sagt
        #    `Provider.runtime()` die Wahrheit ueber jene Maschine.
        hw = hardware.pruefe()
        klient = getattr(getattr(request, "client", None), "host", "") or ""
        gefunden = local_ai.discover(settings.ai.base_url or "", klient)
        schon_lokal = (settings.ai.provider in ("openai_compat", "bridge"))
        laeuft = _t.hol_stand()
        return {
            "hardware": hw,
            "found": gefunden,
            "already_local": schon_lokal,
            # Anbieten lohnt, wenn ein Ollama erreichbar ist UND die Maschine
            # es tragen kann. Sonst steht da ein Knopf, der nur enttaeuscht.
            "can_offer": bool(gefunden) and hw.get("urteil") != "nein",
            "pulling": {k: v for k, v in laeuft.items() if v.get("laeuft")},
        }

    @app.post("/api/local-ai/enable")
    def api_local_ai_enable(request: Request):
        """Ein Klick: Modell holen, eintragen, umschalten.

        Der Download laeuft im Hintergrund; der Fortschritt steht unter
        `GET /api/local-ai/enable/status`. 🔴 Eine Route, die mehrere Gigabyte
        lang nicht antwortet, laeuft in jede Zeitgrenze, die ein Browser oder
        ein Proxy kennt.
        """
        import threading
        from .. import hardware, local_ai, settings_writer
        from .. import ai_targets as _t, activity as _activity

        hw = hardware.pruefe()
        if hw.get("urteil") == "nein":
            raise _http_fehler(409, "err.not_enough_memory")
        modell = str(hw.get("modell") or hardware.MODELL_GROSS)

        klient = getattr(getattr(request, "client", None), "host", "") or ""
        gefunden = local_ai.discover(settings.ai.base_url or "", klient)
        if not gefunden:
            raise _http_fehler(503, "err.no_local_ai_service")
        wurzel = gefunden[0]["url"].rstrip("/")
        basis = wurzel if wurzel.endswith("/v1") else wurzel + "/v1"

        # Ist das Modell schon da, braucht es keinen Download — dann ist der
        # Knopf in einer Sekunde fertig statt in einer Stunde.
        vorhanden = gefunden[0].get("models") or []
        da = any(m == modell or m.split(":latest")[0] == modell
                 for m in vorhanden)

        from urllib.parse import urlsplit
        rechner = urlsplit(wurzel).hostname or "lokal"
        ziel = _t.Target(key="lokal", label=rechner, provider="openai_compat",
                         model=modell, base_url=basis)

        def _fertigstellen() -> None:
            """Eintragen und umschalten — erst wenn das Modell wirklich da ist."""
            settings_writer.update_ai(
                provider="openai_compat", model=modell, base_url=basis,
                api_key=None, config_dir=settings.config_dir)
            settings.ai.provider = "openai_compat"
            settings.ai.model = modell
            settings.ai.base_url = basis
            try:
                if hasattr(classifier, "wechsle"):
                    liste = _t.ziele(settings, bridge_verbunden=False)
                    passend = next(
                        (z for z in liste
                         if (z.base_url or "").rstrip("/") == basis.rstrip("/")),
                        None)
                    if passend is not None:
                        classifier.wechsle(passend.key)
                        settings_writer.update_ai_active_target(
                            key=passend.key, config_dir=settings.config_dir)
                        settings.ai.active_target = passend.key
            except Exception as exc:  # noqa: BLE001
                logger.warning("Lokales Modell eingetragen, Umschalten ging "
                               "nicht: %s", exc)

        if da:
            _fertigstellen()
            logger.info("Lokales Modell %s war schon da — sofort aktiv", modell)
            return {"ok": True, "model": modell, "downloading": False,
                    "ready": True, "hardware": hw}

        marke = f"{modell} → {rechner}"

        def _holen() -> None:
            _activity.work_begin(marke)
            _activity.work_stage(marke, _activity.STAGE_MODEL)
            try:
                ergebnis = _t.modell_holen(ziel)
                if ergebnis.get("ok"):
                    logger.info("Lokales Modell %s geholt — wird eingetragen",
                                modell)
                    _fertigstellen()
                else:
                    logger.error("Lokales Modell %s: %s", modell,
                                 ergebnis.get("grund"))
            finally:
                _activity.work_end(marke)

        threading.Thread(target=_holen, daemon=True, name="modell-erst").start()
        return {"ok": True, "model": modell, "downloading": True,
                "ready": False, "hardware": hw,
                "bytes": hw.get("modell_bytes") or 0}

    @app.get("/api/local-ai/enable/status")
    def api_local_ai_enable_status():
        """Wie weit ist der Download, und laeuft es schon?"""
        from .. import ai_targets as _t
        stand = _t.hol_stand()
        laufend = {k: v for k, v in stand.items() if v.get("laeuft")}
        return {
            "pulling": laufend,
            "last": {k: v for k, v in stand.items() if not v.get("laeuft")},
            "provider": settings.ai.provider,
            "model": settings.ai.model,
            "ready": settings.ai.provider in ("openai_compat", "bridge")
                     and not laufend,
        }

    @app.post("/api/local-ai/apply")
    def api_local_ai_apply(payload: dict):
        return _local_ai_apply(payload.get("url") or "", payload.get("model") or "")

    # ------------------------------------------------- one-click setup script
    # For the install that has no Ollama yet. The administrator downloads a
    # launcher with this server's address and a short-lived ticket baked in,
    # double-clicks it ON THE MACHINE THE MODEL SHOULD RUN ON, and the script
    # installs Ollama, binds it where DocuSort can reach it, pulls a model,
    # writes the setting — and then asks DOCUSORT whether it works.
    SETUP_SCRIPT = "docusort_ollama_setup.py"

    def _zipped(inner: str, body: str) -> bytes:
        """🔴 A browser drops the executable bit when it saves a download, and
        macOS then refuses the double-click with "you don't have permission".
        Inside a zip the Unix mode survives."""
        import io as _io, zipfile as _zip
        buf = _io.BytesIO()
        with _zip.ZipFile(buf, "w", _zip.ZIP_DEFLATED) as zf:
            zi = _zip.ZipInfo(inner, date_time=(2026, 1, 1, 0, 0, 0))
            zi.create_system = 3               # Unix
            zi.external_attr = (0o755 << 16)   # rwxr-xr-x
            zf.writestr(zi, body)
        return buf.getvalue()

    @app.get("/api/local-ai/setup-script")
    def api_local_ai_setup_script():
        """The setup script itself. No secret in here — it is the same file
        that ships in the public repository; the ticket travels in the
        launcher, not in this."""
        from fastapi.responses import PlainTextResponse
        path = Path(__file__).resolve().parent / "static" / "scripts" / SETUP_SCRIPT
        try:
            return PlainTextResponse(path.read_text(encoding="utf-8"),
                                     media_type="text/x-python; charset=utf-8")
        except OSError as exc:
            raise _http_fehler(404, "err.setup_script_missing", grund=exc)

    @app.get("/api/local-ai/installer")
    def api_local_ai_installer(request: Request, os: str = "mac"):
        """A ready-to-run launcher: fetch the script, run it, hand it this
        server's address and a ticket. Three lines — the work is in the
        script, one file for all three systems instead of three that drift."""
        from .. import local_ai
        from fastapi.responses import Response
        scheme = request.headers.get("x-forwarded-proto", request.url.scheme).split(",")[0].strip()
        host   = request.headers.get("host") or request.url.netloc
        origin = f"{scheme}://{host}".rstrip("/")
        script = f"{origin}/api/local-ai/setup-script"
        ticket = local_ai.new_setup_ticket()
        # 🔴 Der Name trug nur die IP. Zieht DocuSort auf einen anderen Port,
        #    heisst der neue Launcher genau wie der alte — und ein Nutzer hat
        #    den alten gestartet, der noch auf :8080 zeigte. Die Fehlermeldung
        #    war dann `curl: (7) Could not connect`, und er schloss daraus, er
        #    muesse einen Port weiterleiten. Der Port gehoert in den Namen.
        short  = host.replace(":", "-")
        # DocuSort's own certificate is usually self-signed — the script has
        # to be told, it never skips verification on its own.
        extra = " --insecure" if scheme == "https" else ""
        os_norm = (os or "").lower()

        # 🔴 Never skip certificate checking silently. Try it properly first
        # and say out loud when falling back — a self-signed DocuSort is the
        # normal case, an unnoticed man in the middle is not.
        # 🔴 Die alte Zwischenmeldung behauptete einen Grund, den sie nicht
        #    kannte: bei einem unerreichbaren DocuSort stand da „Certificate not
        #    trusted", obwohl niemandes Zertifikat etwas damit zu tun hatte.
        #    Und schlug auch der zweite Versuch fehl, blieb nur curls nackte
        #    Zeile stehen. Jetzt sagt der Launcher, was wirklich los ist.
        nicht_da = [
            '    echo ""',
            f'    echo "  DocuSort did not answer at {origin}"',
            '    echo ""',
            '    echo "  This launcher was made for that exact address, and it is"',
            '    echo "  the address DocuSort had when you downloaded it. If DocuSort"',
            '    echo "  has moved since - another port, another machine - then this"',
            '    echo "  file is simply out of date. You do not have to forward"',
            '    echo "  or change any port: open DocuSort in your browser, go to"',
            '    echo "  Settings, Local AI, and download the launcher again."',
            '    echo ""',
            '    echo "  Nothing on this machine was changed."',
            '    exit 1',
        ]
        hol = "\n".join(
            [f'curl -fsSL "{script}" -o "$DIR/setup.py" || {{',
             '  echo "  First attempt failed - retrying without certificate check"',
             '  echo "  (normal for a self-signed DocuSort on your own network)."',
             f'  curl -fsSLk "{script}" -o "$DIR/setup.py" || {{'] + nicht_da + ['  }', '}'])

        if os_norm in ("mac", "macos", "darwin"):
            body = "\n".join([
                "#!/bin/bash",
                "# DocuSort - set up a local model (Ollama). Double-click me.",
                "# If macOS blocks the first start: right-click -> Open.",
                "set -e",
                'echo "DocuSort - local model setup"',
                'DIR="$(mktemp -d -t docusort_ollama)"',
                "trap 'rm -rf \"$DIR\"' EXIT",
                hol,
                f'/usr/bin/env python3 "$DIR/setup.py" --docusort "{origin}" '
                f'--ticket "{ticket}"{extra}',
                "",
            ])
            name, media = f"docusort-ollama-{short}-mac.zip", "application/zip"
            content = _zipped(f"docusort-ollama-{short}.command", body)
        elif os_norm == "linux":
            body = "\n".join([
                "#!/bin/bash",
                "# DocuSort - set up a local model (Ollama).",
                "set -e",
                'DIR="$(mktemp -d -t docusort_ollama.XXXXXX)"',
                "trap 'rm -rf \"$DIR\"' EXIT",
                hol,
                f'python3 "$DIR/setup.py" --docusort "{origin}" --ticket "{ticket}"{extra}',
                "",
            ])
            name, media = f"docusort-ollama-{short}-linux.zip", "application/zip"
            content = _zipped(f"docusort-ollama-{short}.sh", body)
        elif os_norm in ("win", "windows"):
            # 🔴 ONE percent sign. `%%TEMP%%` is taken literally by a .bat —
            # visible only in the generated file, never in this source.
            # curl.exe ships with Windows 10 1803 and later, so the fetch
            # looks exactly like the one on the other two systems.
            content = "\r\n".join([
                "@echo off",
                "REM DocuSort -- set up a local model (Ollama). Double-click me.",
                "set DEST=%TEMP%\\docusort_ollama_setup.py",
                f'curl -fsSL "{script}" -o "%DEST%"',
                "if errorlevel 1 (",
                "  echo   First attempt failed - retrying without certificate check",
                "  echo   ^(normal for a self-signed DocuSort on your own network^).",
                f'  curl -fsSLk "{script}" -o "%DEST%"',
                ")",
                "if errorlevel 1 (",
                "  echo.",
                f"  echo   DocuSort did not answer at {origin}",
                "  echo.",
                "  echo   This launcher was made for that exact address. If DocuSort",
                "  echo   has moved since -- another port, another machine -- then",
                "  echo   this file is out of date. You do not have to forward or",
                "  echo   change any port: open DocuSort in your browser, go to",
                "  echo   Settings, Local AI, and download the launcher again.",
                "  echo.",
                "  echo   Nothing on this machine was changed.",
                "  pause",
                "  exit /b 1",
                ")",
                f'python "%DEST%" --docusort "{origin}" --ticket "{ticket}"{extra}',
                'del "%DEST%" >nul 2>&1',
                "pause",
                "",
            ]).encode("utf-8")
            name, media = f"docusort-ollama-{short}.bat", "application/x-bat"
        else:
            raise _http_fehler(400, "err.os_unknown", os=os)

        return Response(
            content=content, media_type=media,
            headers={"Content-Disposition": f'attachment; filename="{name}"',
                     # The ticket is in the body — nothing may cache this.
                     "Cache-Control": "no-store, max-age=0"},
        )

    @app.post("/api/local-ai/ticket-check")
    def api_local_ai_ticket_check(payload: dict):
        """Gilt dieser Zettel noch? Fragt, ohne ihn zu verbrauchen.

        🔴 Der Einrichter hat ihn bisher erst benutzt, wenn alles getan war —
        Ollama installiert, gebunden, Modell heruntergeladen. Ein Nutzer sah
        gigabyteweise zusehen und dann „ticket invalid or expired". Die Frage
        kostet nichts; sie gehoert an den ANFANG.
        """
        from .. import local_ai
        return {"ok": local_ai.check_setup_ticket(
            str(payload.get("ticket") or ""))}

    @app.post("/api/local-ai/adopt")
    def api_local_ai_adopt(payload: dict):
        """Called by the setup script, which has no session — it carries a
        ticket instead. Same work as /apply, same verification."""
        from .. import local_ai
        ticket = str(payload.get("ticket") or "")
        if not local_ai.check_setup_ticket(ticket):
            raise _http_fehler(401, "err.ticket_invalid_download")
        # 🔴 DIE ADRESSE WIRD GEMESSEN, NICHT GEGLAUBT. Das Einrichtungsskript
        #    fragte frueher seine eigene Routing-Tabelle, welche Adresse es fuer
        #    DocuSort benutzen wuerde, und schickte die. Aus Sicht jenes
        #    Rechners richtig — und trotzdem falsch: wird DocuSort ueber
        #    Tailscale geoeffnet, antwortet die Routing-Tabelle mit der
        #    Tailscale-Adresse, und ein Container erreicht das Tailnet des
        #    Wirts nicht, nur der Wirt selbst. An einem echten Durchlauf
        #    gemessen: 4,7 GB geladen, Geschwindigkeit gemessen, Adresse
        #    eingetragen — und dann „Connection timed out" bei der Uebergabe,
        #    obwohl auf jener Seite alles lief.
        #
        # 🔑 NUR DOCUSORT KANN DAS BEANTWORTEN, denn es muss die Gegenstelle
        #    erreichen. Das Skript schickt jetzt alle seine Adressen; hier wird
        #    durchprobiert und die genommen, die ANTWORTET.
        model = payload.get("model") or ""
        kandidaten = [str(u).strip() for u in (payload.get("urls") or []) if u]
        einzeln = str(payload.get("url") or "").strip()
        if einzeln and einzeln not in kandidaten:
            kandidaten.insert(0, einzeln)
        if not kandidaten:
            raise _http_fehler(400, "err.url_required")

        gewaehlt, versucht = "", []
        for roh in kandidaten:
            wurzel = roh.rstrip("/")
            if wurzel.endswith("/v1"):
                wurzel = wurzel[:-3].rstrip("/")
            versucht.append(wurzel)
            # 🔑 `antwortet()`, nicht `models_at()`: ein frisch installiertes
            #    Ollama ohne Modelle gibt dort eine leere Liste — genau wie
            #    eine Adresse, an der niemand lauscht.
            if local_ai.antwortet(wurzel, timeout=4.0):
                gewaehlt = wurzel
                break
        if not gewaehlt:
            # 🔴 NICHT ABLEHNEN. Wer gerade Gigabyte geladen hat, soll die
            #    Einstellung nicht verlieren — der Rechner kann in zehn
            #    Minuten erreichbar sein. Gespeichert wird die beste
            #    Vermutung; `_local_ai_apply` meldet ehrlich
            #    `verified: false`, und — das ist der Punkt — macht sie NICHT
            #    zum aktiven Ziel. Genau daran ist ein echter Durchlauf
            #    gescheitert: die unerreichbare Adresse wurde aktiv, und
            #    danach konnte die Installation gar nichts mehr einordnen.
            logger.warning("Einrichtung: keine dieser Adressen antwortet: %s",
                           ", ".join(versucht))
            return _local_ai_apply(versucht[0], model, erreichbar=False,
                                   versucht=versucht)
        if versucht and gewaehlt != versucht[0]:
            logger.info("Einrichtung: %s antwortete nicht, %s schon",
                        versucht[0], gewaehlt)
        return _local_ai_apply(gewaehlt, model)

    @app.post("/api/local-ai/finish")
    def api_local_ai_finish(payload: dict):
        """Restart the service so the classifier picks up the new provider,
        then burn the ticket. The script asks before calling this."""
        from .. import local_ai, updater
        ticket = str(payload.get("ticket") or "")
        if not local_ai.check_setup_ticket(ticket):
            raise _http_fehler(401, "err.ticket_invalid")
        local_ai.spend_setup_ticket(ticket)
        return updater.restart_service()

    @app.post("/api/settings/ai")
    def api_settings_ai(payload: dict):
        from .. import settings_writer
        provider = (payload.get("provider") or "").strip()
        if provider not in PROVIDERS:
            raise _http_fehler(400, "err.provider_unknown", provider=provider)
        model = (payload.get("model") or "").strip()
        if not model:
            raise _http_fehler(400, "err.model_required")
        base_url = (payload.get("base_url") or "").strip()
        if provider == "openai_compat" and not base_url:
            raise _http_fehler(400, "err.base_url_required")
        api_key = payload.get("api_key")  # may be empty if user doesn't change it
        if provider not in ("openai_compat", "bridge") and api_key is not None and not api_key.strip():
            # Allow blank when there's already a key — either in secrets.yaml
            # or in the legacy environment variable (ANTHROPIC_API_KEY etc.).
            if not get_api_key(settings, provider):
                raise _http_fehler(400, "err.api_key_required")
            api_key = None  # don't overwrite
        if provider == "bridge":
            api_key = None  # bridge does not use an API key at all

        # Die Ablege-Schwelle: optional, und nur in einem Bereich, der Sinn
        # ergibt. 0 oder 1 waeren „alles abgelegt" bzw. „nichts abgelegt".
        schwelle = payload.get("min_confidence")
        if schwelle is not None and str(schwelle).strip() != "":
            try:
                schwelle = float(schwelle)
            except (TypeError, ValueError):
                raise _http_fehler(400, "err.not_a_number",
                                   feld=uebersetze_jetzt("settings.ai.min_confidence"))
            if not (0.05 <= schwelle <= 0.99):
                raise _http_fehler(400, "err.confidence_range")
        else:
            schwelle = None

        settings_writer.update_ai(
            provider=provider, model=model, base_url=base_url,
            api_key=api_key, min_confidence=schwelle,
            config_dir=settings.config_dir,
        )
        settings.ai.provider = provider
        settings.ai.model    = model
        settings.ai.base_url = base_url
        if schwelle is not None:
            settings.ai.min_confidence = schwelle
            # 🔑 Die Zahl steht auch im Systemtext des Modells. Wer sie
            #    verstellt und den Text stehen laesst, sagt dem Modell etwas
            #    anderes, als danach entschieden wird — darum werden hier
            #    alle gebauten Klassifizierer neu aufgesetzt. Denselben Weg
            #    nimmt eine geaenderte Kategorienliste.
            _kategorien_geaendert()

        # 🔑 Und jetzt auch wirklich umstellen. Frueher stand hier nur ein
        #    Spiegel fuer lesende Zwecke und ein `restart_required: True` —
        #    der laufende Klassifizierer behielt seinen alten Anbieter, bis
        #    jemand den Dienst neu startete. Seit es den Halter gibt
        #    (`ai_targets.ClassifierHandle`), ist das nicht mehr noetig, und
        #    zwei verschiedene Antworten auf dieselbe Frage — hier Neustart,
        #    auf der Startseite keiner — waeren genau die Art Widerspruch,
        #    bei der niemand mehr weiss, was gilt.
        #
        # 🔴 Das abgeleitete Ziel beschreibt die Grundeinstellung. Nach dem
        #    Schreiben ist das ein ANDERER Rechenort als vorher, also wird
        #    genau darauf geschaltet.
        sofort = False
        try:
            from .. import ai_targets as _t
            if hasattr(classifier, "wechsle"):
                liste = _t.ziele(settings, bridge_verbunden=False)
                passend = next(
                    (z for z in liste
                     if z.provider == provider
                     and (z.base_url or "").rstrip("/") == (base_url or "").rstrip("/")),
                    None)
                if passend is not None:
                    classifier.wechsle(passend.key)
                    settings_writer.update_ai_active_target(
                        key=passend.key, config_dir=settings.config_dir)
                    settings.ai.active_target = passend.key
                    sofort = True
        except Exception as exc:  # noqa: BLE001
            # Gespeichert ist gespeichert; nur das sofortige Umstellen ging
            # nicht — dann stimmt „Neustart noetig" wieder, und das sagen wir.
            logger.warning("KI-Einstellung gespeichert, Umstellen ging nicht: %s",
                           exc)
        return {"ok": True, "restart_required": not sofort}

    # ------------------------------------------------------------- Local AI Bridge
    # The Mac client opens an outbound WebSocket to /api/llm-bridge/ws
    # carrying a shared-secret token. Once attached, every classify
    # call routed through the BridgeProvider goes through this socket
    # and the answer comes back the same way. See docusort/bridge/.
    @app.get("/api/bridge/status")
    def api_bridge_status():
        from ..bridge.server import get_bridge, get_or_create_token
        bridge = get_bridge()
        info   = bridge.info()
        info["token"]      = get_or_create_token(settings.config_dir)
        # Rechnet die Bruecke GERADE — nicht: steht sie in der Datei.
        from ..ai_targets import aktive_ai
        info["provider_active"] = (
            aktive_ai(classifier, settings.ai).provider == "bridge")
        return info

    @app.get("/api/bridge/installer")
    def api_bridge_installer(request: Request, os: str = "mac"):
        """Return a ready-to-run launcher with the server URL and token
        already baked in — saves the user from copy-pasting a long
        command into a terminal. Just download and double-click.

        - os=mac    → `.command` (macOS Terminal opens on double-click)
        - os=linux  → `.sh`      (chmod +x and run)
        - os=windows→ `.bat`     (double-click to launch)

        The token is sensitive (it grants the bridge access to drive
        AI calls on the server), so the file is generated on demand
        and the response is marked no-store. Filename includes the
        host so multiple servers can co-exist in the Downloads folder.
        """
        from ..bridge.server import get_or_create_token
        token = get_or_create_token(settings.config_dir)
        # Reconstruct the public origin from the incoming request so
        # the launcher will work on whichever interface the user is
        # currently using (LAN ip vs Tailscale vs reverse proxy).
        scheme = request.url.scheme
        host   = request.headers.get("host") or request.url.netloc
        origin = f"{scheme}://{host}".rstrip("/")
        script_url = f"{origin}/static/scripts/docusort_mac_bridge.py"

        # `.command` files trip macOS Gatekeeper on first run; the
        # script tells the user to right-click → Open if that happens.
        # The token MUST be single-quoted in the bash launcher and
        # we escape any single quote inside it the standard way.
        sh_token  = token.replace("'", "'\\''")
        # In the .bat we use double-quote for the token; the token is
        # url-safe base64 so it never contains a quote, but be defensive.
        bat_token = token.replace('"', '""')

        os_norm = (os or "").lower()
        host_short = host.split(":")[0]

        # Helper: pack a shell script into a zip with the executable
        # bit set on the inner file. Browsers strip the +x bit when
        # they save a downloaded file directly, so a bare .command
        # would fail with "you don't have permission to execute" on
        # double-click. Inside a zip the Unix mode survives, and
        # macOS's Archive Utility / Linux's unzip both restore it.
        def _zipped(inner_filename: str, body_text: str) -> bytes:
            import io as _io, zipfile as _zip
            buf = _io.BytesIO()
            with _zip.ZipFile(buf, "w", _zip.ZIP_DEFLATED) as zf:
                zi = _zip.ZipInfo(inner_filename)
                zi.create_system = 3                # Unix
                zi.external_attr = (0o755 << 16)    # rwxr-xr-x
                zf.writestr(zi, body_text)
            return buf.getvalue()

        if os_norm in ("mac", "darwin", "macos"):
            body_text = (
                "#!/bin/bash\n"
                "# DocuSort Local AI Bridge — generated launcher.\n"
                "# Double-click this file to start the bridge in Terminal.\n"
                "# If macOS blocks it the first time:  right-click → Open.\n"
                "set -e\n"
                'echo "DocuSort Local AI Bridge"\n'
                f'SERVER="{origin}"\n'
                f'TOKEN=\'{sh_token}\'\n'
                'TMP="$(mktemp -t docusort_bridge.XXXXXX).py"\n'
                f'curl -fsSL "{script_url}" -o "$TMP"\n'
                'exec /usr/bin/env python3 "$TMP" --server "$SERVER" --token "$TOKEN"\n'
            )
            inner = f"docusort-bridge-{host_short}.command"
            content  = _zipped(inner, body_text)
            filename = f"docusort-bridge-{host_short}-mac.zip"
            media    = "application/zip"
        elif os_norm == "linux":
            body_text = (
                "#!/bin/bash\n"
                "# DocuSort Local AI Bridge — generated launcher.\n"
                "set -e\n"
                f'SERVER="{origin}"\n'
                f'TOKEN=\'{sh_token}\'\n'
                'TMP="$(mktemp -t docusort_bridge.XXXXXX.py)"\n'
                f'curl -fsSL "{script_url}" -o "$TMP"\n'
                'exec python3 "$TMP" --server "$SERVER" --token "$TOKEN"\n'
            )
            inner = f"docusort-bridge-{host_short}.sh"
            content  = _zipped(inner, body_text)
            filename = f"docusort-bridge-{host_short}-linux.zip"
            media    = "application/zip"
        elif os_norm in ("win", "windows"):
            # Windows .bat doesn't need an executable bit — drop the
            # zip wrapping for the cleanest one-click UX.
            content = (
                "@echo off\r\n"
                "REM DocuSort Local AI Bridge -- generated launcher.\r\n"
                "REM Double-click to launch.\r\n"
                f'set SERVER={origin}\r\n'
                f'set TOKEN={bat_token}\r\n'
                f'set SCRIPT_URL={script_url}\r\n'
                'set TMP_PY=%TEMP%\\docusort_bridge.py\r\n'
                'powershell -NoProfile -Command "Invoke-WebRequest \'%SCRIPT_URL%\' -OutFile \'%TMP_PY%\'"\r\n'
                'if errorlevel 1 (echo Download failed.& pause & exit /b 1)\r\n'
                'python "%TMP_PY%" --server "%SERVER%" --token "%TOKEN%"\r\n'
                'pause\r\n'
            ).encode("utf-8")
            filename = f"docusort-bridge-{host_short}.bat"
            media    = "application/x-bat"
        else:
            raise _http_fehler(400, "err.os_unknown", os=os)

        from fastapi.responses import Response
        return Response(
            content=content, media_type=media,
            headers={
                "Content-Disposition":
                    f'attachment; filename="{filename}"',
                # The token is in the body — make absolutely sure
                # nothing along the way caches this response.
                "Cache-Control": "no-store, max-age=0",
            },
        )

    @app.post("/api/bridge/test")
    def api_bridge_test():
        """Round-trip a trivial prompt through whatever client is currently
        connected. Lets the user verify the connection from the UI without
        running a real document through the pipeline."""
        from ..bridge.server import get_bridge
        bridge = get_bridge()
        if not bridge.is_connected():
            raise _http_fehler(409, "err.no_bridge")
        try:
            data = bridge.call(
                system_prompt="You are a JSON echo. Reply with exactly: "
                              "{\"ok\": true, \"echo\": \"<msg>\"}",
                user_prompt="msg=docusort-bridge-test",
                model=settings.ai.model or "qwen2.5:7b-instruct",
                max_output_tokens=80,
                timeout=60.0,
            )
        except TimeoutError as exc:
            raise _http_fehler(504, "err.bridge_timeout", grund=exc)
        except RuntimeError as exc:
            raise _http_fehler(502, "err.bridge_failed", grund=exc)
        return {
            "ok": True,
            "raw_text": data.get("raw_text", ""),
            "model": data.get("model", ""),
            "input_tokens":  data.get("input_tokens", 0),
            "output_tokens": data.get("output_tokens", 0),
        }

    @app.post("/api/bridge/regenerate-token")
    def api_bridge_regenerate_token():
        from ..bridge.server import get_bridge, regenerate_token
        # Force-disconnect the active client too — its old token is no
        # longer accepted, but it would happily keep its current socket
        # open until the next reconnect attempt without this nudge.
        bridge = get_bridge()
        token  = regenerate_token(settings.config_dir)
        try:
            client = bridge._client  # noqa: SLF001  — singleton, we own it
            loop   = bridge._loop    # noqa: SLF001
        except Exception:
            client = loop = None
        if client is not None and loop is not None:
            import asyncio
            async def _kick():
                try:
                    await client.close(code=1000, reason="token regenerated")
                except Exception:
                    pass
            try:
                asyncio.run_coroutine_threadsafe(_kick(), loop)
            except Exception:
                pass
        return {"ok": True, "token": token}

    @app.websocket("/api/llm-bridge/ws")
    async def llm_bridge_ws(ws: WebSocket):
        from ..bridge.server import get_bridge, get_or_create_token
        import secrets as _secrets
        token_q  = ws.query_params.get("token", "") or ""
        expected = get_or_create_token(settings.config_dir)
        # Constant-time compare so a wrong token can't be brute-forced
        # by timing the close.
        if not _secrets.compare_digest(token_q, expected):
            client_host = ws.client.host if ws.client else "?"
            tok_preview = (token_q[:8] + "…") if token_q else "(empty)"
            logger.warning(
                "Bridge: rejected connect from %s with token=%s (does not match server token)",
                client_host, tok_preview,
            )
            # Record the rejection in the bridge state too so the UI can
            # surface it instead of just showing "offline".
            try:
                bridge_obj = get_bridge()
                bridge_obj._last_reject = {  # noqa: SLF001
                    "host":  client_host,
                    "token_preview": tok_preview,
                    "at":    __import__("time").time(),
                }
            except Exception:
                pass
            await ws.close(code=4401, reason="invalid token")
            return
        await ws.accept()
        bridge = get_bridge()
        try:
            # First message must be the hello envelope. Optional
            # `queued_responses` is a list of response messages the
            # client computed before its previous WS dropped — we
            # ingest those before redelivering pending requests so
            # the client never re-runs work it already completed.
            hello_raw = await ws.receive_json()
            if hello_raw.get("type") != "hello":
                await ws.close(code=4400, reason="expected hello")
                return
            await bridge.attach_client(ws, hello_raw.get("client", {}) or {})
            queued = hello_raw.get("queued_responses") or []
            if queued:
                await bridge.ingest_queued_responses(queued)
            # Re-send any requests that are still pending after the
            # ingest step — these are the ones the client never got
            # to (or got, processed, but failed to send the response).
            await bridge.redeliver_pending()
            await ws.send_json({
                "type":    "welcome",
                "server":  "docusort",
                "version": __version__,
            })
            while True:
                msg = await ws.receive_json()
                await bridge.handle_message(msg)
        except WebSocketDisconnect:
            pass
        except Exception as exc:
            logger.warning("Bridge WS error: %s", exc)
        finally:
            await bridge.detach_client(ws)

    # ------------------------------------------------------------- Tailscale
    # 🔑 Von innen, ohne Beiwagen: ein Feld und ein Knopf statt einer zweiten
    #    compose-Datei auf der Kommandozeile. Siehe docusort/tailscale.py.
    @app.get("/api/tailscale/status")
    def api_tailscale_status():
        from .. import tailscale as _ts
        return _ts.status(settings.config_dir)

    @app.post("/api/tailscale/connect")
    def api_tailscale_connect(payload: dict):
        from .. import tailscale as _ts
        # 🔴 Der Port, auf dem DocuSort WIRKLICH hoert — nicht die Vorgabe.
        return _ts.verbinden(settings.config_dir,
                             str(payload.get("authkey") or ""),
                             int(settings.web.port),
                             str(payload.get("hostname") or "docusort"))

    @app.post("/api/tailscale/disconnect")
    def api_tailscale_disconnect():
        from .. import tailscale as _ts
        return _ts.trennen(settings.config_dir)

    # ---------------------------------------------------------- Notifications
    @app.get("/api/settings/notifications")
    def api_settings_notifications_get():
        n = settings.notifications
        secrets = load_secrets(settings.config_dir)
        return {
            "enabled":           n.enabled,
            "event_doc_review":  n.event_doc_review,
            "event_doc_failed":  n.event_doc_failed,
            "event_doc_filed":   n.event_doc_filed,
            "event_bulk_done":   n.event_bulk_done,
            "event_sync_failed": n.event_sync_failed,
            "event_deadline":    n.event_deadline,
            "event_ai_down":     n.event_ai_down,
            "telegram_enabled":  n.telegram_enabled,
            "telegram_chat_id":  n.telegram_chat_id,
            # Tell the UI whether a token is already on disk without
            # leaking it. The `••••` marker keeps the field dimmed
            # without offering anything to copy.
            "telegram_bot_token_set": bool((secrets.get("telegram_bot_token") or "").strip()),
            "email_enabled":     n.email_enabled,
            "smtp_host":         n.smtp_host,
            "smtp_port":         n.smtp_port,
            "smtp_user":         n.smtp_user,
            "smtp_from":         n.smtp_from,
            "smtp_to":           n.smtp_to,
            "smtp_starttls":     n.smtp_starttls,
            "smtp_password_set": bool((secrets.get("smtp_password") or "").strip()),
            "webhook_enabled":   n.webhook_enabled,
            "webhook_url":       n.webhook_url,
            # 🔴 Wie beim Telegram-Token: nur „gesetzt", nie der Wert.
            "webhook_token_set": bool((secrets.get("webhook_token") or "").strip()),
            "channels_active":   list(__import__("docusort.notifier", fromlist=["get_dispatcher"]).get_dispatcher().channels_summary()),
        }

    @app.post("/api/settings/notifications")
    def api_settings_notifications(payload: dict):
        from .. import settings_writer, notifier as _notifier
        # 🔑 Webhook-Adresse vor dem Schreiben pruefen: nur http/https. Eine
        #    leere Adresse ist erlaubt (Kanal bleibt dann still).
        wh_url = payload.get("webhook_url")
        if wh_url is not None:
            wh_url = str(wh_url).strip()
            if wh_url and not _notifier.webhook_url_ok(wh_url):
                raise _http_fehler(400, "err.webhook_url_invalid")
            payload["webhook_url"] = wh_url
        # Empty-string token/password mean "leave the existing value
        # alone". The UI sends None when the field hasn't been touched.
        settings_writer.update_notifications(
            enabled=payload.get("enabled"),
            event_doc_review=payload.get("event_doc_review"),
            event_doc_failed=payload.get("event_doc_failed"),
            event_doc_filed=payload.get("event_doc_filed"),
            event_bulk_done=payload.get("event_bulk_done"),
            event_sync_failed=payload.get("event_sync_failed"),
            event_deadline=payload.get("event_deadline"),
            event_ai_down=payload.get("event_ai_down"),
            telegram_enabled=payload.get("telegram_enabled"),
            telegram_chat_id=payload.get("telegram_chat_id"),
            telegram_bot_token=(payload.get("telegram_bot_token") or None),
            email_enabled=payload.get("email_enabled"),
            smtp_host=payload.get("smtp_host"),
            smtp_port=payload.get("smtp_port"),
            smtp_user=payload.get("smtp_user"),
            smtp_from=payload.get("smtp_from"),
            smtp_to=payload.get("smtp_to"),
            smtp_starttls=payload.get("smtp_starttls"),
            smtp_password=(payload.get("smtp_password") or None),
            webhook_enabled=payload.get("webhook_enabled"),
            webhook_url=payload.get("webhook_url"),
            webhook_token=(payload.get("webhook_token") or None),
            config_dir=settings.config_dir,
        )
        # Mirror into the live AppSettings so the in-memory dispatcher
        # picks up the change immediately, and rebuild the dispatcher.
        n = settings.notifications
        for key in ("enabled","event_doc_review","event_doc_failed",
                    "event_doc_filed","event_bulk_done",
                    "event_sync_failed","event_deadline","event_ai_down",
                    "telegram_enabled","telegram_chat_id",
                    "email_enabled","smtp_host","smtp_port","smtp_user",
                    "smtp_from","smtp_to","smtp_starttls",
                    "webhook_enabled","webhook_url"):
            if payload.get(key) is not None:
                setattr(n, key, payload[key])
        _notifier.configure(settings)
        return {"ok": True,
                "channels_active": _notifier.get_dispatcher().channels_summary()}

    @app.post("/api/notifications/telegram/chat-id")
    def api_telegram_chat_id(payload: dict):
        """Die Chat-ID selbst finden, statt sie erklaeren zu lassen.

        Nimmt den gerade eingetippten Token; ist das Feld leer, den
        gespeicherten. So funktioniert es beim ersten Einrichten UND spaeter.
        """
        from .. import notifier as _notifier
        token = str(payload.get("telegram_bot_token") or "").strip()
        if not token:
            token = (load_secrets(settings.config_dir)
                     .get("telegram_bot_token") or "").strip()
        if not token:
            raise _http_fehler(400, "err.no_bot_token")
        try:
            return _notifier.telegram_find_chats(token)
        except ValueError as exc:
            raise _http_aus(400, exc)
        except Exception as exc:
            raise _http_fehler(502, "err.telegram_lookup_failed", grund=exc)

    @app.post("/api/notifications/test")
    def api_notifications_test():
        from .. import notifier as _notifier
        disp = _notifier.get_dispatcher()
        if not disp.channels_summary():
            raise _http_fehler(409, "err.no_channel")
        # Send synchronously so we can report the *real* outcome — a
        # fire-and-forget test that always says "sent" is exactly why a
        # broken Telegram setup looks like it works.
        results = disp.send_now(_notifier.NotificationEvent(
            kind="test",
            title="DocuSort test notification",
            body=("If you are reading this, the channel is wired up "
                  "correctly. You can safely ignore this message."),
        ))
        ok_channels   = [r["channel"] for r in results if r["ok"]]
        failed        = [r for r in results if not r["ok"]]
        if not ok_channels:
            # Every channel failed — hand the first concrete reason back to
            # the UI so the owner sees what to fix.
            detail = "; ".join(f"{r['channel']}: {r['error']}" for r in failed)
            raise _http_fehler(502, "err.test_delivery_failed") if not detail else HTTPException(502, str(detail))
        return {"ok": True, "channels": ok_channels, "results": results}

    @app.post("/api/settings/sync")
    def api_settings_sync(payload: dict):
        from .. import settings_writer
        enabled     = bool(payload.get("enabled", False))
        target_type = (payload.get("target_type") or "local").strip()
        local_path  = (payload.get("local_path") or "").strip()
        remote      = (payload.get("remote") or "").strip()
        source      = (payload.get("source") or "library").strip()

        if target_type not in ("local", "rclone"):
            raise _http_fehler(400, "err.target_type_invalid")
        if source not in ("library", "library_and_trash"):
            raise _http_fehler(400, "err.source_invalid")
        if enabled and target_type == "local" and not local_path:
            raise _http_fehler(400, "err.local_path_required")
        if enabled and target_type == "rclone" and not remote:
            raise _http_fehler(400, "err.remote_required")

        # Validate the local path: must be writable and must NOT be the
        # library itself (we'd be syncing onto our own source).
        if target_type == "local" and local_path:
            p = Path(local_path).expanduser()
            try:
                p.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise _http_fehler(400, "err.cannot_create", pfad=p, grund=exc)
            if p == settings.paths.library or settings.paths.library in p.parents:
                raise _http_fehler(400, "err.overlaps_library", pfad=p)

        settings_writer.update_sync(
            enabled=enabled, target_type=target_type, local_path=local_path,
            remote=remote, source=source, config_dir=settings.config_dir,
        )
        settings.sync.enabled     = enabled
        settings.sync.target_type = target_type
        settings.sync.local_path  = local_path
        settings.sync.remote      = remote
        settings.sync.source      = source
        return {"ok": True}

    @app.get("/api/fs/list")
    def api_fs_list(path: str = Query("")):
        """Browse server-side directories so the UI can offer a real folder
        picker. Returns the absolute path, parent, and the immediate
        subdirectories. Files are deliberately excluded — we're picking a
        backup target, not an existing file.

        Default path is the user's home directory — `/` is rarely a useful
        starting point for picking a backup target (it's full of system
        directories the user doesn't care about).
        """
        try:
            start = (path or str(Path.home())).strip()
            target = Path(start).expanduser().resolve()
        except Exception as exc:
            raise _http_fehler(400, "err.path_invalid", grund=exc)
        if not target.exists():
            # Fall back to the closest existing ancestor — useful when the
            # user pastes a path that doesn't exist yet.
            candidate = target
            while candidate != candidate.parent and not candidate.exists():
                candidate = candidate.parent
            target = candidate
        if not target.is_dir():
            target = target.parent

        entries: list[dict] = []
        try:
            for child in sorted(target.iterdir(), key=lambda p: p.name.lower()):
                if child.name.startswith("."):
                    continue
                try:
                    if child.is_dir():
                        entries.append({"name": child.name, "path": str(child)})
                except OSError:
                    pass  # broken symlink / permission issue — skip silently
        except PermissionError:
            return {
                "path": str(target),
                "parent": str(target.parent) if target != target.parent else "",
                "entries": [],
                "error": "permission denied",
                "shortcuts": _fs_shortcuts(settings),
            }
        return {
            "path": str(target),
            "parent": str(target.parent) if target != target.parent else "",
            "entries": entries,
            "shortcuts": _fs_shortcuts(settings),
        }

    @app.post("/api/sync/check-path")
    def api_sync_check_path(payload: dict):
        """Quickly probe whether a path is writable, so the UI can give live
        feedback as the user types or picks a folder."""
        path = (payload.get("path") or "").strip()
        if not path:
            return {"ok": False, "error": "no path"}
        p = Path(path).expanduser()
        if p == settings.paths.library or settings.paths.library in p.parents:
            return {"ok": False, "error": "overlaps library"}
        try:
            p.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            return {"ok": False, "error": str(exc)}
        # Try a tiny touch-and-delete to confirm writability.
        probe = p / ".docusort-probe"
        try:
            probe.write_text("ok", encoding="utf-8")
            probe.unlink()
        except OSError as exc:
            return {"ok": False, "error": f"not writable: {exc}"}
        try:
            usage = shutil.disk_usage(p)
            return {"ok": True, "free_bytes": usage.free, "total_bytes": usage.total}
        except OSError:
            return {"ok": True}

    @app.post("/api/settings/language")
    def api_settings_language(payload: dict):
        from .. import settings_writer
        lang = (payload.get("default_language") or "").strip()
        if lang not in SUPPORTED:
            raise _http_fehler(400, "err.lang_unsupported", lang=lang)
        settings_writer.update_web(
            default_language=lang, config_dir=settings.config_dir,
        )
        settings.web.default_language = lang
        return {"ok": True}

    @app.post("/api/settings/web")
    def api_settings_web(payload: dict):
        from .. import settings_writer
        host = (payload.get("host") or "").strip()
        try:
            port = int(payload.get("port") or 0)
        except (TypeError, ValueError):
            raise _http_fehler(400, "err.port_integer")
        if port < 1 or port > 65535:
            raise _http_fehler(400, "err.port_range")
        if host and host not in ("0.0.0.0", "127.0.0.1", "::", "::1") \
                and not host.replace(".", "").replace(":", "").replace("-", "").isalnum():
            # Light sanity check — accept hostnames + dotted IPs, refuse weird input.
            raise _http_fehler(400, "err.host_unusual", host=host)
        settings_writer.update_web(
            host=host or None, port=port, config_dir=settings.config_dir,
        )
        if host:
            settings.web.host = host
        settings.web.port = port
        return {"ok": True, "restart_required": True}

    @app.get("/api/setup/state")
    def api_setup_state():
        return {
            "configured": is_configured(settings),
            "provider":   settings.ai.provider,
            "model":      settings.ai.model,
            "has_api_key": bool(get_api_key(settings)),
        }

    @app.post("/api/setup/restart")
    def api_setup_restart():
        """Trigger the same systemd restart path the auto-updater uses, so
        the wizard can hand over to a fully reloaded process running with
        the new provider config."""
        from .. import updater
        return updater.restart_service()

    # ---------- Retry failed / review docs ----------
    @app.post("/api/document/{doc_id}/retry")
    def retry_doc(doc_id: int):
        if classifier is None:
            raise _http_fehler(503, "err.ai_not_here")
        from ..retry import retry_document
        try:
            return retry_document(doc_id, settings, classifier, db)
        except ValueError as exc:
            raise _http_aus(400, exc)
        except Exception as exc:
            logger.exception("retry failed for %d", doc_id)
            raise _http_fehler(500, "err.retry_failed", grund=exc)

    # ---------- Deadlines: tick off as erledigt ----------
    @app.post("/api/document/{doc_id}/paid")
    def api_document_paid(doc_id: int, payload: dict = Body(default={})):
        """Link this deadline to a booking, or clear the link.

        The automatic matcher can only be as right as the data; this is the
        undo. Clearing a link also lets the matcher try again on the next
        pass, so a wrong guess is not permanent.
        """
        raw = (payload or {}).get("tx_id", None)
        tx_id = None if raw in (None, "", 0) else int(raw)
        if not db.set_deadline_paid(doc_id, tx_id):
            raise _http_fehler(404, "err.doc_or_booking_missing")
        return {"ok": True, "payment": db.deadline_payment(doc_id)}

    @app.post("/api/document/{doc_id}/deadline-done")
    def api_deadline_done(doc_id: int, done: bool = Query(True)):
        """Mark a document's deadline as done (default) — it disappears from
        the dashboard 'Fällig demnächst' card — or restore it with ?done=false.
        The due_date is preserved on the document itself."""
        if not db.set_deadline_done(doc_id, done):
            raise _http_fehler(404, "err.doc_missing", doc_id=doc_id)
        return {"ok": True, "id": doc_id, "done": done}

    # ---------- Updater ----------
    @app.get("/api/postwache/pairing")
    def api_postwache_pairing(request: Request):
        """Die Zeile, die auf der Postwache-Seite eingefuegt wird.

        🔴 Sie traegt das Kopplungswort im Klartext (base64 ist keine
        Verschluesselung). Der Weg steht deshalb NICHT in `auth.USER_ALLOW`
        und ist damit Admin-Sache — so wie die Marke der lokalen Bruecke.
        """
        from .. import postwache as _postwache
        return _postwache.kopplung(db, settings.config_dir,
                                   str(request.base_url))

    # ---------- Die nur lesende Schnittstelle (1.4.0) ----------
    # 🔑 Steht als EIN genauer Pfad in `auth.PUBLIC_PATHS` — ohne Sitzung
    #    erreichbar, darum prueft der Handler das Token SELBST, vor allem
    #    anderen. Reihenfolge: aus → 404, fremdes Netz → 403, Bremse → 429,
    #    Token falsch/fehlt → 401, erst dann werden Parameter angesehen.
    from .. import readonly_api as _ro_api
    from .. import readonly_token as _ro_token
    _ro_bremse = _ro_api.FailureBrake(max_fails=10, window=60.0)

    def _ro_antwort(inhalt: dict[str, Any], status: int = 200,
                    kopf: dict[str, str] | None = None) -> JSONResponse:
        k = {"Cache-Control": "no-store"}
        if kopf:
            k.update(kopf)
        return JSONResponse(inhalt, status_code=status, headers=k)

    def _ro_tor(request: Request) -> JSONResponse | None:
        """The gate shared by every read-only path — None means "let in".

        🔑 One function for all of them, so a new read-only path cannot end
           up with a weaker check than `/api/readonly/documents`.
        """
        if not _ro_token.is_enabled(settings.config_dir):
            return _ro_antwort({"ok": False, "error": "not found"}, 404)
        absender = request.client.host if request.client else ""
        if not _ro_api.client_allowed(absender):
            logger.info("read-only API: refused sender outside %s", _ro_api.ALLOW_ENV)
            return _ro_antwort({"ok": False, "error": "forbidden"}, 403)
        warten = _ro_bremse.retry_after(absender)
        if warten:
            return _ro_antwort({"ok": False, "error": "too many failed attempts"},
                               429, {"Retry-After": str(warten)})
        token = _ro_api.bearer_token(request.headers.get("authorization"))
        if not _ro_token.verify(token, settings.config_dir):
            _ro_bremse.fail(absender)
            # 🔴 Nie das mitgeschickte Token protokollieren — auch kein Stueck.
            logger.info("read-only API: rejected request (%s token)",
                        "wrong" if token else "no")
            return _ro_antwort({"ok": False, "error": "unauthorized"}, 401,
                               {"WWW-Authenticate": "Bearer"})
        return None

    @app.get("/api/readonly/documents")
    def api_readonly_documents(request: Request,
                               limit: str | None = None,
                               days: str | None = None,
                               q: str | None = None):
        abgewiesen = _ro_tor(request)
        if abgewiesen is not None:
            return abgewiesen
        try:
            n, tage, such = _ro_api.parse_params(limit, days, q)
        except _ro_api.BadParameter as exc:
            return _ro_antwort({"ok": False, "error": str(exc)}, 400)
        dokumente = _ro_api.list_documents(db, limit=n, days=tage, q=such)
        return _ro_antwort({"ok": True, "version": __version__,
                            "count": len(dokumente), "documents": dokumente})

    # 🔑 Opening ONE document (1.5.0): its metadata, and its pages as images.
    #    Same gate as above, each path listed exactly in `auth.PUBLIC_PATHS`.
    #    🔴 Neither answer carries the file or its path — the path is resolved
    #    from the id inside `readonly_api` and only handed to the renderer.
    @app.get("/api/readonly/document")
    def api_readonly_document(request: Request, id: str | None = None):
        abgewiesen = _ro_tor(request)
        if abgewiesen is not None:
            return abgewiesen
        try:
            doc_id = _ro_api.parse_id(id)
        except _ro_api.BadParameter as exc:
            return _ro_antwort({"ok": False, "error": str(exc)}, 400)
        dokument = _ro_api.get_document(db, doc_id)
        if dokument is None:
            return _ro_antwort({"ok": False, "error": "not found"}, 404)
        return _ro_antwort({"ok": True, "version": __version__, "document": dokument})

    @app.get("/api/readonly/preview")
    def api_readonly_preview(request: Request, id: str | None = None,
                             seite: str | None = None):
        abgewiesen = _ro_tor(request)
        if abgewiesen is not None:
            return abgewiesen
        try:
            doc_id = _ro_api.parse_id(id)
            nr = _ro_api.parse_page(seite)
        except _ro_api.BadParameter as exc:
            return _ro_antwort({"ok": False, "error": str(exc)}, 400)
        if not _ro_api.document_visible(db, doc_id):
            return _ro_antwort({"ok": False, "error": "not found"}, 404)
        # The database knows where it really lives (as in /document/…/page.png).
        bild = _ro_api.render_preview(db, doc_id,
                                      Path(getattr(db, "path", settings.paths.db)),
                                      page=nr)
        if bild is None:
            return _ro_antwort({"ok": False, "error": "preview not available"}, 404)
        return Response(content=bild, media_type="image/png",
                        headers={"Cache-Control": "no-store",
                                 "X-Content-Type-Options": "nosniff"})

    # ---------- The read-only CONTENT door (1.7.0) ----------
    # 🔑 A second door with its OWN token (`content_token.py`): the token of
    #    the read-only listing above never opens it, and this one never opens
    #    that. Same order of checks, plus a volume brake for valid requests.
    #    🔴 Answers carry text (IBAN and card numbers masked), never a file
    #    or a path.
    from .. import content_api as _ct_api
    from .. import content_token as _ct_token
    _ct_bremse = _ro_api.FailureBrake(max_fails=10, window=60.0)
    _ct_menge = _ct_api.RateLimit()

    def _ct_tor(request: Request) -> JSONResponse | None:
        if not _ct_token.is_enabled(settings.config_dir):
            return _ro_antwort({"ok": False, "error": "not found"}, 404)
        absender = request.client.host if request.client else ""
        if not _ro_api.client_allowed(absender):
            logger.info("content API: refused sender outside %s", _ro_api.ALLOW_ENV)
            return _ro_antwort({"ok": False, "error": "forbidden"}, 403)
        warten = _ct_bremse.retry_after(absender)
        if warten:
            return _ro_antwort({"ok": False, "error": "too many failed attempts"},
                               429, {"Retry-After": str(warten)})
        token = _ro_api.bearer_token(request.headers.get("authorization"))
        if not _ct_token.verify(token, settings.config_dir):
            _ct_bremse.fail(absender)
            # 🔴 Never log the token, not even a piece of it.
            logger.info("content API: rejected request (%s token)",
                        "wrong" if token else "no")
            return _ro_antwort({"ok": False, "error": "unauthorized"}, 401,
                               {"WWW-Authenticate": "Bearer"})
        warten = _ct_menge.take()
        if warten:
            return _ro_antwort({"ok": False, "error": "too many requests"},
                               429, {"Retry-After": str(warten)})
        return None

    @app.get("/api/content/text")
    def api_content_text(request: Request, id: str | None = None,
                         seite: str | None = None):
        abgewiesen = _ct_tor(request)
        if abgewiesen is not None:
            return abgewiesen
        try:
            doc_id = _ro_api.parse_id(id)
            nr = _ct_api.parse_optional_page(seite)
        except _ro_api.BadParameter as exc:
            return _ro_antwort({"ok": False, "error": str(exc)}, 400)
        inhalt = _ct_api.get_text(db, doc_id, nr)
        if inhalt is None:
            return _ro_antwort({"ok": False, "error": "not found"}, 404)
        return _ro_antwort({"ok": True, "version": __version__, **inhalt})

    @app.get("/api/content/search")
    def api_content_search(request: Request, q: str | None = None,
                           limit: str | None = None):
        abgewiesen = _ct_tor(request)
        if abgewiesen is not None:
            return abgewiesen
        try:
            such, n = _ct_api.parse_search(q, limit)
        except _ro_api.BadParameter as exc:
            return _ro_antwort({"ok": False, "error": str(exc)}, 400)
        return _ro_antwort({"ok": True, "version": __version__,
                            **_ct_api.search(db, such, n)})

    # 🔑 Health check for Docker and external monitors (1.5.2). Open without a
    #    session on purpose, so the answer must carry nothing: no version, no
    #    path, no user. 200 {"status":"ok"} or 503 {"status":"error"}.
    @app.get("/healthz")
    def healthz():
        try:
            alive = db.ping()
        except Exception:       # noqa: BLE001 — any failure means "not healthy"
            alive = False
        return JSONResponse({"status": "ok" if alive else "error"},
                            status_code=200 if alive else 503,
                            headers={"Cache-Control": "no-store"})

    @app.get("/api/version")
    def api_version():
        from .. import updater
        return updater.version_info()

    @app.post("/api/update")
    def api_update(tag: str | None = Query(None,
                   description="Force-install this exact tag (e.g. 'v0.17.2'). "
                               "Skips the GitHub release-info lookup, useful when "
                               "the unauthenticated GitHub API is rate-limited.")):
        from .. import updater
        try:
            result = updater.install_latest(tag=tag)
        except updater.ContainerUpdateError:
            # Not a failure — the wrong door. 409 so the interface can show
            # the command that does work here instead of an error.
            raise _http_fehler(409, "err.update_in_container",
                               befehl=updater.CONTAINER_UPDATE_COMMAND) from None
        except Exception as exc:
            logger.exception("Update failed")
            raise _http_fehler(500, "err.update_failed", grund=exc)
        if result.get("updated"):
            restart = updater.restart_service()
            result["restart"] = restart
        return result

    return app
