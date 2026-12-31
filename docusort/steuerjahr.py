"""Steuerjahr: the documents of one year that matter for a tax return.

Only reads data DocuSort already has (category, date, the amount read from
the text, the file). Nothing is sent anywhere and nothing is interpreted:
this is a checklist and an export, not tax advice.

Which categories count is a setting (``meta`` key ``steuer_kategorien``, a JSON
list of category names). Without a setting a conservative default is derived
from the category names (both shipped languages).
"""
from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from pathlib import Path
from typing import Any, Iterable, Iterator

from .aehnlichkeit import schlicht as _schlicht
from .finance.invoice_kind import einordnen

META_KEY = "steuer_kategorien"

# Names (plain-folded, see aehnlichkeit.schlicht) that are tax-relevant by
# default. Tradespeople invoices are filed as invoices or under Home, so those
# are part of the default; the user narrows it down in the view.
_STANDARD = (
    "steuer", "tax", "impot", "impuesto", "imposte",
    "gesundheit", "health", "sante", "salud", "salute",
    "versicherung", "versicherungen", "insurance", "assurance", "seguro", "assicurazione",
    "spenden", "spende", "donations", "donation", "dons", "donaciones", "donazioni",
    "arbeitsmittel", "work equipment", "equipment",
    "handwerker", "tradespeople", "craftsmen",
    "haus", "home", "wohnen", "maison", "hogar", "casa",
    "gehalt", "payroll", "lohn", "salaire", "nomina", "stipendio",
    "rechnung", "rechnungen", "invoices", "invoice", "factures", "facturas", "fatture",
    "ausbildung", "bildung", "education", "formation", "educacion", "istruzione",
)


def standard_kategorien(namen: Iterable[str]) -> list[str]:
    ok = {_schlicht(n) for n in _STANDARD}
    return [n for n in namen if _schlicht(n) in ok]


def gewaehlte_kategorien(db, alle_namen: Iterable[str]) -> list[str]:
    """The configured set (restricted to categories that still exist)."""
    alle = list(alle_namen)
    roh = db.meta_get(META_KEY)
    if roh is None:
        return standard_kategorien(alle)
    try:
        liste = json.loads(roh)
    except ValueError:
        return standard_kategorien(alle)
    if not isinstance(liste, list):
        return standard_kategorien(alle)
    vorhanden = {n: n for n in alle}
    return [vorhanden[n] for n in liste if n in vorhanden]


def setze_kategorien(db, namen: Iterable[str], alle_namen: Iterable[str]) -> list[str]:
    alle = set(alle_namen)
    sauber = []
    for n in namen:
        if isinstance(n, str) and n in alle and n not in sauber:
            sauber.append(n)
    db.meta_set(META_KEY, json.dumps(sauber, ensure_ascii=False))
    return sauber


def jahre(db) -> list[str]:
    """Years that have at least one document, newest first."""
    with db._lock:
        rows = db._conn.execute(
            "SELECT DISTINCT substr(COALESCE(NULLIF(doc_date,''), created_at), 1, 4) AS j "
            "FROM documents WHERE deleted_at IS NULL AND category <> '_csv_container' "
            "ORDER BY j DESC"
        ).fetchall()
    return [r["j"] for r in rows if r["j"] and r["j"].isdigit()]


def dokumente(db, jahr: str, kategorien: Iterable[str]) -> list[dict[str, Any]]:
    """Documents of ``jahr`` in the chosen categories, with check flag."""
    kats = list(kategorien)
    if not kats or not re.fullmatch(r"\d{4}", jahr or ""):
        return []
    marken = ",".join("?" * len(kats))
    with db._lock:
        rows = db._conn.execute(
            "SELECT d.id, d.doc_date, d.created_at, d.category, d.subcategory, "
            "       d.sender, d.subject, d.due_amount, d.library_path, "
            "       d.original_name, d.due_amount_src, s.geprueft_at "
            "FROM documents d LEFT JOIN steuer_geprueft s ON s.doc_id = d.id "
            "WHERE d.deleted_at IS NULL AND d.category <> '_csv_container' "
            f"  AND d.category IN ({marken}) "
            "  AND substr(COALESCE(NULLIF(d.doc_date,''), d.created_at), 1, 4) = ? "
            "ORDER BY d.category COLLATE NOCASE, "
            "         COALESCE(NULLIF(d.doc_date,''), d.created_at), d.id",
            (*kats, jahr),
        ).fetchall()
    out = []
    for r in rows:
        z = dict(r)
        z["datum"] = (z["doc_date"] or z["created_at"] or "")[:10]
        z["geprueft"] = bool(z["geprueft_at"])
        # One rule for "is this amount a claim?": the invoices page's own.
        e = einordnen(z.get("due_amount_src"), z.get("due_amount"), z["category"])
        z["art"], z["vorbehalt"] = e["art"], e["vorbehalt"]
        z["mitgezaehlt"] = e["art"] in ("forderung", "gutschrift")
        out.append(z)
    return out


def auswerten(zeilen: list[dict[str, Any]]) -> dict[str, Any]:
    """Sums per category over claims and credit notes only.

    A "hint" amount (contract balance, salary, refund ...) is shown but not
    added; a document without a read amount is counted, never summed as zero.
    """
    gruppen: dict[str, dict[str, Any]] = {}
    for z in zeilen:
        g = gruppen.setdefault(z["category"], {
            "kategorie": z["category"], "anzahl": 0, "summe": 0.0,
            "ohne_betrag": 0, "nicht_mitgezaehlt": 0, "netto": 0, "geprueft": 0,
        })
        g["anzahl"] += 1
        g["geprueft"] += 1 if z["geprueft"] else 0
        if z.get("due_amount") is None:
            g["ohne_betrag"] += 1
        elif not z["mitgezaehlt"]:
            g["nicht_mitgezaehlt"] += 1
        else:
            g["summe"] = round(g["summe"] + float(z["due_amount"]), 2)
            g["netto"] += 1 if z["vorbehalt"] == "netto" else 0
    gl = list(gruppen.values())
    return {
        "gruppen": gl,
        "anzahl": len(zeilen),
        "geprueft": sum(1 for z in zeilen if z["geprueft"]),
        "summe": round(sum(g["summe"] for g in gl), 2),
        "ohne_betrag": sum(g["ohne_betrag"] for g in gl),
        "nicht_mitgezaehlt": sum(g["nicht_mitgezaehlt"] for g in gl),
        "netto": sum(g["netto"] for g in gl),
    }


CSV_KOPF = ("kategorie", "unterkategorie", "datum", "absender", "betreff",
            "betrag", "mitgezaehlt", "vorbehalt", "geprueft", "datei")


def _zelle(v: Any) -> str:
    s = "" if v is None else str(v)
    # Spreadsheet formula injection: a text starting with = + - @ is data.
    if s[:1] in ("=", "+", "@") or (s[:1] == "-" and not re.fullmatch(r"-\d+([.,]\d+)?", s)):
        s = "'" + s
    return s


def _betrag(v: Any) -> str:
    return "" if v is None else f"{float(v):.2f}".replace(".", ",")


def archivname(z: dict[str, Any]) -> str:
    """Path inside the ZIP: <category>/<date>_<original file name>."""
    def sicher(t: str) -> str:
        t = re.sub(r'[/\\:*?"<>|\x00-\x1f]', "_", t or "").strip(". ") or "x"
        return t[:80]
    name = Path(z.get("library_path") or z.get("original_name") or "").name \
        or z.get("original_name") or f"{z['id']}"
    return f"{sicher(z['category'])}/{z['datum']}_{z['id']}_{sicher(name)}"


def csv_text(zeilen: list[dict[str, Any]]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";", lineterminator="\r\n")
    w.writerow(CSV_KOPF)
    for z in zeilen:
        w.writerow([_zelle(z["category"]), _zelle(z.get("subcategory")), z["datum"],
                    _zelle(z.get("sender")), _zelle(z.get("subject")),
                    _betrag(z.get("due_amount")),
                    "ja" if z.get("mitgezaehlt") and z.get("due_amount") is not None else "nein",
                    z.get("vorbehalt") or "", "ja" if z["geprueft"] else "nein",
                    _zelle(archivname(z))])
    # BOM so spreadsheets read umlauts correctly.
    return "\ufeff" + buf.getvalue()


def vorhanden(zeilen: list[dict[str, Any]]) -> int:
    return sum(1 for z in zeilen if Path(z.get("library_path") or "").is_file())


def zip_stream(zeilen: list[dict[str, Any]], jahr: str,
               chunk_size: int = 64 * 1024) -> Iterator[bytes]:
    """Stream a ZIP: the CSV overview plus the originals sorted by category."""
    from .export import _StreamingBuffer
    buf = _StreamingBuffer()
    zf = zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED, allowZip64=True)
    zf.writestr(f"steuerjahr-{jahr}.csv", csv_text(zeilen))
    yield buf.drain()
    seen: set[str] = set()
    for z in zeilen:
        src = Path(z.get("library_path") or "")
        arc = archivname(z)
        if not src.is_file() or arc in seen:
            continue
        seen.add(arc)
        try:
            with src.open("rb") as f, zf.open(arc, "w", force_zip64=True) as dst:
                while True:
                    chunk = f.read(chunk_size)
                    if not chunk:
                        break
                    dst.write(chunk)
                    data = buf.drain()
                    if data:
                        yield data
        except OSError:
            continue
        tail = buf.drain()
        if tail:
            yield tail
    zf.close()
    yield buf.drain()
