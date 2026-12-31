"""Tax-year view (DJ31): selection, sums, checked marks, CSV and ZIP export."""
from __future__ import annotations

import csv
import io
import shutil
import zipfile
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from docusort import auth, steuerjahr  # noqa: E402
from docusort.config import load_config  # noqa: E402
from docusort.db import Database, DocumentRecord  # noqa: E402

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config"


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("steuer")
    shutil.copytree(REPO_CONFIG, tmp / "config")
    s = load_config(tmp / "config")
    for n in ("inbox", "library", "review", "processed", "logs"):
        (tmp / n).mkdir()
        setattr(s.paths, n, tmp / n)
    s.paths.db = tmp / "library" / "docusort.db"
    s.ai.provider = "bridge"
    db = Database(s.paths.db)
    db.user_create("demo", auth.hash_password("Demo-Passwort-123!"), "admin")

    def add(cat, datum, betrag, name, mit_datei=True):
        p = tmp / "library" / f"{name}.pdf"
        if mit_datei:
            p.write_bytes(b"%PDF-1.4 " + name.encode())
        rid = db.insert_document(DocumentRecord(
            filename=f"{name}.pdf", original_name=f"{name}.pdf", category=cat,
            doc_date=datum, sender="=Boese GmbH" if name == "a1" else "Beispiel GmbH",
            subject=name, confidence=0.5, reasoning="t", library_path=str(p),
            processed_path="", file_size=1, page_count=1, ocr_used=False, model="t",
            input_tokens=0, output_tokens=0, cost_usd=0.0, status="filed",
            content_hash=f"h-{name}", extracted_text="x"))
        if betrag is not None:
            with db._lock:
                db._conn.execute("UPDATE documents SET due_amount=? WHERE id=?", (betrag, rid))
                db._conn.commit()
        return rid

    ids = {
        "a1": add("Health", "2026-03-01", 10.5, "a1"),
        "a2": add("Health", "2026-04-01", 20.25, "a2"),
        "a3": add("Health", "2026-05-01", None, "a3"),
        "b1": add("Insurance", "2026-06-01", 100.0, "b1"),
        "old": add("Health", "2025-06-01", 999.0, "old"),
        "other": add("Fahrzeugfoto", "2026-06-01", 5.0, "other"),
    }
    from docusort.web.app import create_app
    c = TestClient(create_app(s, db))
    r = c.post("/login", data={"username": "demo", "password": "Demo-Passwort-123!"},
               follow_redirects=False)
    assert r.status_code in (200, 303)
    return c, db, ids


def test_year_selection_and_sums(env):
    c, _, _ = env
    d = c.get("/api/steuerjahr?jahr=2026").json()
    assert d["anzahl"] == 4                      # old year and unlisted category excluded
    health = next(g for g in d["gruppen"] if g["kategorie"] == "Health")
    assert health["summe"] == 30.75 and health["ohne_betrag"] == 1 and health["anzahl"] == 3
    assert d["summe"] == 130.75 and d["ohne_betrag"] == 1
    assert "2025" in d["jahre"] and "2026" in d["jahre"]


def test_checked_mark_roundtrip(env):
    c, _, ids = env
    r = c.post("/api/steuerjahr/geprueft", json={"ids": [ids["a1"], ids["a2"]], "an": True})
    assert r.json()["geaendert"] == 2
    assert c.get("/api/steuerjahr?jahr=2026").json()["geprueft"] == 2
    c.post("/api/steuerjahr/geprueft", json={"ids": [ids["a1"]], "an": False})
    assert c.get("/api/steuerjahr?jahr=2026").json()["geprueft"] == 1
    assert c.post("/api/steuerjahr/geprueft", json={"ids": ["x"], "an": True}).status_code == 400


def test_category_setting_changes_selection(env):
    c, _, _ = env
    r = c.post("/api/steuerjahr/kategorien", json={"kategorien": ["Insurance", "Nope"]})
    assert r.json()["gewaehlt"] == ["Insurance"]
    assert c.get("/api/steuerjahr?jahr=2026").json()["anzahl"] == 1
    c.post("/api/steuerjahr/kategorien", json={"kategorien": ["Health", "Insurance"]})
    assert c.get("/api/steuerjahr?jahr=2026").json()["anzahl"] == 4


def test_csv_export_and_formula_guard(env):
    c, _, _ = env
    r = c.get("/api/steuerjahr/export.csv?jahr=2026")
    assert r.status_code == 200 and r.content.startswith(b"\xef\xbb\xbf")
    rows = list(csv.reader(io.StringIO(r.content.decode("utf-8-sig")), delimiter=";"))
    assert tuple(rows[0]) == steuerjahr.CSV_KOPF and len(rows) == 5
    assert any(row[3] == "'=Boese GmbH" for row in rows[1:])
    assert any(row[5] == "20,25" and row[6] == "ja" for row in rows[1:])


def test_zip_has_originals_by_category_and_csv(env):
    c, _, _ = env
    r = c.get("/api/steuerjahr/export.zip?jahr=2026")
    z = zipfile.ZipFile(io.BytesIO(r.content))
    names = z.namelist()
    assert "steuerjahr-2026.csv" in names
    assert sum(n.startswith("Health/") for n in names) == 3
    assert sum(n.startswith("Insurance/") for n in names) == 1
    assert not any("old" in n or "other" in n for n in names)
    assert z.testzip() is None


def test_page_renders_and_bad_year_rejected(env):
    c, _, _ = env
    assert "steuerjahr()" in c.get("/steuerjahr").text
    assert c.get("/api/steuerjahr?jahr=abc").status_code == 400


def test_default_categories_are_conservative():
    assert steuerjahr.standard_kategorien(["Health", "Vehicle", "Tax", "Gesundheit"]) \
        == ["Health", "Tax", "Gesundheit"]


def _zeile(art_src, betrag, kat="Health"):
    from docusort.finance.invoice_kind import einordnen
    e = einordnen(art_src, betrag, kat)
    return {"category": kat, "due_amount": betrag, "geprueft": False,
            "mitgezaehlt": e["art"] in ("forderung", "gutschrift"),
            "vorbehalt": e["vorbehalt"], "datum": "2026-01-01", "id": 1,
            "library_path": "", "original_name": "x.pdf"}


def test_sum_counts_only_claims_and_credit_notes():
    zeilen = [
        _zeile("Rechnungsbetrag 100,00 €", 100.0),
        _zeile("Gesamtes Vertragsguthaben 21.357,37 EUR", 21357.37),   # hint
        _zeile("Auszahlung 3.120,00 €", 3120.0, "Payroll"),            # salary role
        _zeile("Erstattung 812,00 €", 812.0),                          # hint
        _zeile("Rechnungsbetrag (Guthaben) -20,00 €", -20.0),          # credit note
        _zeile("Summe Netto 50,00 €", 50.0),                           # counted, net
        _zeile(None, None),                                            # no amount
    ]
    r = steuerjahr.auswerten(zeilen)
    assert r["summe"] == 130.0
    assert r["nicht_mitgezaehlt"] == 3 and r["ohne_betrag"] == 1 and r["netto"] == 1
    # the CSV adds up to the same sum
    rows = list(csv.reader(io.StringIO(steuerjahr.csv_text(zeilen).lstrip("\ufeff")), delimiter=";"))
    kopf = rows[0]
    gez = sum(float(x[kopf.index("betrag")].replace(",", ".")) for x in rows[1:]
              if x[kopf.index("mitgezaehlt")] == "ja")
    assert round(gez, 2) == r["summe"]
    assert [x[kopf.index("vorbehalt")] for x in rows[1:]].count("netto") == 1


def test_api_sum_matches_csv(env):
    c, db, ids = env
    with db._lock:
        db._conn.execute("UPDATE documents SET due_amount_src='Gesamtes Vertragsguthaben 100,00 EUR' WHERE id=?",
                         (ids["b1"],))
        db._conn.commit()
    d = c.get("/api/steuerjahr?jahr=2026").json()
    assert d["nicht_mitgezaehlt"] == 1 and d["summe"] == 30.75
    rows = list(csv.reader(io.StringIO(c.get("/api/steuerjahr/export.csv?jahr=2026").content.decode("utf-8-sig")), delimiter=";"))
    kopf = rows[0]
    gez = sum(float(x[kopf.index("betrag")].replace(",", ".")) for x in rows[1:]
              if x[kopf.index("mitgezaehlt")] == "ja")
    assert round(gez, 2) == d["summe"]
