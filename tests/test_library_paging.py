"""Library paging, light list rows and the two-step search (large stock)."""
from __future__ import annotations

import re
import shutil
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from docusort import auth  # noqa: E402
from docusort.config import load_config  # noqa: E402
from docusort.db import Database, DocumentRecord  # noqa: E402

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config"
N = 130


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("paging")
    shutil.copytree(REPO_CONFIG, tmp / "config")
    s = load_config(tmp / "config")
    for n in ("inbox", "library", "review", "processed", "logs"):
        (tmp / n).mkdir()
        setattr(s.paths, n, tmp / n)
    s.paths.db = tmp / "library" / "docusort.db"
    s.ai.provider = "bridge"
    db = Database(s.paths.db)
    db.user_create("demo", auth.hash_password("Demo-Passwort-123!"), "admin")
    for i in range(N):
        db.insert_document(DocumentRecord(
            filename=f"d{i}.pdf", original_name=f"d{i}.pdf", category="Rechnungen",
            doc_date="2026-01-15", sender="Beispiel GmbH", subject=f"Rechnung Nummer {i}",
            confidence=0.5, reasoning="Demo", library_path="", processed_path="",
            file_size=1, page_count=1, ocr_used=False, model="t", input_tokens=0,
            output_tokens=0, cost_usd=0.0, status="filed", content_hash=f"h{i}",
            extracted_text="Rechnung " * 50))
    from docusort.web.app import create_app
    c = TestClient(create_app(s, db))
    r = c.post("/login", data={"username": "demo", "password": "Demo-Passwort-123!"},
               follow_redirects=False)
    assert r.status_code in (200, 303), r.status_code
    return c, db


def _ids(html: str) -> list[int]:
    return [int(x) for x in re.findall(r'href="/document/(\d+)', html)]


def test_pages_cover_everything_once_in_order(env):
    c, db = env
    erste = c.get("/library").text
    zweite = c.get("/library?partial=1&more=1&offset=60").text
    dritte = c.get("/library?partial=1&more=1&offset=120").text
    ids = _ids(erste) + _ids(zweite) + _ids(dritte)
    erwartet = [d["id"] for d in db.list_documents(limit=1000)]
    assert ids == erwartet and len(ids) == N
    assert len(_ids(erste)) == 60 and len(_ids(zweite)) == 60 and len(_ids(dritte)) == 10
    assert "offset=60" in erste and "offset=120" in zweite
    assert "more=1" not in dritte                      # last page: no marker


def test_search_pages_match_unpaged_search(env):
    c, db = env
    alle = [d["id"] for d in db.list_documents(query="Rechnung", limit=1000)]
    s1 = c.get("/library?partial=1&q=Rechnung").text
    s2 = c.get("/library?partial=1&more=1&offset=60&q=Rechnung").text
    assert _ids(s1) + _ids(s2) + _ids(c.get("/library?partial=1&more=1&offset=120&q=Rechnung").text) == alle


def test_light_rows_drop_heavy_columns_and_keep_the_rest(env):
    _, db = env
    voll = db.list_documents(query="Rechnung", limit=5)
    leicht = db.list_documents(query="Rechnung", limit=5, light=True)
    assert [d["id"] for d in voll] == [d["id"] for d in leicht]
    assert "extracted_text" in voll[0] and "extracted_text" not in leicht[0]
    assert leicht[0]["fundstelle"] == voll[0]["fundstelle"] and leicht[0]["fundstelle"]
    assert {k: v for k, v in voll[0].items() if k not in ("extracted_text", "reasoning")} == leicht[0]
    plain = db.list_documents(limit=5, light=True)
    assert "extracted_text" not in plain[0] and plain[0]["subject"]


def test_library_is_compressed_but_downloads_are_not(env):
    c, _ = env
    r = c.get("/library", headers={"Accept-Encoding": "gzip"})
    assert r.headers.get("content-encoding") == "gzip"
    z = c.get("/api/export.zip", headers={"Accept-Encoding": "gzip"})
    assert z.headers.get("content-encoding") != "gzip"


def test_next_page_is_prefetched_and_search_debounce_is_short(env):
    c, _ = env
    voll = c.get("/library").text
    assert "keyup delay:200ms" in voll
    assert "data-mehr" in voll and "vorladen once" in voll


def test_search_shows_hit_count_and_empty_state_offers_ways_out(env):
    c, _ = env
    voll = c.get("/library?partial=1&q=Rechnung").text
    assert "data-treffer-zahl" in voll and "60" in voll      # more than one page
    assert "data-treffer-zahl" not in c.get("/library?partial=1").text   # no query, no count
    eins = c.get("/library?partial=1&q=%22Nummer+17%22").text
    assert "data-treffer-zahl" in eins
    leer = c.get("/library?partial=1&q=Rechnung+Zzzqqxx&year=1999").text
    assert "data-leer-hinweis" in leer and "data-leer-vorschlaege" in leer
    assert "q=Rechnung" in leer and "/library" in leer       # single word + drop-year link
    assert "year=1999" in leer                               # the link that keeps the year (drop q-word)
