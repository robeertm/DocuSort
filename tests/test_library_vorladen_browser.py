"""Browser test: the library loads page after page (3 pages) by scrolling,
including the pre-fetch marker of every swapped-in page."""
from __future__ import annotations

import shutil
import socket
import threading
import time
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
sync_api = pytest.importorskip("playwright.sync_api")
import uvicorn  # noqa: E402

from docusort import auth  # noqa: E402
from docusort.config import load_config  # noqa: E402
from docusort.db import Database, DocumentRecord  # noqa: E402

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config"
N = 130
KARTEN = "document.querySelectorAll('#grid a[href^=\"/document/\"]').length"


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("vorladen")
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
            doc_date="2026-01-15", sender="Beispiel GmbH", subject=f"Rechnung {i}",
            confidence=0.5, reasoning="Demo", library_path="", processed_path="",
            file_size=1, page_count=1, ocr_used=False, model="t", input_tokens=0,
            output_tokens=0, cost_usd=0.0, status="filed", content_hash=f"h{i}"))
    from docusort.web.app import create_app
    app = create_app(s, db)
    with socket.socket() as k:
        k.bind(("127.0.0.1", 0)); port = k.getsockname()[1]
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    t = threading.Thread(target=srv.run, daemon=True); t.start()
    for _ in range(100):
        if srv.started:
            break
        time.sleep(0.1)
    yield f"http://127.0.0.1:{port}"
    srv.should_exit = True; t.join(5)


def test_drei_seiten_laden_beim_scrollen_nach(server):
    with sync_api.sync_playwright() as p:
        br = p.chromium.launch()
        pg = br.new_context(viewport={"width": 390, "height": 844}, has_touch=True,
                            is_mobile=True).new_page()
        pg.goto(server + "/login")
        pg.fill("input[name=username]", "demo"); pg.fill("input[name=password]", "Demo-Passwort-123!")
        pg.click("button[type=submit]"); pg.wait_for_load_state("networkidle")
        pg.goto(server + "/library"); pg.wait_for_load_state("networkidle")
        assert pg.evaluate(KARTEN) >= 60
        for _ in range(8):
            pg.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            pg.wait_for_timeout(400)
            if pg.evaluate(KARTEN) == N:
                break
        anzahl = pg.evaluate(KARTEN)
        marker = pg.evaluate("document.querySelectorAll('[data-mehr]').length")
        br.close()
    assert anzahl == N and marker == 0
