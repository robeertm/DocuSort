"""Browser test: from 2000 px the library grid has four equal columns and the
last card is not stretched."""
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
N = 7
KARTEN = "document.querySelectorAll('#grid a[href^=\"/document/\"]').length"


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("breit")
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


@pytest.mark.parametrize("breite", [2000, 2560])
def test_vier_feste_spalten_ab_2000(server, breite):
    with sync_api.sync_playwright() as p:
        br = p.chromium.launch()
        pg = br.new_context(viewport={"width": breite, "height": 1200}).new_page()
        pg.goto(server + "/login")
        pg.fill("input[name=username]", "demo"); pg.fill("input[name=password]", "Demo-Passwort-123!")
        pg.click("button[type=submit]"); pg.wait_for_load_state("networkidle")
        pg.goto(server + "/library"); pg.wait_for_load_state("networkidle")
        boxen = pg.evaluate("""[...document.querySelectorAll('#grid a[href^="/document/"]')]
            .map(a => { const r = a.getBoundingClientRect(); return [Math.round(r.x), Math.round(r.width)]; })""")
        br.close()
    assert len(boxen) == N
    xs = sorted({x for x, _ in boxen})
    assert len(xs) == 4, boxen
    breiten = {w for _, w in boxen}
    assert max(breiten) - min(breiten) <= 1, boxen
