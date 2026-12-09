"""A missing document opened as a page reads as a sentence with a way back, not raw JSON."""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from docusort import auth  # noqa: E402
from docusort.config import load_config  # noqa: E402
from docusort.db import Database  # noqa: E402

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config"


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("missing")
    shutil.copytree(REPO_CONFIG, tmp / "config")
    s = load_config(tmp / "config")
    for n in ("inbox", "library", "review", "processed", "logs"):
        (tmp / n).mkdir()
        setattr(s.paths, n, tmp / n)
    s.paths.db = tmp / "library" / "docusort.db"
    s.ai.provider = "bridge"
    db = Database(s.paths.db)
    db.user_create("demo", auth.hash_password("Demo-Passwort-123!"), "admin")
    from docusort.web.app import create_app
    c = TestClient(create_app(s, db))
    r = c.post("/login", data={"username": "demo", "password": "Demo-Passwort-123!"}, follow_redirects=False)
    assert r.status_code in (200, 303)
    return c


def test_page_navigation_gets_html_with_link_back(client):
    r = client.get("/document/99999", headers={"accept": "text/html,application/xhtml+xml"})
    assert r.status_code == 404
    assert "text/html" in r.headers["content-type"]
    assert 'href="/library"' in r.text and "{" not in r.text.split("<main>")[1]


def test_fetch_and_htmx_keep_json(client):
    r = client.get("/document/99999", headers={"accept": "*/*"})
    assert r.status_code == 404 and r.json()["code"] == "err.doc_missing"
    r = client.get("/document/99999", headers={"accept": "text/html", "hx-request": "true"})
    assert r.headers["content-type"].startswith("application/json")
