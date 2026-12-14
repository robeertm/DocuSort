"""The delivery account of the mail companion must survive an update.

Background: the companion hands attachments over through the front door
(`POST /upload`) with a dedicated `deliver` account. Its word lives in a file in
the config folder, and `konto_sichern()` runs on EVERY start. If an update
touched that account (new hash, lost role, deactivated, session wiped) the
companion would be locked out — and since a login session lasts 30 days, the
first refusal shows up weeks later. These tests play the update on an existing
installation (a database written by an earlier release) and check that the
door stays open.

Run with `python3 -m pytest tests/test_postwache_lieferkonto.py`.
"""
from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest

fastapi = pytest.importorskip("fastapi")
pytest.importorskip("multipart", reason="python-multipart is needed for /login and /upload")
from fastapi.testclient import TestClient  # noqa: E402

from docusort import auth, postwache  # noqa: E402
from docusort.config import load_config  # noqa: E402
from docusort.db import Database  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
REPO_CONFIG = ROOT / "config"
FIXTURES = sorted((ROOT / "tests" / "fixtures" / "db").glob("docusort_*.db"))


def _settings(tmp_path: Path, db_path: Path):
    cfg_dir = tmp_path / "config"
    if not cfg_dir.exists():
        shutil.copytree(REPO_CONFIG, cfg_dir)
    settings = load_config(cfg_dir)
    for name in ("inbox", "library", "review", "processed", "logs"):
        d = tmp_path / name
        d.mkdir(exist_ok=True)
        setattr(settings.paths, name, d)
    settings.paths.db = db_path
    settings.ai.provider = "openai_compat"      # past the first-run gate
    settings.ai.base_url = "http://127.0.0.1:9"
    return settings, cfg_dir


def _start(tmp_path: Path, db_path: Path):
    """One start of the application, as the container does it."""
    from docusort.web.app import create_app
    settings, cfg_dir = _settings(tmp_path, db_path)
    db = Database(db_path)
    # An installation that has been in use has its admin; without one the
    # application sends every request to the setup wizard.
    if db.user_by_name("admin") is None:
        db.user_create("admin", auth.hash_password("admin-" + "x" * 20),
                       auth.ROLE_ADMIN, display_name="admin")
    app = create_app(settings, db)
    return TestClient(app, follow_redirects=False), db, cfg_dir


def _login(client: TestClient, word: str):
    return client.post("/login", data={"username": postwache.BENUTZER,
                                       "password": word, "next": "/"})


def _upload(client: TestClient):
    return client.post("/upload",
                       files={"files": ("rechnung.pdf", b"%PDF-1.4\n%probe\n",
                                        "application/pdf")})


def _row(db_path: Path) -> dict:
    with sqlite3.connect(db_path) as c:
        c.row_factory = sqlite3.Row
        r = c.execute("SELECT * FROM users WHERE username = ?",
                      (postwache.BENUTZER,)).fetchone()
    return dict(r) if r else {}


@pytest.fixture(params=[None] + list(FIXTURES),
                ids=["fresh"] + [f.stem for f in FIXTURES])
def bestand(request, tmp_path, monkeypatch):
    """An existing installation: a database from an earlier release (or a fresh
    one), the coupling word in its file and the delivery account created the way
    a first start creates it."""
    monkeypatch.delenv(postwache.UMGEBUNG, raising=False)
    db_path = tmp_path / "docusort.db"
    if request.param is not None:
        shutil.copy(request.param, db_path)
    first_client, first_db, cfg_dir = _start(tmp_path, db_path)
    word = (cfg_dir / postwache.DATEI).read_text(encoding="utf-8").strip()
    first_db._conn.close()
    return {"tmp": tmp_path, "db": db_path, "cfg": cfg_dir, "word": word}


def test_first_start_creates_account_with_narrow_role(bestand):
    r = _row(bestand["db"])
    assert r["role"] == auth.ROLE_DELIVER
    assert r["is_active"] == 1
    assert not r["must_change_password"]
    assert len(bestand["word"]) >= 16


def test_upload_works_before_and_after_update(bestand):
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    login = _login(client, bestand["word"])
    assert login.status_code == 303 and "ds_session" in login.cookies
    assert _upload(client).status_code == 200
    db._conn.close()
    # ── the update: the application starts again on the same data ──
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    login = _login(client, bestand["word"])
    assert login.status_code == 303 and "ds_session" in login.cookies, \
        "the delivery account could no longer log in after the restart"
    resp = _upload(client)
    assert resp.status_code == 200
    assert resp.json().get("saved"), resp.text
    db._conn.close()


def test_update_leaves_the_account_exactly_as_it_was(bestand):
    before = _row(bestand["db"])
    for _ in range(3):                           # three restarts / updates
        client, db, _ = _start(bestand["tmp"], bestand["db"])
        db._conn.close()
    after = _row(bestand["db"])
    for field in ("id", "password_hash", "role", "is_active",
                  "must_change_password", "display_name"):
        assert after[field] == before[field], field
    assert (bestand["cfg"] / postwache.DATEI).read_text(encoding="utf-8").strip() \
        == bestand["word"]


def test_session_of_the_companion_survives_a_restart(bestand):
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    cookie = _login(client, bestand["word"]).cookies["ds_session"]
    db._conn.close()
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    client.cookies.set("ds_session", cookie)
    assert _upload(client).status_code == 200, "a running session must outlive an update"
    db._conn.close()


def test_account_stays_narrow_it_may_only_upload(bestand):
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    _login(client, bestand["word"])
    for path in ("/api/documents", "/library", "/finance"):
        r = client.get(path)
        assert r.status_code in (401, 403, 303, 404), (path, r.status_code)
        assert "documents" not in r.text[:200].lower() or r.status_code != 200
    db._conn.close()


def test_the_file_is_the_source_of_truth_for_the_word(bestand):
    """The other side (the companion) must carry the SAME word as the file.
    A restart sets the account to the file's word — so the file, not the old
    database value, decides."""
    neu = "neues-wort-" + "z" * 20
    (bestand["cfg"] / postwache.DATEI).write_text(neu, encoding="utf-8")
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    assert _login(client, neu).status_code == 303
    assert _login(client, bestand["word"]).status_code != 303
    db._conn.close()


def test_a_deactivated_or_widened_account_is_pulled_back_on_start(bestand):
    c = sqlite3.connect(bestand["db"])
    c.execute("UPDATE users SET role='user', is_active=0, must_change_password=1 "
              "WHERE username=?", (postwache.BENUTZER,))
    c.commit()
    c.close()
    client, db, _ = _start(bestand["tmp"], bestand["db"])
    r = _row(bestand["db"])
    assert (r["role"], r["is_active"], r["must_change_password"]) == (
        auth.ROLE_DELIVER, 1, 0)
    assert _login(client, bestand["word"]).status_code == 303
    db._conn.close()
