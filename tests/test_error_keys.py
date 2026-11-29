"""Every user-facing error comes from a translation key, in all languages."""
from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
PKG = ROOT / "docusort"
LANGS = ("de", "en", "fr", "es", "it")
KEY_RE = re.compile(r"""["'](err\.[\w.]+)["']""")


def _locales() -> dict[str, dict[str, str]]:
    return {l: json.loads((PKG / "locales" / f"{l}.json").read_text(encoding="utf-8"))
            for l in LANGS}


def _used_keys() -> dict[str, str]:
    used: dict[str, str] = {}
    for py in PKG.rglob("*.py"):
        for k in KEY_RE.findall(py.read_text(encoding="utf-8")):
            used.setdefault(k, py.name)
    return used


def test_every_error_key_exists_in_all_languages():
    loc = _locales()
    used = _used_keys()
    assert len(used) >= 100
    for lang in LANGS:
        missing = sorted(k for k in used if k not in loc[lang])
        assert not missing, f"{lang}: {missing[:5]}"


def test_placeholders_match_across_languages():
    loc = _locales()
    ph = lambda t: set(re.findall(r"\{(\w+)\}", t))  # noqa: E731
    bad = [k for k in _used_keys()
           if len({frozenset(ph(loc[l][k])) for l in LANGS}) != 1]
    assert not bad, bad[:5]


def test_name_check_messages_are_translated():
    from docusort import kategorien
    from docusort.i18n import anfrage_sprache, setze_anfrage_sprache  # noqa: F401
    import docusort.i18n as i18n

    seen = {}
    for lang in LANGS:
        token = setze_anfrage_sprache(lang)
        try:
            with pytest.raises(kategorien.NameFehler) as ei:
                kategorien.pruefe_namen("CON", [])
            seen[lang] = str(ei.value)
            with pytest.raises(kategorien.NameFehler) as e2:
                kategorien.pruefe_namen("", [])
            assert "err.catname" not in str(e2.value)
            with pytest.raises(kategorien.NameFehler) as e3:
                kategorien.pruefe_namen("a" * 90, [])
            assert "{" not in str(e3.value) and "40" in str(e3.value)
        finally:
            i18n._anfrage_sprache.reset(token)
    assert len(set(seen.values())) == len(LANGS)
    assert all("CON" in v and "{" not in v for v in seen.values())


def _login(env):
    from docusort import auth
    env["db"].user_create("t", auth.hash_password("Test-Passwort-123!"), "admin")
    r = env["client"].post("/login", data={"username": "t", "password": "Test-Passwort-123!"},
                           follow_redirects=False)
    assert r.status_code in (200, 302, 303), r.status_code


pytest.importorskip("fastapi")
from test_content_api import env  # noqa: E402,F401 — fixture reused


@pytest.mark.parametrize("lang,word", [("de", "gibt es nicht"), ("en", "No such document"),
                                       ("it", "non esiste")])
def test_error_response_has_code_and_language(env, lang, word):
    _login(env)
    r = env["client"].post("/api/document/987654/delete", cookies={"lang": lang},
                           headers={"Accept-Language": lang})
    assert r.status_code == 400
    body = r.json()
    assert body["code"] == "err.doc_missing"
    assert word in body["detail"]


def test_plain_http_exception_has_no_code(env):
    _login(env)
    r = env["client"].get("/api/does-not-exist")
    assert r.status_code == 404
    assert "code" not in r.json()


def test_no_literal_sentence_in_name_errors():
    for name in ("kategorien.py",):
        src = (PKG / name).read_text(encoding="utf-8")
        assert not re.search(r"raise NameFehler\(\s*[\"']", src), name
    db = (PKG / "db.py").read_text(encoding="utf-8")
    assert not re.search(r"raise ValueError\(\s*f?[\"'][^\"']*(Bitte|gibt es schon)", db)
