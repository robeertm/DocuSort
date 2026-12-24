"""Plain-language failure texts exist in all 5 languages and views use the helpers."""
import json, re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LANGS = ("de", "en", "fr", "es", "it")
KEYS = ("network", "auth", "notfound", "toolarge", "server", "other", "extract")


def test_klartext_keys_all_languages():
    for l in LANGS:
        loc = json.loads((ROOT / "docusort/locales" / f"{l}.json").read_text(encoding="utf-8"))
        for k in KEYS:
            assert len(loc.get(f"common.err.{k}", "")) > 20, (l, k)
        assert "{code}" in loc["common.err.server"] and "{code}" in loc["common.err.other"]


def test_views_have_no_raw_http_or_message():
    for f in (ROOT / "docusort/web/templates").glob("*.html"):
        s = f.read_text(encoding="utf-8")
        if f.name in ("base.html", "login.html", "auth_base.html"):
            continue
        assert not re.search(r"['\"`]HTTP ?['\"`]? ?\+|HTTP \$\{", s), f.name
        assert "e.message || String(e)" not in s, f.name


def test_no_glued_helper_calls():
    for f in (ROOT / "docusort/web/templates").glob("*.html"):
        s = f.read_text(encoding="utf-8")
        assert not re.search(r"(Error|alert)DS\.", s), f.name


def test_inline_scripts_parse():
    import shutil, subprocess, tempfile
    node = shutil.which("node")
    if not node:
        import pytest
        pytest.skip("node missing")
    for f in (ROOT / "docusort/web/templates").glob("*.html"):
        s = f.read_text(encoding="utf-8")
        for i, m in enumerate(re.finditer(r"<script(?![^>]*\bsrc=)[^>]*>(.*?)</script>", s, re.S)):
            code = m.group(1)
            code = re.sub(r"\{#.*?#\}", "", code, flags=re.S)
            code = re.sub(r"\{%.*?%\}", "", code, flags=re.S)
            code = re.sub(r"\{\{.*?\}\}", "null", code, flags=re.S)
            with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as t:
                t.write(code)
            r = subprocess.run([node, "--check", t.name], capture_output=True, text=True)
            assert r.returncode == 0, f"{f.name} script {i}: {r.stderr[:300]}"
