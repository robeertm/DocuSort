"""The phone "More" sheet puts all language buttons in one equal-width row."""
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent / "docusort" / "web" / "templates" / "base.html"


def test_language_buttons_share_one_row():
    src = BASE.read_text(encoding="utf-8")
    assert 'class="lang-row"' in src
    assert ".lang-row > button { flex: 1 1 0;" in src
    assert "min-height: 44px" in src.split(".lang-row > button")[1].split("}")[0]
