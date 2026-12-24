"""From 2000 px the library grid must not stretch its last card."""
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent / "docusort/web/templates/base.html"


def test_wide_screens_do_not_stretch_last_card():
    css = BASE.read_text(encoding="utf-8")
    block = css.split("@media (min-width: 2000px)", 1)[1].split("\n  }\n", 1)[0]
    assert "repeat(4, minmax(0, 1fr))" in block
    assert ":last-child:nth-child(n) { grid-column: auto; }" in block
    # the stretch rules stay below 2000 px
    assert css.index("3n+1") < css.index("min-width: 2000px")
