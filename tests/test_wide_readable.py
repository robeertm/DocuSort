"""Wide screens: running text keeps a readable measure; no mid-word breaks in the fixed-costs tile."""
from pathlib import Path

WEB = Path(__file__).resolve().parent.parent / "docusort" / "web" / "templates"


def test_running_text_has_a_measure_on_wide_screens():
    src = (WEB / "base.html").read_text(encoding="utf-8")
    assert "min-width: 1024px" in src and "max-width: 68ch" in src


def test_fixed_costs_tile_wraps_after_slash():
    src = (WEB / "fixkosten.html").read_text(encoding="utf-8")
    assert "u200b" in src


def test_leaderboard_label_has_tooltip():
    src = (WEB / "spending.html").read_text(encoding="utf-8")
    assert ':title="r.label"' in src
