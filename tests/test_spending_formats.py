"""Spending page: amounts and dates follow the chosen language; no hard-coded English."""
import re
from pathlib import Path

WEB = Path(__file__).resolve().parent.parent / "docusort" / "web"


def test_spending_amounts_use_the_shared_currency_format():
    src = (WEB / "templates" / "spending.html").read_text(encoding="utf-8")
    assert not re.search(r"fmt0\([^;]*\)\s*\+\s*\(?' €", src)
    assert "DS.geld(d.total, 0)" in src


def test_range_dates_follow_the_language():
    src = (WEB / "app.py").read_text(encoding="utf-8")
    body = src.split("def _dmy(", 1)[1].split("# Die Zeitraum-Arten", 1)[0]
    assert 'lang == "en"' in body and '("fr", "es", "it")' in body
    assert "_dmy(a, lang)" in src and "_dmy(data['range_start'], lang)" in src


def test_fixed_costs_dashboard_link_is_translated():
    src = (WEB / "templates" / "fixkosten.html").read_text(encoding="utf-8")
    assert "Finance Dashboard" not in src


def test_fixed_costs_chips_wrap():
    src = (WEB / "templates" / "fixkosten.html").read_text(encoding="utf-8")
    assert ".chip.chip-wrap { white-space: normal" in src
    assert 'class="chip bg' not in src and 'class="chip border' not in src


def test_ds_formatters_are_cached_and_dates_localised():
    base = (WEB / "templates" / "base.html").read_text(encoding="utf-8")
    assert "new Intl.NumberFormat(DS_LOCALE" in base and "DS._nf" in base
    assert "n.toLocaleString(DS_LOCALE" not in base
    assert "DS.datum = function" in base
    fix = (WEB / "templates" / "fixkosten.html").read_text(encoding="utf-8")
    assert "DS.datum(data.since)" in fix and "i.last\"" not in fix
