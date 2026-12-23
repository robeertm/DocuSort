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


def test_fixed_costs_checkboxes_have_a_44px_touch_area_on_phones():
    fix = (WEB / "templates" / "fixkosten.html").read_text(encoding="utf-8")
    base = (WEB / "templates" / "base.html").read_text(encoding="utf-8")
    # Every checkbox sits inside a label; the phone card rows use the enlarged cb-hit label.
    assert len(re.findall(r'<label class="cb-hit shrink-0"><input type="checkbox"', fix)) == 3
    assert "label.cb-hit:has(> input) { min-width: 44px; min-height: 44px;" in base
    assert "label:has(> input[type=checkbox]), label:has(> input[type=radio]) { min-height: 44px;" in base
    # Only the desktop table (hidden below sm) keeps bare checkboxes.
    for m in re.finditer(r'<input type="checkbox"', fix):
        before = fix[max(0, m.start() - 400):m.start()]
        assert "<label" in before or "<td" in before


def test_fixkosten_next_due_uses_locale_date():
    from pathlib import Path
    fix = Path("docusort/web/templates/fixkosten.html").read_text()
    assert "DS.datum(i.next_due)" in fix
    assert "i.next_due || " not in fix
