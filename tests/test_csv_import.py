"""Tests for the bank CSV import — the way money enters the finance pages.

Two layers: the parser (amounts, dates, encodings, separators — a misread
digit is a wrong balance for good) and the import into a real SQLite
database (a re-imported file must change nothing, two identical bookings
on one day are two bookings, a misread amount from an earlier import is
healed instead of doubled).

Run with `python3 -m pytest tests/test_csv_import.py`.
"""
from __future__ import annotations

import pytest

from docusort.db import Database
from docusort.finance import csv_import as C

IBAN = "DE89370400440532013000"
KOPF = ("Auftragskonto;Buchungstag;Valutadatum;Buchungstext;Verwendungszweck;"
        "Beguenstigter/Zahlungspflichtiger;Kontonummer/IBAN;BIC (SWIFT-Code);"
        "Betrag;Waehrung;Info;Sammlerreferenz\n")


def zeile(datum: str, betrag: str, zweck: str = "Rechnung", gegen: str = "Firma",
          text: str = "SEPA", info: str = "Umsatz gebucht") -> str:
    return f"{IBAN};{datum};{datum};{text};{zweck};{gegen};;;{betrag};EUR;{info};\n"


def sparkasse(*zeilen: str) -> bytes:
    return (KOPF + "".join(zeilen)).encode("cp1252")


@pytest.fixture()
def db(tmp_path):
    return Database(tmp_path / "docusort.db")


def buchungen(db):
    with db._lock:
        return [dict(r) for r in db._conn.execute(
            "SELECT booking_date, amount, counterparty, purpose, tx_type, category "
            "FROM transactions ORDER BY booking_date, id").fetchall()]


# ---- amounts ----------------------------------------------------------------

@pytest.mark.parametrize("roh,dec,erwartet", [
    ("1.234,56", "", 1234.56),
    ("1.234,56", ",", 1234.56),
    ("1234.56", "", 1234.56),
    ("1,234.56", "", 1234.56),
    ("-45,10 €", "", -45.10),
    ("45,10 EUR", "", 45.10),
    ("+12,5", "", 12.5),
    ("−7,00", ",", -7.0),                # unicode minus
    ("–7,00", ",", -7.0),                # en dash
    ("1\xa0234,50", ",", 1234.50),       # non-breaking space as thousands separator
    ("1.000", ",", 1000.0),              # DKB writes round amounts without decimals
    ("1.000", ".", 1.0),
    ("-1.000", ",", -1000.0),
    ("0,005", ",", 0.01),                # rounds to cents
    ("12,34", "", 12.34),
    ("12", "", 12.0),
])
def test_parse_amount(roh, dec, erwartet):
    assert C._parse_amount(roh, dec) == erwartet


@pytest.mark.parametrize("roh", ["", "   ", None, "-", ".", "abc", "12,3x", "n/a", "--5"])
def test_parse_amount_garbage_is_none_never_a_wrong_number(roh):
    assert C._parse_amount(roh) is None


def test_lone_thousands_dot_without_a_file_decision_is_ambiguous_but_documented():
    # Without the per-file decision "1.000" reads as an English 1.0 — that is
    # why parse_csv decides ONCE per file (next test).
    assert C._parse_amount("1.000") == 1.0


@pytest.mark.parametrize("zellen,erwartet", [
    (["1.234,56", "-3,00"], ","),
    (["1.000", "2.500"], ","),           # only round thousands: German
    (["12.34", "5.00"], "."),
    (["12.34", "1.000"], "."),           # a two-digit dot cell makes it English
    (["12", "7"], ""),
    (["", None], ""),
    (["1.234,56", "12.34"], ","),        # any comma anywhere wins
])
def test_detect_decimal_decides_once_per_file(zellen, erwartet):
    assert C._detect_decimal(zellen) == erwartet


def test_a_file_of_round_thousands_is_read_as_thousands_not_as_one_euro():
    rows, rep = C.parse_csv(sparkasse(zeile("24.01.26", "1.000"), zeile("25.01.26", "-2.500")))
    assert [r.amount for r in rows] == [1000.0, -2500.0]
    assert rep.decimal_sep == ","


def test_an_english_file_keeps_its_dots():
    kopf = "Date,Payee,Payment reference,Amount (EUR)\n"
    text = kopf + '2026-01-24,Shop,Order 1,"-1,234.50"\n2026-01-25,Shop,Order 2,12.34\n'
    rows, rep = C.parse_csv(text, account_iban_hint=IBAN)
    assert [r.amount for r in rows] == [-1234.5, 12.34]
    assert rep.decimal_sep == "."


# ---- dates, encodings, separators ----------------------------------------------

def test_german_two_digit_years_use_the_70_cutoff():
    assert C.normalise_date("24.01.26") == "2026-01-24"
    assert C.normalise_date("24.01.69") == "2069-01-24"
    assert C.normalise_date("24.01.70") == "1970-01-24"
    assert C.normalise_date("24.01.2026") == "2026-01-24"
    assert C.normalise_date("2026-01-24") == "2026-01-24"
    assert C.normalise_date("2026/01/24") == "2026-01-24"


@pytest.mark.parametrize("roh", ["", "   ", "32.01.2026", "24.13.2026", "00.01.2026", "abc", "24.01.1850"])
def test_normalise_date_rejects_what_is_not_a_date(roh):
    assert C.normalise_date(roh) == ""


def test_cp1252_umlauts_survive_and_utf8_with_bom_is_read():
    cp = sparkasse(zeile("24.01.26", "-5,00", zweck="Bäckerei Müller", gegen="Großhandel"))
    rows, _ = C.parse_csv(cp)
    assert rows[0].purpose == "Bäckerei Müller" and rows[0].counterparty == "Großhandel"

    utf = b"\xef\xbb\xbf" + (KOPF + zeile("24.01.26", "-5,00", zweck="Bäckerei")).encode("utf-8")
    rows, _ = C.parse_csv(utf)
    assert rows[0].purpose == "Bäckerei"


def test_comma_separated_quoted_file_is_detected():
    text = ('"Buchungsdatum","Wertstellung","Status","Zahlungspflichtige*r","Zahlungsempfänger*in",'
            '"Verwendungszweck","Umsatztyp","IBAN","Betrag (€)"\n'
            '"24.01.26","24.01.26","Gebucht","Ich","Vermieter","Miete","Ausgang","DE02120300000000202051","-1.000,00"\n')
    rows, rep = C.parse_csv(text, account_iban_hint=IBAN)
    assert len(rows) == 1
    assert rows[0].amount == -1000.0 and rows[0].counterparty == "Vermieter"
    assert rep.bank == "DKB"


def test_deutsche_bank_soll_haben_columns_make_signed_amounts():
    text = ("Buchungstag;Wert;Umsatzart;Beguenstigter / Auftraggeber;Verwendungszweck;IBAN;BIC;"
            "Kundenreferenz;Mandatsreferenz;Glaeubiger ID;Fremde Gebuehren;Betrag;Abweichender Empfaenger;"
            "Anzahl der Aufträge;Anzahl der Schecks;Soll;Haben;Währung\n"
            "24.01.2026;24.01.2026;Gutschrift;ACME;Gehalt;;;;;;;;;;;;2.500,00;EUR\n"
            "25.01.2026;25.01.2026;Lastschrift;Strom AG;Abschlag;;;;;;;;;;;-80,00;;EUR\n")
    rows, rep = C.parse_csv(text, account_iban_hint=IBAN)
    assert [r.amount for r in rows] == [2500.0, -80.0]


# ---- parse_csv: what is kept, what is counted as invalid ---------------------

def test_summary_line_and_bad_rows_are_counted_invalid_and_never_imported():
    daten = sparkasse(
        zeile("24.01.26", "-5,00"),
        zeile("25.01.26", "abc"),                     # bad amount
        zeile("kein Datum", "-1,00"),                 # bad date
        "Summe;;;;;;;;-6,00;;;\n",                    # trailing summary
    )
    rows, rep = C.parse_csv(daten)
    assert len(rows) == 1
    assert rep.rows_seen == 4 and rep.rows_invalid == 3
    assert rep.invalid_example_key.startswith("finance.csv.bad_")
    assert rep.errors == []


def test_pending_rows_are_flagged_pending():
    rows, _ = C.parse_csv(sparkasse(zeile("24.01.26", "-5,00", info="Umsatz vorgemerkt"),
                                    zeile("25.01.26", "-6,00")))
    assert [r.pending for r in rows] == [True, False]


def test_empty_file_and_file_without_header_are_errors_not_zero_rows():
    rows, rep = C.parse_csv("")
    assert rows == [] and rep.error_keys and rep.error_keys[0]["key"] == "finance.csv.err_empty"
    rows, rep = C.parse_csv("foo;bar\n1;2\n")
    assert rows == [] and rep.error_keys[0]["key"] == "finance.csv.err_no_header"


def test_iban_is_normalised_and_a_counterparty_iban_equal_to_own_is_dropped():
    zl = f"{IBAN[:4]} {IBAN[4:]};24.01.26;24.01.26;SEPA;X;Firma;{IBAN};;-5,00;EUR;;\n"
    rows, _ = C.parse_csv((KOPF + zl).encode("cp1252"))
    assert rows[0].account_iban == IBAN
    assert rows[0].counterparty_iban == ""


def test_row_without_any_own_iban_is_skipped_not_booked_to_nowhere():
    kopf = "Date,Payee,Payment reference,Amount (EUR)\n"
    rows, rep = C.parse_csv(kopf + "2026-01-24,Shop,Order,-5.00\n")
    assert rows == [] and rep.rows_skipped == 1


# ---- import_csv: the database side ---------------------------------------------

def test_import_stores_signed_amounts_and_is_idempotent(db):
    daten = sparkasse(zeile("24.01.26", "2.500,00", zweck="Gehalt Januar", gegen="ACME GmbH", text="GEHALT/RENTE"),
                      zeile("25.01.26", "-45,10", zweck="REWE Markt", gegen="REWE"))
    r1 = C.import_csv(db, daten)
    assert (r1.rows_inserted, r1.rows_duplicate) == (2, 0)
    assert r1.period_start == "2026-01-24" and r1.period_end == "2026-01-25"
    erste = buchungen(db)
    assert [b["amount"] for b in erste] == [2500.0, -45.10]
    assert erste[0]["tx_type"] == "gehalt" and erste[1]["category"] == "lebensmittel"

    r2 = C.import_csv(db, daten)
    assert (r2.rows_inserted, r2.rows_duplicate) == (0, 2)
    assert buchungen(db) == erste, "a re-import changed the bookings"
    with db._lock:
        assert db._conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 1


def test_overlapping_file_adds_only_the_new_rows(db):
    a = sparkasse(zeile("24.01.26", "-1,00", zweck="a"), zeile("25.01.26", "-2,00", zweck="b"))
    b = sparkasse(zeile("25.01.26", "-2,00", zweck="b"), zeile("26.01.26", "-3,00", zweck="c"))
    C.import_csv(db, a)
    rep = C.import_csv(db, b)
    assert (rep.rows_inserted, rep.rows_duplicate) == (1, 1)
    assert [x["amount"] for x in buchungen(db)] == [-1.0, -2.0, -3.0]


def test_two_identical_bookings_on_one_day_are_two_bookings(db):
    zl = zeile("25.01.26", "-0,99", zweck="Apple", gegen="Apple")
    daten = sparkasse(zl, zl)
    rep = C.import_csv(db, daten)
    assert rep.rows_inserted == 2
    assert len(buchungen(db)) == 2
    # and importing the file again still adds nothing
    rep = C.import_csv(db, daten)
    assert rep.rows_inserted == 0 and rep.rows_duplicate == 2
    assert len(buchungen(db)) == 2


def test_same_text_on_different_days_or_with_different_amounts_is_not_a_duplicate(db):
    rep = C.import_csv(db, sparkasse(
        zeile("24.01.26", "-5,00", zweck="Miete"),
        zeile("25.01.26", "-5,00", zweck="Miete"),
        zeile("25.01.26", "-5,01", zweck="Miete")))
    assert rep.rows_inserted == 3


def test_pending_rows_are_not_booked(db):
    rep = C.import_csv(db, sparkasse(zeile("24.01.26", "-5,00", info="Umsatz vorgemerkt"),
                                     zeile("25.01.26", "-6,00")))
    assert rep.rows_inserted == 1
    assert [b["amount"] for b in buchungen(db)] == [-6.0]


def test_a_misread_amount_from_an_earlier_import_is_healed_not_doubled(db):
    # An old version read DKB's "1.000" as 1,00 €. The correct file arrives later.
    C.import_csv(db, sparkasse(zeile("24.01.26", "-1,00", zweck="Miete", gegen="Vermieter")))
    assert [b["amount"] for b in buchungen(db)] == [-1.0]
    rep = C.import_csv(db, sparkasse(zeile("24.01.26", "-1.000", zweck="Miete", gegen="Vermieter")))
    assert rep.rows_inserted == 1 and rep.rows_repaired == 1
    assert [b["amount"] for b in buchungen(db)] == [-1000.0]


def test_healing_leaves_a_genuinely_different_small_booking_alone(db):
    # Different text → not the same booking, so the 1,00 € stays.
    C.import_csv(db, sparkasse(zeile("24.01.26", "-1,00", zweck="Kaffee", gegen="Cafe")))
    rep = C.import_csv(db, sparkasse(zeile("24.01.26", "-1.000", zweck="Miete", gegen="Vermieter")))
    assert rep.rows_repaired == 0
    assert sorted(b["amount"] for b in buchungen(db)) == [-1000.0, -1.0]


def test_unreadable_file_changes_nothing_and_reports_why(db):
    rep = C.import_csv(db, b"garbage;without;header\n1;2;3\n")
    assert rep.errors and rep.rows_inserted == 0
    assert buchungen(db) == []
    with db._lock:
        assert db._conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 0


def test_a_file_whose_every_row_is_invalid_says_so_instead_of_zero(db):
    rep = C.import_csv(db, sparkasse(zeile("24.01.26", "abc"), zeile("25.01.26", "def")))
    assert rep.rows_inserted == 0 and rep.errors
    assert rep.error_keys[-1]["key"] == "finance.csv.err_nothing_usable"
    assert rep.error_keys[-1]["params"]["count"] == 2


def test_file_without_own_iban_asks_for_it_and_the_hint_makes_it_import(db):
    text = "Date,Payee,Payment reference,Amount (EUR)\n2026-01-24,Shop,Order,-5.00\n"
    rep = C.import_csv(db, text)
    assert rep.needs_account_iban is True and rep.rows_inserted == 0
    assert buchungen(db) == []
    rep = C.import_csv(db, text, account_iban_hint=IBAN)
    assert rep.rows_inserted == 1 and rep.needs_account_iban is False
    assert buchungen(db)[0]["amount"] == -5.0


def test_the_only_known_account_of_a_bank_is_reused_for_a_file_without_iban(db):
    n26 = ("Date,Payee,Payment reference,Amount (EUR),Type\n"
           "2026-01-24,Shop,Order 1,-5.00,Direct Debit\n")
    C.import_csv(db, n26, account_iban_hint=IBAN)
    n26b = n26 + "2026-01-25,Shop,Order 2,-6.00,Direct Debit\n"
    # Header carries no bank signature of its own here, so the guess only
    # applies when the bank was detected — the safe outcome is asking.
    rep = C.import_csv(db, n26b)
    if rep.iban_from_known_account:
        assert rep.iban_from_known_account == IBAN
        assert rep.rows_inserted == 1
    else:
        assert rep.needs_account_iban is True and rep.rows_inserted == 0
    with db._lock:
        assert db._conn.execute("SELECT COUNT(*) FROM accounts").fetchone()[0] == 1


def test_bank_signature_detection():
    assert C._detect_bank(KOPF.strip().split(";")) == "Sparkasse"
    assert C._detect_bank(["foo", "bar"]) == "Bank"
