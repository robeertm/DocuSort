"""Tests for the salary period ("Gehaltsmonat") and the free time windows.

Money and dates, pure Python on plain dicts: what has to hold is that every
euro lands in exactly one period (or is deliberately left out), that
transfers, savings and special expenses are kept apart, and that the
windows are really as long as the one before them.

Run with `python3 -m pytest tests/test_finance_periods.py`.
"""
from __future__ import annotations

from datetime import date

import pytest

from docusort.finance import periods as P


def tx(datum: str, betrag: float, **extra) -> dict:
    return {"booking_date": datum, "amount": betrag, "counterparty": "", "purpose": "", **extra}


def gehalt(datum: str, betrag: float = 2500.0, **extra) -> dict:
    return tx(datum, betrag, counterparty="ACME GMBH", purpose="Gehalt", **extra)


# ---- is_salary ------------------------------------------------------------

def test_is_salary_needs_the_minimum_amount():
    assert P.is_salary(gehalt("2026-01-24", 400.0), "ACME")
    assert not P.is_salary(gehalt("2026-01-24", 399.99), "ACME")


def test_is_salary_match_wins_over_the_category_tag_and_ignores_case():
    assert P.is_salary(tx("2026-01-24", 1000, counterparty="Acme GmbH"), "acme")
    # an explicit match exists: a 'gehalt' tag from somebody else is not the salary
    assert not P.is_salary(tx("2026-01-24", 1000, counterparty="Other", category="gehalt"), "ACME")


def test_is_salary_falls_back_to_the_importer_tag_without_a_match():
    assert P.is_salary(tx("2026-01-24", 1000, category="gehalt"), "")
    assert P.is_salary(tx("2026-01-24", 1000, tx_type="gehalt"), "")
    assert not P.is_salary(tx("2026-01-24", 1000, category="lebensmittel"), "")


def test_is_salary_survives_garbage_amounts_and_outflows():
    assert not P.is_salary({"amount": "abc"}, "")
    assert not P.is_salary({"amount": None, "category": "gehalt"}, "")
    assert not P.is_salary(tx("2026-01-24", -2500, counterparty="ACME"), "ACME")


# ---- boundaries -----------------------------------------------------------

def test_boundaries_are_the_salary_days_and_collapse_nearby_anchors():
    txs = [gehalt("2026-01-26"), gehalt("2026-02-24"), gehalt("2026-03-25"),
           tx("2026-03-30", -10)]
    b = P.compute_boundaries(txs, salary_match="ACME", anchor_day=23)
    assert b == [date(2026, 1, 26), date(2026, 2, 24), date(2026, 3, 25)]


def test_a_month_without_salary_gets_an_anchor_boundary():
    txs = [gehalt("2026-01-24"), tx("2026-02-10", -5), gehalt("2026-03-24")]
    b = P.compute_boundaries(txs, salary_match="ACME", anchor_day=23)
    # January: salary. February: no salary -> anchor day 23. March: salary.
    assert b == [date(2026, 1, 24), date(2026, 2, 23), date(2026, 3, 24)]


def test_the_largest_salary_of_a_month_is_the_boundary_not_a_bonus():
    txs = [gehalt("2026-01-10", 800.0), gehalt("2026-01-25", 2500.0)]
    assert P._salary_starts(txs, "ACME") == [date(2026, 1, 25)]


def test_equal_salary_amounts_in_one_month_take_the_earlier_day():
    txs = [gehalt("2026-01-25", 2500.0), gehalt("2026-01-12", 2500.0)]
    assert P._salary_starts(txs, "ACME") == [date(2026, 1, 12)]


def test_a_salary_on_a_savings_account_is_not_a_boundary():
    assert P._salary_starts([gehalt("2026-01-25", is_savings=1)], "ACME") == []


def test_no_dates_no_boundaries_and_no_periods():
    assert P.compute_boundaries([], salary_match="", anchor_day=23) == []
    assert P.build_periods([]) == []
    assert P.build_periods([{"booking_date": "kaputt", "amount": 5}]) == []


def test_clamp_day_handles_short_months_and_leap_years():
    assert P._clamp_day(2026, 2, 31) == date(2026, 2, 28)
    assert P._clamp_day(2028, 2, 31) == date(2028, 2, 29)
    assert P._clamp_day(2026, 4, 31) == date(2026, 4, 30)
    assert P._clamp_day(2026, 1, 0) == date(2026, 1, 1)


# ---- build_periods: where every euro goes ---------------------------------

def _zwei_perioden():
    return [
        gehalt("2026-01-24", 2500.0),
        tx("2026-01-30", -100.10, category="lebensmittel"),
        tx("2026-02-20", -50.05, category="lebensmittel"),
        gehalt("2026-02-24", 2600.0),
        tx("2026-03-01", -200.0, category="freizeit"),
    ]


def test_each_booking_lands_in_exactly_one_period_and_the_edges_are_inclusive():
    ps = P.build_periods(_zwei_perioden(), salary_match="ACME", today="2026-03-05")
    assert [(p["start"], p["end"]) for p in ps] == [
        ("2026-01-24", "2026-02-23"), ("2026-02-24", "2026-03-05")]
    assert sum(p["tx_count"] for p in ps) == 5
    erste, zweite = ps
    assert erste["income"] == 2500.0 and erste["expense"] == 150.15
    assert zweite["income"] == 2600.0 and zweite["expense"] == 200.0
    assert erste["is_current"] is False and zweite["is_current"] is True
    # the salary day itself belongs to the NEW period
    assert zweite["salary"] == 2600.0 and erste["salary"] == 2500.0


def test_net_remaining_and_budget_follow_income_unless_a_fixed_budget_is_set():
    ps = P.build_periods(_zwei_perioden(), salary_match="ACME", today="2026-03-05")
    assert ps[0]["net"] == 2349.85
    assert ps[0]["budget"] == 2500.0 and ps[0]["remaining"] == 2349.85
    fest = P.build_periods(_zwei_perioden(), salary_match="ACME", today="2026-03-05",
                           monthly_budget=1000.0)
    assert fest[0]["budget"] == 1000.0 and fest[0]["remaining"] == 849.85
    # a negative budget is not a budget
    neg = P.build_periods(_zwei_perioden(), salary_match="ACME", today="2026-03-05",
                          monthly_budget=-5.0)
    assert neg[0]["budget"] == 2500.0


def test_transfers_between_own_accounts_are_not_cashflow():
    ps = P.build_periods([gehalt("2026-01-24"),
                          tx("2026-01-25", -500, category="uebertrag"),
                          tx("2026-01-26", 300, category="uebertrag")],
                         salary_match="ACME", today="2026-01-31")
    assert ps[0]["income"] == 2500.0 and ps[0]["expense"] == 0.0
    assert ps[0]["tx_count"] == 3, "a transfer is still a booking of the period"


def test_savings_accounts_count_as_saved_and_never_as_income_or_expense():
    ps = P.build_periods([gehalt("2026-01-24"),
                          tx("2026-01-25", 300.0, is_savings=1),
                          tx("2026-01-27", -50.0, is_savings=1)],
                         salary_match="ACME", today="2026-01-31")
    assert ps[0]["saved"] == 250.0
    assert ps[0]["income"] == 2500.0 and ps[0]["expense"] == 0.0


def test_saving_categories_move_money_to_saved_with_the_sign_flipped():
    ps = P.build_periods([gehalt("2026-01-24"),
                          tx("2026-01-25", -200.0, category="fondssparen"),
                          tx("2026-01-26", 50.0, category="fondssparen")],
                         salary_match="ACME", today="2026-01-31",
                         saving_cats=["fondssparen"])
    assert ps[0]["saved"] == 150.0, "a payout comes back as a negative saving"
    assert ps[0]["expense"] == 0.0 and ps[0]["income"] == 2500.0


def test_special_expenses_are_shown_apart_not_swallowed_nor_counted_as_spent():
    ps = P.build_periods([gehalt("2026-01-24"),
                          tx("2026-01-25", -8000.0, category="dach", besonders=1),
                          tx("2026-01-26", -300.0, category="reparatur"),
                          tx("2026-01-27", -20.0, category="lebensmittel")],
                         salary_match="ACME", today="2026-01-31",
                         sonder_cats=["reparatur"])
    assert ps[0]["special"] == 8300.0
    assert ps[0]["expense"] == 20.0


def test_refunds_count_as_income_but_only_the_salary_sets_salary():
    ps = P.build_periods([gehalt("2026-01-24", 2500.0),
                          tx("2026-01-28", 49.99, category="lebensmittel")],
                         salary_match="ACME", today="2026-01-31")
    assert ps[0]["income"] == 2549.99 and ps[0]["salary"] == 2500.0


def test_amounts_are_rounded_to_cents():
    ps = P.build_periods([gehalt("2026-01-24", 2500.0)] +
                         [tx("2026-01-25", -0.1, category="x") for _ in range(3)],
                         salary_match="ACME", today="2026-01-31")
    assert ps[0]["expense"] == 0.3, ps[0]["expense"]
    assert ps[0]["net"] == 2499.7


def test_a_booking_before_the_first_salary_is_not_dropped():
    ps = P.build_periods([tx("2026-01-03", -40.0, category="x"), gehalt("2026-01-24")],
                         salary_match="ACME", today="2026-01-31")
    assert ps[0]["start"] == "2026-01-03"
    assert sum(p["expense"] for p in ps) == 40.0
    assert sum(p["tx_count"] for p in ps) == 2


def test_the_open_period_never_ends_before_it_starts():
    # Only the anchor lies in the future relative to the data and `today`.
    ps = P.build_periods([tx("2026-01-05", -5.0, category="x")],
                         salary_match="", anchor_day=23, today="2026-01-10")
    assert len(ps) == 1
    assert ps[0]["start"] <= ps[0]["end"]
    assert ps[0]["is_current"] is True


def test_current_period_day_counters():
    ps = P.build_periods(_zwei_perioden(), salary_match="ACME", today="2026-03-05")
    alt, jetzt = ps
    assert alt["days_total"] == 31 and alt["days_elapsed"] == 31 and alt["days_left"] == 0
    assert alt["due_date"] == ""
    assert jetzt["days_total"] == 10             # 24.02. .. 05.03. (2026 is no leap year)
    assert jetzt["days_elapsed"] == 9
    assert jetzt["due_date"] == "2026-03-26" and jetzt["days_left"] == 21


def test_days_left_is_never_negative_after_the_due_date():
    ps = P.build_periods([gehalt("2026-01-24"), tx("2026-03-20", -1.0, category="x")],
                         salary_match="ACME", today="2026-03-20")
    assert ps[-1]["days_left"] >= 0 and ps[-1]["days_elapsed"] >= 0


def test_private_helper_keys_do_not_leak_into_the_result():
    for p in P.build_periods(_zwei_perioden(), salary_match="ACME", today="2026-03-05"):
        assert not [k for k in p if k.startswith("_")]


def test_bad_rows_are_skipped_without_crashing_and_without_losing_the_good_ones():
    txs = _zwei_perioden() + [
        {"booking_date": "", "amount": 5},
        {"booking_date": "2026-02-25", "amount": "kaputt"},
        {"booking_date": "2026-02-25", "amount": None},
    ]
    ps = P.build_periods(txs, salary_match="ACME", today="2026-03-05")
    assert ps[1]["income"] == 2600.0 and ps[1]["expense"] == 200.0
    assert ps[1]["tx_count"] == 4, "the two rows with a date count as bookings"


# ---- window_series --------------------------------------------------------

def test_add_months_clamps_to_the_last_valid_day():
    assert P._add_months(date(2026, 1, 31), 1) == date(2026, 2, 28)
    assert P._add_months(date(2028, 1, 31), 1) == date(2028, 2, 29)
    assert P._add_months(date(2026, 3, 31), -1) == date(2026, 2, 28)
    assert P._add_months(date(2026, 12, 15), 1) == date(2027, 1, 15)
    assert P._add_months(date(2026, 1, 15), -1) == date(2025, 12, 15)


def test_month_end():
    assert P._month_end(date(2026, 2, 10)) == date(2026, 2, 28)
    assert P._month_end(date(2028, 2, 10)) == date(2028, 2, 29)
    assert P._month_end(date(2026, 12, 3)) == date(2026, 12, 31)


def test_window_months_are_whole_calendar_months_ending_with_the_current_one():
    w = P.window_series("months", months=3, today="2026-05-17", count=3)
    assert [(x["start"], x["end"]) for x in w] == [
        ("2026-03-01", "2026-05-31"),
        ("2025-12-01", "2026-02-28"),
        ("2025-09-01", "2025-11-30"),
    ]
    assert [x["is_current"] for x in w] == [True, False, False]
    assert w[0]["key"] == w[0]["start"]


def test_window_months_windows_touch_without_gap_or_overlap():
    w = P.window_series("months", months=12, today="2026-11-30", count=4)
    for neu, alt in zip(w, w[1:]):
        assert date.fromisoformat(alt["end"]).toordinal() + 1 == date.fromisoformat(neu["start"]).toordinal()


def test_window_year_is_a_calendar_year_and_the_previous_one_follows():
    w = P.window_series("year", year=2028, today="2028-06-01", count=2)
    assert [(x["start"], x["end"]) for x in w] == [
        ("2028-01-01", "2028-12-31"), ("2027-01-01", "2027-12-31")]
    assert w[0]["is_current"] is True and w[1]["is_current"] is False


def test_window_year_defaults_to_the_current_year():
    w = P.window_series("year", today="2026-06-01", count=1)
    assert w[0]["start"] == "2026-01-01"


def test_window_range_previous_windows_have_the_same_number_of_days():
    w = P.window_series("range", start="2026-03-01", end="2026-03-10", today="2026-03-05", count=3)
    assert [(x["start"], x["end"]) for x in w] == [
        ("2026-03-01", "2026-03-10"),
        ("2026-02-19", "2026-02-28"),
        ("2026-02-09", "2026-02-18"),
    ]
    lengths = {(date.fromisoformat(x["end"]) - date.fromisoformat(x["start"])).days for x in w}
    assert lengths == {9}
    assert w[0]["is_current"] is True


def test_window_range_swaps_a_reversed_range_and_rejects_garbage():
    w = P.window_series("range", start="2026-03-10", end="2026-03-01", today="2026-03-05", count=1)
    assert (w[0]["start"], w[0]["end"]) == ("2026-03-01", "2026-03-10")
    assert P.window_series("range", start="", end="2026-03-01", today="2026-03-05") == []
    assert P.window_series("range", start="x", end="y", today="2026-03-05") == []


def test_window_months_clamps_a_nonsense_length_to_one_month():
    w = P.window_series("months", months=-4, today="2026-05-17", count=2)
    assert (w[0]["start"], w[0]["end"]) == ("2026-05-01", "2026-05-31")
    assert (w[1]["start"], w[1]["end"]) == ("2026-04-01", "2026-04-30")


@pytest.mark.parametrize("kind", ["months", "year", "range"])
def test_every_window_has_the_keys_the_pages_read(kind):
    w = P.window_series(kind, start="2026-01-01", end="2026-01-31", today="2026-02-01", count=2)
    for x in w:
        assert set(x) == {"key", "start", "end", "is_current", "due_date"}
        assert x["start"] <= x["end"]
