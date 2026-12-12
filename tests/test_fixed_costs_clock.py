"""The fixed-cost calculator must honour a day handed in by its caller.

`budget.lage(heute=...)` takes a fixed day so that a report (and its tests) never
depends on the wall clock; the fixed-cost lookup underneath used to read the
real date regardless, so a plan computed "as of" a past day lost its contracts
once the real clock had moved far enough on.

Run with `python3 -m pytest tests/test_fixed_costs_clock.py`.
"""
from __future__ import annotations

from datetime import date

from docusort.db import Database
from docusort.finance import budget


def _rent_db(tmp_path) -> Database:
    db = Database(tmp_path / "docusort.db")
    with db._lock:
        c = db._conn
        c.execute(
            "INSERT INTO documents (filename, original_name, library_path, category, sender, subject, "
            " doc_date, status, confidence, created_at) VALUES ('a.csv','a.csv','','_csv_container','Bank',"
            "'Auszug','2025-01-01','filed',1.0,'2025-01-01T00:00:00')")
        doc = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO accounts (bank_name, iban, iban_last4, is_savings, created_at) "
                  "VALUES ('Probe','DE00','0001',0,'2025-01-01T00:00:00')")
        acc = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        c.execute("INSERT INTO statements (doc_id, account_id, period_start, period_end, created_at) "
                  "VALUES (?,?,'2024-01-01','2026-12-31','2025-01-01T00:00:00')", (doc, acc))
        st = c.execute("SELECT last_insert_rowid()").fetchone()[0]
        months = [f"2025-{m:02d}" for m in range(10, 13)] + [f"2026-{m:02d}" for m in range(1, 10)]
        for i, m in enumerate(months, 1):
            d = m + "-03"
            c.execute(
                "INSERT INTO transactions (statement_id, account_id, booking_date, value_date, amount, "
                " currency, counterparty, counterparty_iban, purpose, tx_type, category, category_source, "
                " tx_hash, line_no) VALUES (?,?,?,?,?, 'EUR', 'Hausverwaltung Musterstadt', '', 'Miete', "
                " 'ueberweisung', 'miete', 'keyword', ?, ?)", (st, acc, d, d, -800.0, "h%d" % i, i))
        c.commit()
    return db


def test_fixed_costs_follow_the_given_day(tmp_path):
    db = _rent_db(tmp_path)
    near = db.finance_fixed_costs(months_back=12, today=date(2026, 10, 1))
    assert any(p.get("category") == "miete" for p in near["items"])
    far = db.finance_fixed_costs(months_back=12, today=date(2029, 1, 1))
    assert not any(p.get("category") == "miete" for p in far["items"])


def test_budget_lage_is_independent_of_the_wall_clock(tmp_path, monkeypatch):
    db = _rent_db(tmp_path)
    lg = budget.lage(db, monate=12, heute=date(2026, 10, 1))
    miete = next(t for t in lg["toepfe"] if t["kategorie"] == "miete")
    assert miete["art"] == "gebunden" and miete["boden"] > 700
