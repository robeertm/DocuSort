"""Migration probe: databases written by the last three minor releases must
open with the current code without losing anything.

The fixtures in tests/fixtures/db are synthetic libraries (9 documents, 3
senders, tags, 2 learned rules) written by the code of the release tags
v1.7.2, v1.8.0 and v1.9.0 (regenerate with scripts/make_migration_fixtures.py).

Checked per fixture: counts of documents / senders / tags, both search indexes
(word and substring) find the old documents and can be rebuilt from scratch,
learned rules survive and stay switched on, a second start changes nothing,
and the old release can still read the migrated file (backwards protection).
"""
from __future__ import annotations

import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from docusort.db import Database

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = sorted((ROOT / "tests" / "fixtures" / "db").glob("docusort_*.db"))
TAG_OF = {f.name: "v" + f.stem[len("docusort_"):].replace("_", ".") for f in FIXTURES}


def _hits(db, query):
    return len(db.list_documents(query=query, limit=100))


def test_fixtures_present():
    assert len(FIXTURES) == 3


@pytest.fixture(params=FIXTURES, ids=lambda f: f.stem)
def migrated(request, tmp_path):
    src = request.param
    dst = tmp_path / "docusort.db"
    shutil.copy(src, dst)
    before = {}
    with sqlite3.connect(dst) as c:
        before["docs"] = c.execute("select count(*) from documents").fetchone()[0]
        before["rules"] = c.execute("select count(*) from doc_rules").fetchone()[0]
    db = Database(dst)
    yield db, dst, before, src
    db._conn.close()


def test_counts_survive(migrated):
    db, _dst, before, _src = migrated
    assert before["docs"] == 9
    assert db._conn.execute("select count(*) from documents").fetchone()[0] == 9
    senders = {r[0] for r in db._conn.execute("select distinct sender from documents")}
    assert senders == {"Stadtwerke Beispielstadt", "Muster Versicherung", "Beispiel Bank"}
    tags = dict(db.all_tags())
    assert tags == {"strom": 3, "abschlag": 3, "police": 3}
    assert db._conn.execute("pragma integrity_check").fetchone()[0] == "ok"
    assert db._conn.execute("pragma foreign_key_check").fetchall() == []


def test_search_indexes_find_old_documents(migrated):
    db, *_ = migrated
    assert _hits(db, "Zaehlerstand") == 9
    # substring search (trigram index), built over the old rows on first start
    assert _hits(db, "hlersta") == 9
    assert _hits(db, "Rahmenvertrag4") == 1


def test_search_indexes_rebuildable(migrated):
    db, *_ = migrated
    for index in ("documents_fts", "documents_tri"):
        db._conn.execute(f"INSERT INTO {index}({index}) VALUES('rebuild')")
        assert db._conn.execute(
            f"INSERT INTO {index}({index}) VALUES('integrity-check')").rowcount >= 0
    assert _hits(db, "Zaehlerstand") == 9
    assert _hits(db, "hlersta") == 9


def test_learned_rules_survive_and_stay_on(migrated):
    db, _dst, before, _src = migrated
    rules = db.doc_rules_list()
    assert len(rules) == before["rules"] == 2
    assert all(int(r["enabled"]) == 1 for r in rules)
    hit = db.doc_rule_match("Ihr Rahmenvertrag mit uns")
    assert hit and hit["category"] == "Rechnungen"


def test_second_start_changes_nothing(migrated):
    db, dst, *_ = migrated

    def snapshot(conn):
        return {t: conn.execute(f"select count(*) from {t}").fetchone()[0]
                for (t,) in conn.execute(
                    "select name from sqlite_master where type='table' "
                    "and name not like '%\\_fts%' escape '\\' and name not like '%\\_tri%' escape '\\'")}

    first = snapshot(db._conn)
    schema_first = db._conn.execute("select sql from sqlite_master order by name").fetchall()
    db._conn.close()
    again = Database(dst)
    try:
        assert snapshot(again._conn) == first
        assert again._conn.execute("select sql from sqlite_master order by name").fetchall() == schema_first
    finally:
        again._conn.close()


def test_old_release_reads_migrated_file(migrated):
    """Backwards protection: after the upgrade a rollback to the release that
    wrote the file must still open it and see all documents and rules."""
    _db, dst, _before, src = migrated
    tag = TAG_OF[src.name]
    if subprocess.run(["git", "-C", str(ROOT), "rev-parse", "-q", "--verify", f"refs/tags/{tag}"],
                      capture_output=True).returncode != 0:
        pytest.skip(f"tag {tag} not available in this checkout")
    probe = dst.parent / "probe.db"
    with sqlite3.connect(dst) as s, sqlite3.connect(probe) as d:
        s.backup(d)
    with tempfile.TemporaryDirectory() as tmp:
        tar = subprocess.run(["git", "-C", str(ROOT), "archive", tag, "docusort", "config"],
                             check=True, capture_output=True).stdout
        subprocess.run(["tar", "-x", "-C", tmp], input=tar, check=True)
        code = (
            "import sys; sys.path.insert(0, '.')\n"
            "from pathlib import Path\n"
            "from docusort.db import Database\n"
            "db = Database(Path(sys.argv[1]))\n"
            "print(db._conn.execute('select count(*) from documents').fetchone()[0],"
            " len(db.doc_rules_list()), db.list_documents(query='Zaehlerstand', limit=100).__len__())\n"
        )
        out = subprocess.run([sys.executable, "-c", code, str(probe)], cwd=tmp,
                             capture_output=True, text=True)
    assert out.returncode == 0, out.stderr[-800:]
    assert out.stdout.split()[-3:] == ["9", "2", "9"]
