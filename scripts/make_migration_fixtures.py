#!/usr/bin/env python3
"""Regenerate the old-version database fixtures used by tests/test_db_migration.py.

Each fixture is a small, fully synthetic library database written by the code
of an older release tag (taken from git), so it carries exactly that
release's schema. No real documents are involved.

Usage: python3 scripts/make_migration_fixtures.py [tag ...]
Default tags: v1.7.2 v1.8.0 v1.9.0
"""
from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "tests" / "fixtures" / "db"
TAGS = ["v1.7.2", "v1.8.0", "v1.9.0"]

SEED = r'''
import json, sqlite3, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd()))
from docusort.db import Database, DocumentRecord

path = Path(sys.argv[1])
db = Database(path)
SENDERS = ["Stadtwerke Beispielstadt", "Muster Versicherung", "Beispiel Bank"]
TAGS = [["strom", "abschlag"], ["police"], []]
for i in range(9):
    s = SENDERS[i % 3]
    db.insert_document(DocumentRecord(
        filename=f"2026-0{i % 9 + 1}-01_{i}.pdf", original_name=f"scan_{i}.pdf",
        category=["Rechnungen", "Versicherung", "Bank"][i % 3], doc_date=f"2026-0{i % 9 + 1}-01",
        sender=s, subject=f"Beleg {i} Zaehlerstand", confidence=0.9, reasoning="fixture",
        library_path=f"/data/library/fx/{i}.pdf", processed_path="", file_size=10,
        page_count=1, ocr_used=False, model="fixture", input_tokens=1, output_tokens=1,
        cost_usd=0.0, status="filed", content_hash=f"h{i}",
        extracted_text=f"Text zu Beleg {i} Zaehlerstand Rahmenvertrag{i} {s}",
        tags=json.dumps(TAGS[i % 3])))
db.doc_rule_upsert(category="Rechnungen", match_value="rahmenvertrag", sender="Stadtwerke Beispielstadt")
db.doc_rule_upsert(category="Versicherung", match_value="police-nr", sender="Muster Versicherung")
db._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
db._conn.execute("PRAGMA journal_mode=DELETE")
db._conn.close()
'''


def main(tags: list[str]) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    for tag in tags:
        with tempfile.TemporaryDirectory() as tmp:
            tar = subprocess.run(["git", "-C", str(ROOT), "archive", tag, "docusort", "config"],
                                 check=True, capture_output=True).stdout
            subprocess.run(["tar", "-x", "-C", tmp], input=tar, check=True)
            target = OUT / f"docusort_{tag.lstrip('v').replace('.', '_')}.db"
            target.unlink(missing_ok=True)
            subprocess.run([sys.executable, "-c", SEED, str(target)], check=True, cwd=tmp)
        print("wrote", target.relative_to(ROOT))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:] or TAGS))
