"""Tests for the trash (soft delete / restore / purge) — the one module that
removes the user's files from disk.

Everything runs on a throw-away library with real files and a real SQLite
database. What is checked is what ends up on disk and in the row, never the
return value alone: a delete must keep the bytes, a restore must never
overwrite a file that is already there, a purge must remove exactly the one
document and nothing else.

Run with `python3 -m pytest tests/test_trash.py`.
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from docusort import trash
from docusort.config import load_config
from docusort.db import Database, DocumentRecord

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config"


def _record(library_path, **over) -> DocumentRecord:
    felder = dict(
        filename=Path(str(library_path)).name or "x.pdf",
        original_name="scan_0001.pdf",
        category="Rechnungen", doc_date="2026-10-01", sender="Stadtwerke",
        subject="Abschlag", confidence=0.9, reasoning="test",
        library_path=str(library_path), processed_path="",
        file_size=3, page_count=None, ocr_used=False, model="test",
        input_tokens=1, output_tokens=1, cost_usd=0.0, status="filed",
    )
    felder.update(over)
    return DocumentRecord(**felder)


@pytest.fixture()
def env(tmp_path):
    cfg_dir = tmp_path / "config"
    shutil.copytree(REPO_CONFIG, cfg_dir)
    settings = load_config(cfg_dir)
    for name in ("inbox", "library", "review", "processed", "logs"):
        d = tmp_path / name
        d.mkdir(exist_ok=True)
        setattr(settings.paths, name, d)
    settings.paths.db = tmp_path / "docusort.db"
    db = Database(settings.paths.db)
    return {"settings": settings, "db": db, "lib": settings.paths.library,
            "tmp": tmp_path}


def _lege(env, rel: str, inhalt: bytes = b"abc", **over) -> tuple[int, Path]:
    """Eine echte Datei in die Bibliothek legen und als Zeile eintragen."""
    pfad = env["lib"] / rel
    pfad.parent.mkdir(parents=True, exist_ok=True)
    pfad.write_bytes(inhalt)
    doc_id = env["db"].insert_document(_record(pfad, **over))
    return doc_id, pfad


# ---- delete ---------------------------------------------------------------

def test_delete_moves_file_keeps_bytes_and_mirrors_the_subpath(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf", b"PDF-INHALT-123")
    res = trash.delete_document(doc_id, env["settings"], env["db"])

    ziel = env["lib"] / "_Trash" / "2026" / "Rechnungen" / "a.pdf"
    assert res["trash_path"] == str(ziel)
    assert not pfad.exists(), "the file must leave the library"
    assert ziel.read_bytes() == b"PDF-INHALT-123", "a delete must never touch the bytes"
    row = env["db"].get(doc_id)
    assert row["deleted_at"]
    assert row["library_path"] == str(ziel)


def test_delete_does_not_overwrite_a_file_already_in_the_trash(env):
    a, _ = _lege(env, "2026/Rechnungen/a.pdf", b"ERSTE")
    trash.delete_document(a, env["settings"], env["db"])
    # Same name again, new document.
    b, _ = _lege(env, "2026/Rechnungen/a.pdf", b"ZWEITE")
    res = trash.delete_document(b, env["settings"], env["db"])

    erste = env["lib"] / "_Trash" / "2026" / "Rechnungen" / "a.pdf"
    zweite = env["lib"] / "_Trash" / "2026" / "Rechnungen" / "a-2.pdf"
    assert erste.read_bytes() == b"ERSTE", "the first trashed file was overwritten"
    assert zweite.read_bytes() == b"ZWEITE"
    assert res["trash_path"] == str(zweite)


def test_delete_twice_is_refused_and_changes_nothing(env):
    doc_id, _ = _lege(env, "2026/Rechnungen/a.pdf")
    trash.delete_document(doc_id, env["settings"], env["db"])
    vorher = env["db"].get(doc_id)
    with pytest.raises(ValueError):
        trash.delete_document(doc_id, env["settings"], env["db"])
    nachher = env["db"].get(doc_id)
    assert (vorher["deleted_at"], vorher["library_path"]) == (nachher["deleted_at"], nachher["library_path"])


def test_delete_unknown_id_raises(env):
    with pytest.raises(ValueError):
        trash.delete_document(9999, env["settings"], env["db"])


def test_delete_file_outside_the_library_is_flattened_not_lost(env):
    fremd = env["tmp"] / "review" / "scan.pdf"
    fremd.write_bytes(b"REVIEW")
    doc_id = env["db"].insert_document(_record(fremd))
    res = trash.delete_document(doc_id, env["settings"], env["db"])
    ziel = env["lib"] / "_Trash" / "scan.pdf"
    assert res["trash_path"] == str(ziel)
    assert ziel.read_bytes() == b"REVIEW"
    assert not fremd.exists()


def test_delete_with_missing_file_still_flags_the_row(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf")
    pfad.unlink()
    res = trash.delete_document(doc_id, env["settings"], env["db"])
    assert res["file_missing"] is True
    row = env["db"].get(doc_id)
    assert row["deleted_at"]
    assert row["library_path"] == str(pfad), "no file moved, so the path stays"
    assert not (env["lib"] / "_Trash").exists() or not any((env["lib"] / "_Trash").rglob("*"))


def test_delete_hides_the_row_from_the_normal_list_and_shows_it_in_trash(env):
    keep, _ = _lege(env, "2026/Rechnungen/keep.pdf")
    weg, _ = _lege(env, "2026/Rechnungen/weg.pdf")
    trash.delete_document(weg, env["settings"], env["db"])
    normal = {d["id"] for d in env["db"].list_documents(limit=100)}
    papierkorb = {d["id"] for d in env["db"].list_documents(trash=True, limit=100)}
    assert normal == {keep}
    assert papierkorb == {weg}


# ---- restore --------------------------------------------------------------

def test_restore_round_trip_returns_the_file_to_its_place(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf", b"RUNDREISE")
    trash.delete_document(doc_id, env["settings"], env["db"])
    res = trash.restore_document(doc_id, env["settings"], env["db"])

    assert res["file_missing"] is False
    assert pfad.read_bytes() == b"RUNDREISE"
    assert not (env["lib"] / "_Trash" / "2026" / "Rechnungen" / "a.pdf").exists()
    row = env["db"].get(doc_id)
    assert not row["deleted_at"]
    assert row["library_path"] == str(pfad)


def test_restore_never_overwrites_a_file_that_took_the_place(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf", b"ALT")
    trash.delete_document(doc_id, env["settings"], env["db"])
    # Meanwhile a different document was filed under the same name.
    pfad.write_bytes(b"NEU-AN-DER-STELLE")
    res = trash.restore_document(doc_id, env["settings"], env["db"])

    assert pfad.read_bytes() == b"NEU-AN-DER-STELLE", "restore overwrote a live file"
    ziel = env["lib"] / "2026" / "Rechnungen" / "a-2.pdf"
    assert ziel.read_bytes() == b"ALT"
    assert res["library_path"] == str(ziel)
    assert env["db"].get(doc_id)["library_path"] == str(ziel)


def test_restore_of_a_document_that_is_not_in_the_trash_raises(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf")
    with pytest.raises(ValueError):
        trash.restore_document(doc_id, env["settings"], env["db"])
    assert pfad.exists()


def test_restore_after_delete_of_a_missing_file_comes_out_again(env):
    """The one-way door of 04.10.2026: a row trashed without a file must be
    restorable, and must keep its original path."""
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf")
    pfad.unlink()
    trash.delete_document(doc_id, env["settings"], env["db"])
    res = trash.restore_document(doc_id, env["settings"], env["db"])
    assert res["file_missing"] is True
    row = env["db"].get(doc_id)
    assert not row["deleted_at"]
    assert row["library_path"] == str(pfad)


def test_restore_when_the_trash_file_was_removed_outside_the_app(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf")
    trash.delete_document(doc_id, env["settings"], env["db"])
    (env["lib"] / "_Trash" / "2026" / "Rechnungen" / "a.pdf").unlink()
    res = trash.restore_document(doc_id, env["settings"], env["db"])
    assert res["file_missing"] is True
    row = env["db"].get(doc_id)
    assert not row["deleted_at"]
    assert row["library_path"] == str(pfad), "the row must point back into the library"


# ---- purge / empty --------------------------------------------------------

def test_purge_removes_file_processed_copy_and_row_but_nothing_else(env):
    proc = env["tmp"] / "processed" / "a.pdf"
    proc.write_bytes(b"PROC")
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf", processed_path=str(proc))
    nachbar_id, nachbar = _lege(env, "2026/Rechnungen/b.pdf", b"NACHBAR")

    trash.purge_document(doc_id, env["settings"], env["db"])

    assert not pfad.exists()
    assert not proc.exists()
    assert env["db"].get(doc_id) is None
    assert nachbar.read_bytes() == b"NACHBAR"
    assert env["db"].get(nachbar_id) is not None


def _original_und_kopie(env, inhalt=b"GETEILT"):
    """Wie `main.py` ein zweites Hochladen derselben Datei ablegt: die Zeile
    `duplicate` zeigt auf DIESELBE Datei wie das Original."""
    orig, pfad = _lege(env, "2026/Rechnungen/a.pdf", inhalt)
    kopie = env["db"].insert_document(_record(pfad, status="duplicate"))
    return orig, kopie, pfad


def test_deleting_a_duplicate_note_leaves_the_originals_file_alone(env):
    orig, kopie, pfad = _original_und_kopie(env)
    trash.delete_document(kopie, env["settings"], env["db"])

    assert pfad.read_bytes() == b"GETEILT", "the original lost its file to a duplicate note"
    row = env["db"].get(orig)
    assert not row["deleted_at"] and row["library_path"] == str(pfad)
    assert env["db"].get(kopie)["deleted_at"]


def test_purging_a_duplicate_note_leaves_the_originals_file_alone(env):
    orig, kopie, pfad = _original_und_kopie(env)
    trash.purge_document(kopie, env["settings"], env["db"])
    assert env["db"].get(kopie) is None
    assert pfad.read_bytes() == b"GETEILT", "purging the note deleted the original's file"
    assert env["db"].get(orig)["library_path"] == str(pfad)


def test_the_file_goes_when_its_last_row_goes(env):
    """Delete the original first (file stays, a note still needs it), then
    the note: now nothing else needs the file, it moves to the trash and
    both rows can be restored from there."""
    orig, kopie, pfad = _original_und_kopie(env)
    trash.delete_document(orig, env["settings"], env["db"])
    assert pfad.exists(), "the duplicate note still points at this file"
    trash.delete_document(kopie, env["settings"], env["db"])
    assert not pfad.exists()
    ziel = env["lib"] / "_Trash" / "2026" / "Rechnungen" / "a.pdf"
    assert ziel.read_bytes() == b"GETEILT"
    assert env["db"].get(orig)["library_path"] == str(ziel)
    assert env["db"].get(kopie)["library_path"] == str(ziel)

    trash.restore_document(orig, env["settings"], env["db"])
    assert pfad.read_bytes() == b"GETEILT"
    res = trash.restore_document(kopie, env["settings"], env["db"])
    assert res["file_missing"] is False
    assert env["db"].get(kopie)["library_path"] == str(pfad)


def test_the_last_purge_removes_the_shared_file(env):
    orig, kopie, pfad = _original_und_kopie(env)
    trash.purge_document(kopie, env["settings"], env["db"])
    trash.purge_document(orig, env["settings"], env["db"])
    assert not pfad.exists()


def test_empty_trash_after_deleting_both_rows_removes_the_file_once(env):
    orig, kopie, pfad = _original_und_kopie(env)
    trash.delete_document(orig, env["settings"], env["db"])
    trash.delete_document(kopie, env["settings"], env["db"])
    assert trash.empty_trash(env["settings"], env["db"]) == {"purged": 2}
    assert not list(env["lib"].rglob("*.pdf"))


def test_purge_survives_an_already_missing_file(env):
    doc_id, pfad = _lege(env, "2026/Rechnungen/a.pdf")
    pfad.unlink()
    trash.purge_document(doc_id, env["settings"], env["db"])
    assert env["db"].get(doc_id) is None


def test_purge_unknown_id_raises(env):
    with pytest.raises(ValueError):
        trash.purge_document(4711, env["settings"], env["db"])


def test_empty_trash_purges_only_trashed_documents(env):
    leben, leben_pfad = _lege(env, "2026/Rechnungen/live.pdf", b"LEBT")
    ids = []
    for n in range(3):
        d, _ = _lege(env, f"2026/Rechnungen/t{n}.pdf", b"TOT%d" % n)
        trash.delete_document(d, env["settings"], env["db"])
        ids.append(d)

    res = trash.empty_trash(env["settings"], env["db"])

    assert res == {"purged": 3}
    for d in ids:
        assert env["db"].get(d) is None
    assert env["db"].get(leben) is not None
    assert leben_pfad.read_bytes() == b"LEBT", "emptying the trash touched a live file"
    assert not list((env["lib"] / "_Trash").rglob("*.pdf"))


def test_empty_trash_on_an_empty_trash_is_a_no_op(env):
    leben, pfad = _lege(env, "2026/Rechnungen/live.pdf")
    assert trash.empty_trash(env["settings"], env["db"]) == {"purged": 0}
    assert pfad.exists() and env["db"].get(leben) is not None


def test_uniquify_counts_up_past_taken_names(tmp_path):
    (tmp_path / "x.pdf").write_bytes(b"1")
    (tmp_path / "x-2.pdf").write_bytes(b"2")
    assert trash._uniquify(tmp_path / "x.pdf") == tmp_path / "x-3.pdf"
    assert trash._uniquify(tmp_path / "frei.pdf") == tmp_path / "frei.pdf"
