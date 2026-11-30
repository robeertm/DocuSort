"""Soft-delete helpers.

`delete` moves the file into a `_Trash/` tree that mirrors the category
layout. `restore` moves it back. `purge` removes the file from disk and
the row from the DB. All three keep the physical layout in sync with the
DB so the user can drop a backup on rclone at any time without weird state.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

from .config import AppSettings
from .db import Database
from .i18n import uebersetze_jetzt as _u


logger = logging.getLogger("docusort.trash")

TRASH_DIR = "_Trash"


def _trash_root(settings: AppSettings) -> Path:
    return settings.paths.library / TRASH_DIR


def _restore_target(settings: AppSettings, trash_path: Path) -> Path:
    """Map a path inside _Trash back to its original library location by
    dropping the '_Trash/' prefix."""
    rel = trash_path.relative_to(_trash_root(settings))
    return settings.paths.library / rel


def _uniquify(target: Path) -> Path:
    if not target.exists():
        return target
    stem, suffix, parent = target.stem, target.suffix, target.parent
    i = 2
    while True:
        cand = parent / f"{stem}-{i}{suffix}"
        if not cand.exists():
            return cand
        i += 1


def delete_document(doc_id: int, settings: AppSettings, db: Database) -> dict:
    doc = db.get(doc_id)
    if not doc:
        raise ValueError(_u("err.doc_missing", doc_id=doc_id))
    if doc.get("deleted_at"):
        raise ValueError(_u("err.already_in_trash"))

    source_str = doc.get("library_path") or ""
    source = Path(source_str) if source_str else None

    # If the underlying file is gone (e.g. an aborted classifier never
    # actually moved the upload, or the user deleted it on disk), still
    # let the user clean up the DB row. Without this branch the doc
    # would stay in the review queue forever — exactly the "wie bekomme
    # ich das weg?" case.
    if source is None or not source.exists():
        db.mark_deleted(doc_id, source_str)
        logger.info("Trashed doc %d (file already missing): %s", doc_id, source_str)
        return {"doc_id": doc_id, "trash_path": source_str,
                "file_missing": True}

    # 🔴 A DUPLICATE NOTE SHARES ITS FILE WITH THE ORIGINAL. `main.py` records
    # a second upload of the same bytes as a `duplicate` row that carries the
    # original's library_path. Trashing that note moved the ONE file into
    # _Trash/ and left the original pointing at nothing; the "keep the first,
    # trash the rest" button did exactly that to every kept document.
    # While another live row still needs the file, only this row is flagged —
    # the file stays where it is, like in the "file already missing" case.
    if any(not r["deleted_at"] for r in db.rows_sharing_path(doc_id, source_str)):
        db.mark_deleted(doc_id, source_str)
        logger.info("Trashed doc %d (file shared with another document, left in place): %s",
                    doc_id, source_str)
        return {"doc_id": doc_id, "trash_path": source_str, "file_shared": True}

    # Preserve the original sub-path (YYYY/Category/filename) under _Trash/
    library_root = settings.paths.library
    try:
        rel = source.relative_to(library_root)
    except ValueError:
        # File lives outside the library root (e.g. /review/...); flatten
        # under _Trash/ instead of crashing on the relative_to call.
        rel = Path(source.name)
    target = _uniquify(_trash_root(settings) / rel)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(source), str(target))

    db.mark_deleted(doc_id, str(target))
    # Rows trashed earlier while this file was still shared follow it now.
    db.repoint_deleted_rows(source_str, str(target))
    logger.info("Trashed doc %d: %s -> %s", doc_id, source, target)
    return {"doc_id": doc_id, "trash_path": str(target)}


def restore_document(doc_id: int, settings: AppSettings, db: Database) -> dict:
    doc = db.get(doc_id)
    if not doc:
        raise ValueError(_u("err.doc_missing", doc_id=doc_id))
    if not doc.get("deleted_at"):
        raise ValueError(_u("err.not_in_trash"))

    source = Path(doc["library_path"])

    # 🔴 RESTORE HAS TO MIRROR DELETE, BRANCH FOR BRANCH (04.10.2026)
    #
    # delete_document has a branch for "the file was already gone": it flags
    # the row and leaves library_path on the ORIGINAL location, moving
    # nothing. Restore had no matching branch — it demanded a file under
    # _Trash/ and raised otherwise. So a document that went into the trash
    # through that branch could never come out again: the button in the UI
    # answered with an error, every time, for good. Six of Robert's rows sat
    # behind that one-way door.
    #
    # Undoing a delete means putting the row back exactly as it stood, which
    # for those rows is: clear deleted_at, leave the path alone.
    try:
        im_papierkorb = source.is_relative_to(_trash_root(settings))
    except (ValueError, OSError):
        im_papierkorb = False

    if not im_papierkorb:
        db.mark_restored(doc_id, str(source))
        logger.info("Restored doc %d (file was already missing when trashed): %s",
                    doc_id, source)
        return {"doc_id": doc_id, "library_path": str(source),
                "file_missing": not source.exists()}

    if not source.exists():
        # The row names a trash path, but the file is not there — somebody
        # removed it outside the app. The row still belongs back in the
        # library; say so instead of refusing to undo.
        ziel = _restore_target(settings, source)
        db.mark_restored(doc_id, str(ziel))
        # A row that shared the file may already have carried it back.
        gefehlt = not ziel.exists()
        logger.warning("Restored doc %d but the file is gone from the trash: %s",
                       doc_id, source)
        return {"doc_id": doc_id, "library_path": str(ziel), "file_missing": gefehlt}

    target = _uniquify(_restore_target(settings, source))
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(source), str(target))

    db.mark_restored(doc_id, str(target))
    logger.info("Restored doc %d: %s -> %s", doc_id, source, target)
    return {"doc_id": doc_id, "library_path": str(target), "file_missing": False}


def purge_document(doc_id: int, settings: AppSettings, db: Database) -> dict:
    doc = db.get(doc_id)
    if not doc:
        raise ValueError(_u("err.doc_missing", doc_id=doc_id))
    source = Path(doc["library_path"])
    # The file goes with its LAST row only (see delete_document).
    if source.exists() and not db.rows_sharing_path(doc_id, doc["library_path"]):
        source.unlink()
    # Also clean up the processed-copy if it was set.
    proc = doc.get("processed_path")
    if proc:
        p = Path(proc)
        if p.exists():
            try:
                p.unlink()
            except Exception:
                pass
    db.purge(doc_id)
    logger.info("Purged doc %d (%s)", doc_id, source)
    return {"doc_id": doc_id, "purged": True}


def empty_trash(settings: AppSettings, db: Database) -> dict:
    """Permanent-delete everything currently in trash."""
    docs = db.list_documents(trash=True, limit=100000)
    count = 0
    for d in docs:
        try:
            purge_document(d["id"], settings, db)
            count += 1
        except Exception as exc:
            logger.warning("purge failed for %d: %s", d["id"], exc)
    return {"purged": count}
