"""The in-app updater proves: pre-check, backup, rollback, data preserved.

Uses a dummy install tree and a dummy release tarball; no network.
"""
import hashlib
import io
import tarfile
from pathlib import Path

import pytest

from docusort import updater


def _tree_hash(root: Path, names):
    h = {}
    for n in names:
        for f in sorted((root / n).rglob("*")) if (root / n).is_dir() else [root / n]:
            if f.is_file():
                h[str(f.relative_to(root))] = hashlib.sha256(f.read_bytes()).hexdigest()
    return h


def _make_live(root: Path):
    (root / "docusort").mkdir(parents=True)
    (root / "docusort" / "__init__.py").write_text('__version__ = "1.0.0"\n')
    (root / "docusort" / "main.py").write_text("OLD = 1\n")
    (root / "requirements.txt").write_text("old\n")
    (root / ".env").write_text("SECRET=1\n")
    (root / "config").mkdir()
    (root / "config" / "config.yaml").write_text("language: de\n")
    (root / "logs").mkdir()
    (root / "logs" / "a.log").write_text("log\n")
    data = root / "docusort-data" / "library"
    data.mkdir(parents=True)
    (data / "docusort.db").write_bytes(b"SQLite format 3\0" + b"x" * 500)
    (data / "rechnung.pdf").write_bytes(b"%PDF-1.4 doc")


def _tarball(path: Path, version: str, with_main=True):
    with tarfile.open(path, "w:gz") as tf:
        def add(name, data):
            i = tarfile.TarInfo(f"DocuSort-{version}/{name}")
            i.size = len(data)
            tf.addfile(i, io.BytesIO(data))
        add("docusort/__init__.py", f'__version__ = "{version}"\n'.encode())
        if with_main:
            add("docusort/main.py", b"NEW = 2\n")
        add("requirements.txt", b"new\n")
        add("config/config.yaml", b"language: en\n")   # must NOT overwrite
        add(".env", b"SECRET=overwritten\n")           # must NOT overwrite


@pytest.fixture
def setup(tmp_path, monkeypatch):
    live = tmp_path / "live"
    _make_live(live)
    tb = tmp_path / "release.tar.gz"
    monkeypatch.setattr(updater, "project_root", lambda: live)
    monkeypatch.setattr(updater, "in_container", lambda: False)
    monkeypatch.setattr(updater, "__version__", "1.0.0")
    monkeypatch.setattr(updater, "_pip_sync", lambda root: "ok")
    monkeypatch.setattr(updater, "_download_tarball",
                        lambda tag, dst: dst.write_bytes(tb.read_bytes()))
    return live, tb


PROTECTED = [".env", "config", "logs", "docusort-data"]


def test_update_keeps_data_and_backs_up_old_code(setup):
    live, tb = setup
    _tarball(tb, "2.0.0")
    before = _tree_hash(live, PROTECTED)
    res = updater.install_latest(tag="v2.0.0")
    assert res["updated"] is True
    assert "NEW" in (live / "docusort" / "main.py").read_text()
    assert _tree_hash(live, PROTECTED) == before          # DB, documents, settings
    bak = Path(res["backup"])
    assert "OLD" in (bak / "docusort" / "main.py").read_text()
    assert (bak / "config" / "config.yaml").read_text() == "language: de\n"


def test_precheck_rejects_wrong_version_and_changes_nothing(setup):
    live, tb = setup
    _tarball(tb, "3.0.0")
    before = _tree_hash(live, ["docusort", "requirements.txt"] + PROTECTED)
    with pytest.raises(updater.UpdatePrecheckError):
        updater.install_latest(tag="v2.0.0")
    assert _tree_hash(live, ["docusort", "requirements.txt"] + PROTECTED) == before
    assert not (live / updater.BACKUP_DIR).exists()


def test_precheck_rejects_foreign_tree(setup):
    live, tb = setup
    _tarball(tb, "2.0.0", with_main=False)
    with pytest.raises(updater.UpdatePrecheckError):
        updater.install_latest(tag="v2.0.0")
    assert "OLD" in (live / "docusort" / "main.py").read_text()


def test_pip_failure_rolls_back_code_and_keeps_data(setup, monkeypatch):
    live, tb = setup
    _tarball(tb, "2.0.0")

    def bad_pip(root):
        raise RuntimeError("pip install failed")
    monkeypatch.setattr(updater, "_pip_sync", bad_pip)
    before = _tree_hash(live, ["docusort", "requirements.txt"] + PROTECTED)
    with pytest.raises(RuntimeError, match="rolled back"):
        updater.install_latest(tag="v2.0.0")
    assert _tree_hash(live, ["docusort", "requirements.txt"] + PROTECTED) == before
    assert 'version__ = "1.0.0"' in (live / "docusort" / "__init__.py").read_text()


def test_swap_failure_midway_rolls_back(setup, monkeypatch):
    live, tb = setup
    _tarball(tb, "2.0.0")
    real = updater.shutil.copy2
    calls = {"n": 0}

    def flaky(src, dst, *a, **k):
        # fail only the first write to the live file (the swap), not the rollback
        if Path(dst) == live / "requirements.txt" and not calls["n"]:
            calls["n"] += 1
            raise OSError("disk full")
        return real(src, dst, *a, **k)
    monkeypatch.setattr(updater.shutil, "copy2", flaky)
    before = _tree_hash(live, ["docusort", "requirements.txt"] + PROTECTED)
    with pytest.raises(RuntimeError, match="rolled back"):
        updater.install_latest(tag="v2.0.0")
    monkeypatch.setattr(updater.shutil, "copy2", real)
    assert calls["n"] >= 1
    assert _tree_hash(live, ["docusort", "requirements.txt"] + PROTECTED) == before


def test_container_refuses_and_changes_nothing(setup, monkeypatch):
    live, tb = setup
    monkeypatch.setattr(updater, "in_container", lambda: True)
    with pytest.raises(updater.ContainerUpdateError):
        updater.install_latest(tag="v2.0.0")
    assert not (live / updater.BACKUP_DIR).exists()
