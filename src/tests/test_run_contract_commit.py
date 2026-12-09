"""Provenance records the flux-fiction commit for git checkouts and git-archive snapshots."""
import subprocess
from pathlib import Path

from flux_fiction.cli.run_contract import _git_commit

SHA = "15077749ce7526f2c7f8c4ed8bd4db80511482d4"


def test_snapshot_commit_file_in_parent(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    (tmp_path / "COMMIT").write_text(SHA + "\n")
    got = _git_commit(src)
    assert got["commit"] == SHA and got["dirty"] is False
    assert got["commit_source"] == str(tmp_path / "COMMIT")


def test_snapshot_commit_file_in_root(tmp_path):
    (tmp_path / "COMMIT").write_text(SHA)
    assert _git_commit(tmp_path)["commit"] == SHA


def test_no_git_no_commit_file(tmp_path):
    src = tmp_path / "a" / "src"
    src.mkdir(parents=True)
    assert _git_commit(src) == {"commit": None, "dirty": None, "commit_source": None}


def test_git_checkout(tmp_path):
    run = lambda *a: subprocess.run(["git", "-C", str(tmp_path), *a], check=True, capture_output=True)
    run("init", "-q")
    (tmp_path / "f").write_text("x")
    run("add", "f")
    run("-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "c")
    got = _git_commit(tmp_path)
    assert len(got["commit"]) == 40 and got["dirty"] is False and got["commit_source"] == "git"
