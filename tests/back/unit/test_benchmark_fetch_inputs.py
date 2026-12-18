import hashlib
import json
from zipfile import ZipFile

import pytest

from benchmarks import fetch_inputs


def _entry(path, data, **source):
    return {"path": path, "sha256": hashlib.sha256(data).hexdigest(), **source}


def test_fetch_reuses_a_zip_and_checks_every_staged_file(tmp_path, monkeypatch):
    url = "https://example.test/inputs.zip"
    archive = tmp_path / "source.zip"
    with ZipFile(archive, "w") as file:
        file.writestr("a", b"first")
        file.writestr("sub/b", b"second")
    manifest = tmp_path / "case.json"
    manifest.write_text(json.dumps({"format": 1, "cases": {"gueret": [
        _entry("package/a", b"first", source=url, archive_member="a"),
        _entry("package/sub/b", b"second", source=url, archive_member="sub/b"),
        _entry("inputs/raw.zip", archive.read_bytes(), source=url),
        _entry("project/marker", b"mark", source="fixture marker", inline_text="mark"),
    ]}}), encoding="utf-8")
    calls = []

    def download(source, destination):
        calls.append(source)
        return archive

    monkeypatch.setattr(fetch_inputs, "download_file", download)
    output = tmp_path / "bundle"
    fetch_inputs.fetch_inputs(manifest, "gueret", output)

    assert calls == [url]
    assert (output / "package/sub/b").read_bytes() == b"second"
    assert (output / "inputs/raw.zip").read_bytes() == archive.read_bytes()
    assert (output / "project/marker").read_bytes() == b"mark"


def test_fetch_mismatch_leaves_no_bundle(tmp_path):
    manifest = tmp_path / "case.json"
    manifest.write_text(json.dumps({"format": 1, "cases": {"gueret": [
        _entry("project/marker", b"original", source="fixture marker", inline_text="changed"),
    ]}}), encoding="utf-8")
    output = tmp_path / "bundle"
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        fetch_inputs.fetch_inputs(manifest, "gueret", output)
    assert not output.exists()
