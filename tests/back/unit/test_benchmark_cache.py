import hashlib
import json

import pytest

from benchmarks.cache import stage_inputs


def make_bundle(tmp_path):
    bundle = tmp_path / "bundle"
    source_path = bundle / "package" / "survey.zip"
    source_path.parent.mkdir(parents=True)
    source_path.write_bytes(b"survey archive")
    (source_path.parent / "prepared.parquet").write_bytes(b"prepared asset")
    source = {
        "path": "package/survey.zip",
        "sha256": hashlib.sha256(source_path.read_bytes()).hexdigest(),
        "source": "survey version 1",
    }
    (bundle / "manifest.json").write_text(
        json.dumps({"format": 1, "cases": {"gueret": [source]}}), encoding="utf-8",
    )
    return bundle, source_path, source


def test_stages_only_pinned_inputs_in_isolated_folders(tmp_path):
    bundle, source_path, source = make_bundle(tmp_path)
    run = tmp_path / "run"

    sources = stage_inputs(bundle, "gueret", run)

    staged_archive = run / "package" / "survey.zip"
    assert staged_archive.read_bytes() == source_path.read_bytes()
    assert sources == {source["path"]: {"sha256": source["sha256"], "source": source["source"]}}
    assert not (run / "package" / "prepared.parquet").exists()
    assert list((run / "project").iterdir()) == []
    assert list((run / "inputs").iterdir()) == []

    staged_archive.write_bytes(b"changed by one repetition")
    next_run = tmp_path / "next-run"
    stage_inputs(bundle, "gueret", next_run)
    assert source_path.read_bytes() == (next_run / "package" / "survey.zip").read_bytes() == b"survey archive"
    with pytest.raises(FileExistsError, match="already exist"):
        stage_inputs(bundle, "gueret", run)


def test_rejects_changed_or_missing_input_before_publishing_data_folders(tmp_path):
    bundle, source_path, _ = make_bundle(tmp_path)
    run = tmp_path / "run"
    source_path.write_bytes(b"a different survey archive")

    with pytest.raises(ValueError, match="Checksum mismatch"):
        stage_inputs(bundle, "gueret", run)
    assert list(run.iterdir()) == []

    source_path.unlink()
    with pytest.raises(FileNotFoundError, match="Missing pinned file"):
        stage_inputs(bundle, "gueret", run)


def test_rejects_path_outside_input_folders(tmp_path):
    bundle, _, source = make_bundle(tmp_path)
    source["path"] = "package/../../elsewhere"
    (bundle / "manifest.json").write_text(
        json.dumps({"format": 1, "cases": {"gueret": [source]}}), encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Invalid pinned file path"):
        stage_inputs(bundle, "gueret", tmp_path / "run")
