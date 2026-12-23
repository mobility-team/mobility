"""Check container orchestration without downloading dependencies."""

import json
from unittest.mock import patch

from benchmarks import run


def test_failure_keeps_log_and_continues_cleanup(tmp_path):
    with patch.object(run, "command", side_effect=RuntimeError("pull failed")):
        assert not run.run_one("abc", "gueret", 2, 1, tmp_path / "run")
    record = json.loads((tmp_path / "run" / "run.json").read_text())
    assert record["status"]["phase"] == "image"
    assert "pull failed" in (tmp_path / "run" / "run.log").read_text()
    assert record["benchmark"]["steps"] == 2


def test_invalid_limits_are_rejected(tmp_path):
    calls = iter(
        [
            "docker version",
            None,
            "[]",
            None,
            json.dumps({"NanoCpus": 1, "Memory": 1, "MemorySwap": 1}),
        ]
    )
    with (
        patch.object(run, "command", side_effect=lambda *a, **k: next(calls)),
        patch.object(run.subprocess, "run"),
    ):
        assert not run.run_one("abc", "gueret", 2, 1, tmp_path / "run")
    record = json.loads((tmp_path / "run" / "run.json").read_text())
    assert "limits" in record["status"]["error"]
