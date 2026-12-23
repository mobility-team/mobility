"""Check container orchestration without downloading dependencies."""

import json
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest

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


def test_success_exports_tables_and_merges_measurements(tmp_path):
    memory = 16 * 1024**3
    seen = []

    def fake_command(args, log, capture=False):
        seen.append(args)
        if "HostConfig" in " ".join(args):
            return json.dumps({"NanoCpus": 4_000_000_000, "Memory": memory, "MemorySwap": memory})
        if "cpu.max" in " ".join(args):
            return f"200000 50000\n{memory}\n0"
        if "rev-parse" in args:
            return "target"
        if "import mobility; print(mobility.__file__)" in args:
            return "Pixi output\n/work/mobility/mobility/__init__.py"
        if args[:2] == ["docker", "cp"] and args[2].endswith(":/tmp/benchmark-result/."):
            output = run.Path(args[3])
            (output / "tables").mkdir()
            (output / "tables" / "trips.csv").write_text("trips\n1\n")
            (output / "run.json").write_text(json.dumps({
                "study": {"name": "gueret"}, "sources": [{"path": "source"}],
                "timings": {"simulation": 2.5}, "simulation_intervals": [[1, 2]],
            }))
        return "[]" if capture else None

    class Monitor:
        def __init__(self, container):
            pass
        def start(self):
            pass
        def stop(self, output, start, end, simulation):
            assert simulation == [[1, 2]]
            return {"total": {"memory": 123}}

    output = tmp_path / "run"
    with (patch.object(run, "command", side_effect=fake_command),
          patch.object(run.subprocess, "run", return_value=SimpleNamespace(returncode=0)),
          patch.object(run, "ResourceMonitor", Monitor)):
        assert run.run_one("target", "gueret", 2, 1, output, "harness")
    record = json.loads((output / "run.json").read_text())
    assert record["benchmark"]["revision"] == "harness"
    assert record["environment"]["revision"] == "target"
    assert record["status"]["first_attempt_success"]
    assert record["simulation_intervals"] == [[1, 2]]
    assert record["finished_at"] - record["started_at"] == record["timings"]["total"]
    assert record["timings"]["simulation"] == 2.5
    assert record["resources"]["total"]["memory"] == 123
    assert (output / "tables" / "trips.csv").exists()
    assert not (output / "container-output").exists()
    assert not any(args[:2] == ["docker", "pull"] for args in seen)
    assert any("requirements-ci.txt" in args and "sync" in args for args in seen)
    assert any("pak::pkg_install('deps::.')" in " ".join(args) for args in seen)
    assert any(run.BUNDLE_URL in args for args in seen)
    assert any(run.BUNDLE_SHA256 in " ".join(args) and "sha256sum --check" in " ".join(args) for args in seen)
    assert any("ci_input_bundle.py" in " ".join(args) and "restore" in args for args in seen)
    case = next(args for args in seen if "benchmarks.run_case" in args)
    assert case[case.index("--package-data") + 1] == "/root/.mobility/data"
    assert "--skip-r-setup" in case
    assert record["environment"]["input_bundle"] == {"url": run.BUNDLE_URL, "sha256": run.BUNDLE_SHA256}
    assert record["sources"][-1] == {"path": "mobility-ci-inputs-v7.zip", "sha256": run.BUNDLE_SHA256}


def test_sweep_continues_after_three_failures(tmp_path):
    argv = ["benchmarks.run", "--case", "gueret", "--steps", "2", "5", "10",
            "--output", str(tmp_path)]
    with (patch.object(sys, "argv", argv),
          patch.object(run.subprocess, "check_output", side_effect=["target\n", "harness\n"]),
          patch.object(run, "run_one", return_value=False) as one,
          patch.object(run, "write_scorecard") as scorecard):
        assert run.main() == 1
    assert [call.args[2] for call in one.call_args_list] == [2, 5, 10]
    scorecard.assert_called_once_with(tmp_path)


def test_interrupt_keeps_status(tmp_path):
    output = tmp_path / "run"
    with patch.object(run, "command", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        run.run_one("target", "gueret", 2, 1, output)
    status = json.loads((output / "run.json").read_text())["status"]
    assert status["error"] == "Interrupted"
    assert not status["success"]


def test_private_key_is_rejected_before_start(tmp_path):
    ca_file = tmp_path / "key.pem"
    ca_file.write_text("-----BEGIN PRIVATE KEY-----\nsecret\n-----END PRIVATE KEY-----\n")
    argv = ["benchmarks.run", "--case", "gueret", "--steps", "2", "--output", str(tmp_path),
            "--ca-file", str(ca_file)]
    with patch.object(sys, "argv", argv), pytest.raises(SystemExit):
        run.main()
