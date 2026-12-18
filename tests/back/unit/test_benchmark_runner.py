import hashlib
import json
from pathlib import Path
import subprocess

import pytest

from benchmarks import run_case


@pytest.mark.parametrize(("cache", "recompute"), [
    ("cold", False),
    ("fresh", False),
    ("warm", False),
    pytest.param("warm", True, id="warm-recomputed"),
])
def test_worker_starts_with_the_requested_cache(tmp_path, monkeypatch, cache, recompute):
    bundle = tmp_path / "bundle"
    package = bundle / "package"
    package.mkdir(parents=True)
    raw = package / "survey.csv"
    raw.write_bytes(b"survey")
    (bundle / "manifest.json").write_text(json.dumps({
        "format": 1,
        "cases": {"pilot": [{
            "path": "package/survey.csv",
            "source": "survey fixture",
            "sha256": hashlib.sha256(raw.read_bytes()).hexdigest(),
        }]},
    }), encoding="utf-8")
    monkeypatch.setitem(run_case.CASES, "pilot", object())
    monkeypatch.setattr(run_case, "_git", lambda *_args: "test")
    monkeypatch.setattr(run_case, "_environment", lambda: {})
    monkeypatch.setenv("MOBILITY_SIMULATION_TRACE", str(tmp_path / "unrelated.jsonl"))
    phases = []

    def write_trace(path, *, advanced):
        labels = {"phase": "outer", "run_id": "test", "status": "ok", "rss_peak_bytes": 100}
        spans = [{"operation": "simulation step", "step_id": 1, **labels}]
        if advanced:
            spans.append({"operation": "outer behavior state", "step_id": 2, "parent_id": 1, **labels})
            spans.append({"operation": "outer behavior state", "step_id": 3, "parent_id": 1, **labels})
        path.write_text("".join(json.dumps(span) + "\n" for span in spans), encoding="utf-8")

    def launch(command, *, env, check):
        assert check
        phase, results = command[-2:]
        results = Path(results)
        package_data = Path(env["MOBILITY_PACKAGE_DATA_FOLDER"])
        project_data = Path(env["MOBILITY_PROJECT_DATA_FOLDER"])
        assert (package_data / "survey.csv").read_bytes() == b"survey"
        checkpoint = project_data / "checkpoint"
        prepared = package_data / "population.parquet"
        phases.append(phase)
        trace = Path(env["MOBILITY_SIMULATION_TRACE"])
        if trace.name == "preparation-trace.jsonl":
            assert not checkpoint.exists()
            assert not prepared.exists()
            prepared.write_bytes(b"prepared population")
            if phase == "compute":
                checkpoint.write_bytes(b"saved model")
                write_trace(trace, advanced=True)
            return subprocess.CompletedProcess(command, 0)
        assert trace == results / "trace.jsonl"
        assert checkpoint.exists() == (cache == "warm")
        assert prepared.exists() == (cache in ("fresh", "warm"))
        results.joinpath("case.json").write_text('{"settings": {"steps": 1}, "tables": {}}', encoding="utf-8")
        write_trace(trace, advanced=cache != "warm" or recompute)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(run_case.subprocess, "run", launch)
    output = tmp_path / "run"
    if recompute:
        with pytest.raises(ValueError, match="the outer step count was 1 before timing and 1 during timing"):
            run_case.run_case("pilot", cache, output, bundle)
        assert not (output / "run.json").exists()
        return
    summary = run_case.run_case("pilot", cache, output, bundle)
    assert phases == {"cold": ["compute"], "fresh": ["prepare", "compute"], "warm": ["compute", "compute"]}[cache]
    assert summary["cache"] == cache
    assert summary["trace_python_peak_rss_bytes"] == 100
    assert summary["simulation_steps_advanced"] == (0 if cache == "warm" else 1)
    assert summary["preparation_simulation_steps_advanced"] == (1 if cache == "warm" else 0)
    assert summary["elapsed_seconds"] >= 0
    assert (output / "run.json").is_file()
