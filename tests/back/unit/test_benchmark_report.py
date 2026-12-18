import json

import pandas as pd
import polars as pl
import pytest

from benchmarks.report import compare_runs, write_tables


def _save_run(directory, model, reference, modes, *, commit, environment="local"):
    write_tables(directory, {
        "mode_share": pl.LazyFrame({"mode": modes, "share": model, "reference": reference}),
        "trips": {"rate": pd.DataFrame({"rate": [2.5]}), "metadata": {"source": "fixture"}},
    })
    manifest = {
        "case": "fixture",
        "cache": "fresh",
        "commit": commit,
        "elapsed_seconds": 5 if commit == "candidate" else 10,
        "trace_python_peak_rss_bytes": 4 * (1024 ** 2) if commit == "candidate" else None,
        "starting_cache_bytes": {"package": 1024 ** 2, "project": 0},
        "ending_cache_bytes": {"package": 2 * (1024 ** 2), "project": 8 * (1024 ** 2)},
        "sources": {"survey": "pinned"},
        "environment": {"machine": environment},
        "settings": {"seed": 12},
        "tables": {
            "mode_share": {
                "keys": ["mode"],
                "model_columns": ["share"],
                "reference_columns": {"share": "reference"},
                "units": "fraction",
                "share_columns": ["share"],
                "source_role": "input",
            },
            "trips.rate": {"keys": [], "model_columns": ["rate"], "units": "trips per person"},
        },
    }
    (directory / "run.json").write_text(json.dumps(manifest), encoding="utf-8")


def test_report_keeps_share_gaps_and_revision_changes_separate(tmp_path):
    baseline, candidate, output = (tmp_path / name for name in ("before", "after", "result"))
    _save_run(baseline, [0.4, 0.0, None], [0.3, 0.2, 0.0], ["car", "bike", "walk"], commit="baseline")
    _save_run(candidate, [0.42, 0.0, 0.1], [0.3, 0.2, None], ["car", "bike", "bus"], commit="candidate")

    compare_runs(baseline, candidate, output)

    table = pl.read_parquet(output / "tables" / "mode_share.parquet")
    car = table.filter(pl.col("mode") == "car").row(0, named=True)
    assert car["baseline_gap"] == pytest.approx(10.0)
    assert car["candidate_gap"] == pytest.approx(12.0)
    assert car["model_change"] == pytest.approx(2.0)
    assert car["difference_unit"] == "percentage points"
    assert car["source_role"] == "input"
    bike = table.filter(pl.col("mode") == "bike").row(0, named=True)
    assert bike["baseline_model"] == 0.0
    assert bike["model_change"] == 0.0
    bus = table.filter(pl.col("mode") == "bus").row(0, named=True)
    assert bus["baseline_row_present"] is False
    assert bus["candidate_gap"] is None
    walk = table.filter(pl.col("mode") == "walk").row(0, named=True)
    assert walk["baseline_row_present"] is True
    assert walk["model_change"] is None

    rate = pl.read_parquet(output / "tables" / "trips.rate.parquet").row(0, named=True)
    assert rate["model_change"] == 0.0
    assert rate["difference_unit"] == "trips per person"
    metadata = json.loads((baseline / "table_metadata.json").read_text(encoding="utf-8"))
    assert metadata == {"trips.metadata.source": "fixture"}

    report = (output / "report.md").read_text(encoding="utf-8")
    assert "-50.0%" in report
    assert "Unavailable for the baseline and 4.00 MiB for the candidate" in report
    assert "| Package | 1.00 MiB | 2.00 MiB | 1.00 MiB | 2.00 MiB |" in report
    assert "mode=car | +2 | +10 | +12" in report


def test_report_checks_manifest_and_marks_changed_timing_environment(tmp_path):
    baseline, candidate, output = (tmp_path / name for name in ("before", "after", "result"))
    _save_run(baseline, [0.4], [0.3], ["car"], commit="baseline")
    _save_run(candidate, [0.42], [0.3], ["car"], commit="candidate", environment="ci")

    compare_runs(baseline, candidate, output)
    report = (output / "report.md").read_text(encoding="utf-8")
    assert "new timing baseline" in report
    assert "-50.0%" not in report

    manifest_path = candidate / "run.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["sources"] = {"survey": "different"}
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="sources differ"):
        compare_runs(baseline, candidate, output)
