"""Exercise the study runner without downloading data or calculating routes."""

import json
import sys
from types import SimpleNamespace

import polars as pl
import pytest

from benchmarks.cases import gueret
from benchmarks.run_case import population_group_summary, run_case
from mobility.trips.group_day_trips.core.performance_trace import simulation_step, trace_simulation_run


def test_gueret_requests_configured_steps(monkeypatch, tmp_path):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    batch, study, _ = gueret.build_case(5)
    assert study["settings"]["steps"] == study["resolved_model_parameters"]["run"]["n_steps"] == 5
    expected = set(study["tables"]) - {"workplace.pairs", "workplace.coverage", "education.pairs"}
    assert set(batch.outputs) == expected | {"workplace", "education", "alternative_diagnostics", "alternative_plan_steps"}
    assert study["settings"]["activities"] == ["home", "work", "studies", "shopping", "leisure", "other"]
    assert study["settings"]["level_of_detail"] == 1
    assert study["sources"][2]["name"] == "INSEE MOBSCO"
    assert study["sources"][0]["role"] == "input"
    assert study["sources"][1]["related_model_input"] == "INSEE census job counts"


def test_group_identity_tracks_weights_and_ignores_row_order(tmp_path):
    groups = pl.DataFrame({"transport_zone_id": [2, 1], "weight": [12.4, 3.2]})
    path = tmp_path / "groups.parquet"
    groups.write_parquet(path)
    original = population_group_summary(path)
    assert original["represented_people"] == pytest.approx(15.6)
    groups.reverse().write_parquet(path)
    assert population_group_summary(path) == original
    groups.with_columns(weight=pl.col("weight") + 1).write_parquet(path)
    assert population_group_summary(path) != original


@pytest.mark.parametrize("requested", [1, 2])
def test_run_preserves_results_and_checks_outer_steps(tmp_path, monkeypatch, requested):
    work = tmp_path / "work"
    work.mkdir()
    output = tmp_path / "output"
    groups = work / "groups.parquet"
    pl.DataFrame({"weight": [3]}).write_parquet(groups)
    monkeypatch.setenv("MOBILITY_SIMULATION_TRACE", "")
    package = tmp_path / "restored"
    package.mkdir()
    (package / "source.zip").write_bytes(b"restored")

    def configure(**kwargs):
        assert kwargs["package_data_folder_path"] == package
        assert kwargs["project_data_folder_path"] == work / "project"

    monkeypatch.setattr("mobility.set_params", configure)

    @trace_simulation_run
    def compute():
        sys.audit("mobility.download_file", "bundle", package / "source.zip")
        archive = work / "input.zip"
        archive.write_bytes(b"example")
        sys.audit("mobility.download_duration", 0.1, 2)
        sys.audit("mobility.download_file", "example", archive)
        archive.unlink()
        with simulation_step("simulation step", phase="outer", step=1):
            with simulation_step("inner loop"):
                return {"trip_rate": pl.DataFrame({"step": [1]}), "source": "EMP"}

    def build_case(steps, gtfs_file, effort):
        return SimpleNamespace(compute=compute), {}, SimpleNamespace(cache_path={"population_groups": groups})

    monkeypatch.setattr(gueret, "build_case", build_case)
    if requested == 2:
        with pytest.raises(RuntimeError, match="Expected steps"):
            run_case("gueret", requested, output, work, package_data=package)
    else:
        run_case("gueret", requested, output, work, package_data=package)
    run = json.loads((output / "run.json").read_text())
    assert run["status"]["success"] == (requested == 1)
    assert run["study"]["completed_steps"] == 1
    assert run["study"]["table_metadata"] == {"source": "EMP"}
    assert run["sources"][0]["path"] == "input.zip"
    assert run["sources"][1]["path"] == "package/source.zip"
    assert run["download_retries"] == 1
    assert len(run["simulation_intervals"]) == 1
    assert run["timings"]["simulation"] > 0
    assert (output / "tables/trip_rate.parquet").exists()
    assert (output / "trace.jsonl").exists() == (requested == 2)

@pytest.mark.parametrize("effort, expected", [
    ("low", (1, 1, 1, 3)),
    ("modes", (1, 1, 5, 3)),
    ("destinations", (1, 5, 5, 3)),
    ("broad", (3, 3, 3, 3)),
    ("wide", (6, 5, 5, 3)),
    ("medium", (3, 3, 3, 5)),
    ("high", (6, 5, 5, 8)),
])
def test_search_profiles_hold_replication_and_seed_fixed(monkeypatch, tmp_path, effort, expected):
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    _, study, _ = gueret.build_case(10, effort=effort)
    settings = study["resolved_model_parameters"]
    assert study["settings"]["effort"] == effort
    assert settings["run"]["n_replications"] == 1
    assert settings["run"]["seed"] == 1877
    assert settings["mode_sequences"]["mode_sequence_search_parallel"] is False
    assert (
        settings["activity_sequences"]["k_activity_sequences"],
        settings["destination_sequences"]["k_destination_sequences"],
        settings["mode_sequences"]["k_mode_sequences"],
        settings["adaptive_search"]["max_search_batches"],
    ) == expected
