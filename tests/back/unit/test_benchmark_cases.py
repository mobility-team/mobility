import json

import pytest

from benchmarks.cases import CASES, gueret, troyes


@pytest.fixture
def case_input_folders(tmp_path, monkeypatch):
    for name in ("package", "project", "inputs"):
        (tmp_path / name).mkdir()
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path / "package"))
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path / "project"))
    return tmp_path / "inputs"


@pytest.mark.parametrize("case_name", ["gueret", "troyes"])
def test_case_declares_benchmark_outputs_without_simulating(case_name, case_input_folders):
    if case_name == "troyes":
        (case_input_folders / troyes.GTFS_FILENAME).touch()

    batch, metadata = CASES[case_name].build_case(case_input_folders)

    assert metadata == json.loads(json.dumps(metadata))
    assert set(batch.outputs) >= {
        "trip_rate", "mode_share", "distance_per_person", "time_per_person", "immobility", "survey_coverage",
    }
    assert {name.split(".")[0] for name in metadata["tables"]} == set(batch.outputs)
    model = batch.outputs["trip_rate"].model
    assert model.parameters.run.seed == metadata["settings"]["simulation_seed"]
    assert model.parameters.run.n_steps == metadata["settings"]["steps"]
    assert model.parameters.outputs.checkpoint_each_step is metadata["settings"]["checkpoint_each_step"] is True


def test_troyes_requires_the_pinned_timetable(case_input_folders):
    with pytest.raises(FileNotFoundError, match=troyes.GTFS_FILENAME):
        troyes.build_case(case_input_folders)


def test_gueret_prepares_reference_and_routing_before_simulation(case_input_folders, monkeypatch):
    prepared = {}

    def prepare(model, **inputs):
        prepared.update(inputs)
        prepared["model"] = model

    monkeypatch.setattr(gueret, "prepare_french_inputs", prepare)
    gueret.prepare_inputs(case_input_folders)
    assert prepared["model"].population is not None
    assert prepared["workplace_reference"].options["asset"].home_communes == (gueret.CENTER,)
