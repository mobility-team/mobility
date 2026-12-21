from mobility.activities.work.workplace_plans import prepare_activity_stops
import pandas as pd
import pytest

from mobility.activities.work.swiss_workplaces import swiss_reference, estimate_swiss_workplaces


def workbook(rows):
    return pd.DataFrame(rows, columns=["home_canton", "home_name", "home_code", "home_name2", "work_canton", "work_name", "work_code", "work_name2", 2014, 2018, 2020])


def test_swiss_published_pools_and_suppression():
    frame = workbook([
        [1, "A", 1, "A", 1, "A", 1, "A", 0, 0, 60],
        [1, "A", 1, "A", 1, "A", 2, "B", 0, 0, "X"],
        [1, "A", 1, "A", 1, "A", 7777, "Other", 0, 0, 20],
        [1, "A", 1, "A", 2, "B", 3, "C", 0, 0, "X"],
        [1, "A", 1, "A", 2, "B", 7777, "Other", 0, 0, "X"],
        [1, "A", 1, "A", 77, "Other", 7777, "Other", 0, 0, 20],
        [2, "B", 3, "C", 2, "B", 3, "C", 0, 0, 7],
    ])
    reference = swiss_reference(frame, ["ch-1"])
    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    common = {**scope, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "work", "duration": 8., "seq_step_index": 1, "n_persons": 1.}
    plans = pd.DataFrame([{**common, "demand_group_id": i, "to": zone} for i, zone in enumerate(["home", "b", "c", "foreign", "unknown", "lost"])])
    zones = pd.DataFrame({"transport_zone_id": ["home", "b", "c", "foreign", "unknown"], "local_admin_unit_id": ["ch-1", "ch-2", "ch-3", "fr-87085", "ch-9999"]})
    result = estimate_swiss_workplaces(prepare_activity_stops(plans, zones, "work"), pd.DataFrame([scope]), reference, ["ch-1"])
    coverage = result["coverage"].iloc[0]
    assert coverage["reference_total"] == 100
    assert coverage["foreign_weight"] == 1
    assert coverage["unmatched_swiss_weight"] == 1
    assert coverage["unresolved_weight"] == 1
    assert coverage["covered_weight"] == 3
    pairs = result["pairs"].set_index("workplace")
    assert pairs.loc["ch-1", "model_people"] == pytest.approx(25)
    assert pairs.loc["ch-other-municipalities-1", "model_people"] == pytest.approx(25)
    assert pairs.loc["ch-other-cantons", "model_people"] == pytest.approx(25)
    assert pd.isna(pairs.loc["ch-2", "gap"])
    assert pairs["model_people"].sum() == pytest.approx(75)
    assert pairs["gap"].isna().all()


def test_suppressed_top_level_pool_leaves_total_unknown():
    frame = workbook([[1, "A", 1, "A", 1, "A", 1, "A", 0, 0, 60], [1, "A", 1, "A", 77, "Other", 7777, "Other", 0, 0, "X"]])
    reference = swiss_reference(frame, ["ch-1"])
    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    row = {**scope, "demand_group_id": 1, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "work", "to": "home", "n_persons": 1., "duration": 8., "seq_step_index": 1}
    zones = pd.DataFrame({"transport_zone_id": ["home"], "local_admin_unit_id": ["ch-1"]})
    result = estimate_swiss_workplaces(prepare_activity_stops(pd.DataFrame([row]), zones, "work"), pd.DataFrame([scope]), reference, ["ch-1"])
    assert result["coverage"].iloc[0]["status"] == "missing_reference_total"
    assert result["pairs"]["gap"].isna().all()
    assert result["pairs"].set_index("workplace").loc["ch-1", "model_share"] == 1


def test_mixed_public_batch_uses_both_reference_sources(monkeypatch, tmp_path):
    import polars as pl
    import mobility
    from types import SimpleNamespace
    from mobility.activities.work import estimated_workplaces
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    common = {**scope, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "activity": "work", "duration": 8., "seq_step_index": 1, "n_persons": 1.}
    plans = pd.DataFrame([{**common, "demand_group_id": 1, "home_zone_id": "fr", "to": "fr"}, {**common, "demand_group_id": 2, "home_zone_id": "ch", "to": "ch"}])
    class Fixture(InMemoryAsset):
        def __init__(self, value, name):
            self.data = value
            super().__init__({"name": name})
        def create_and_get_asset(self):
            return self.data
    zones = Fixture(pd.DataFrame({"transport_zone_id": ["fr", "ch"], "local_admin_unit_id": ["fr-87085", "ch-1"], "weight": [1., 1.], "is_inner_zone": [True, True]}), "zones")
    builder = SimpleNamespace(plan_steps=lambda **kw: Fixture(pl.from_pandas(plans).lazy(), "plans"), demand_groups=lambda **kw: Fixture(pl.from_pandas(pd.DataFrame([scope])).lazy(), "demand"))
    model = SimpleNamespace(_validate_model_scope=lambda: None, population=SimpleNamespace(transport_zones=zones), _planner=SimpleNamespace(_table_builder=builder))
    fr = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}), "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    class French(Fixture):
        def __init__(self, homes):
            super().__init__(fr, "france")
    monkeypatch.setattr(estimated_workplaces, "FrenchUsualWorkplaces", French)
    monkeypatch.setattr(estimated_workplaces, "FrenchWorkOpportunities", lambda: Fixture((None, pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])), "employment"))
    sw = swiss_reference(workbook([[1, "A", 1, "A", 1, "A", 1, "A", 0, 0, 100]]), ["ch-1"])
    monkeypatch.setattr(estimated_workplaces, "SwissWorkplaceReference", lambda homes: Fixture(sw, "swiss"))
    output = mobility.outputs.usual_workplace_comparison(model, home_local_admin_unit_ids=["fr-87085", "fr-12345", "ch-1"])
    default = mobility.outputs.usual_workplace_comparison(model)
    results = mobility.batch(comparison=output, default=default).compute()
    result = results["comparison"]
    assert set(results["default"]["coverage"]["home"]) == {"fr-87085", "ch-1"}
    pairs = result["pairs"].set_index("home")
    assert pairs.loc["fr-87085", "model_people"] == 600
    assert pairs.loc["ch-1", "model_people"] == 100
    assert result["coverage"].set_index("home").loc["fr-12345", "status"] == "missing_home_zones"
    assert set(result["pairs"]["country"]) == {"fr", "ch"}
    assert set(result["pairs"]["count_basis"]) == {"employed_residents", "domestic_reference"}
    assert set(result["reference"]) == {"fr", "ch"}
    french = mobility.outputs.usual_workplace_comparison(model, home_local_admin_unit_ids=["fr-87085"])
    swiss = mobility.outputs.usual_workplace_comparison(model, home_local_admin_unit_ids=["ch-1"])
    separate = mobility.batch(french=french, swiss=swiss).compute()
    for name in ("pairs", "per_replication", "coverage"):
        assert list(separate["french"][name].columns) == list(result[name].columns)
        assert list(separate["swiss"][name].columns) == list(result[name].columns)
    assert set(separate["french"]["reference"]) == {"fr"}
    assert set(separate["swiss"]["reference"]) == {"ch"}
    # A home absent from the source still returns the same empty pair schema.
    empty_reference = swiss_reference(workbook([]), ["ch-2"])
    monkeypatch.setattr(estimated_workplaces, "SwissWorkplaceReference", lambda homes: Fixture(empty_reference, "empty swiss"))
    empty = mobility.batch(comparison=mobility.outputs.usual_workplace_comparison(
        model, home_local_admin_unit_ids=["ch-2"]
    )).compute()["comparison"]
    assert empty["pairs"].empty
    assert list(empty["pairs"].columns) == list(result["pairs"].columns)
    assert empty["coverage"].iloc[0]["status"] == "missing_home_zones"
    zones.data.loc[0, "weight"] = 0.5
    with pytest.raises(ValueError, match="part of a commune"):
        mobility.batch(comparison=output).compute()


def test_legacy_swiss_flows_keep_rescaling_and_car_label(monkeypatch, tmp_path):
    from mobility.activities.work.countries import switzerland
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    raw = workbook([[1, "A", 1, "A", 1, "A", 1, "A", 0, 0, 60], [1, "A", 1, "A", 1, "A", 2, "B", 0, 0, 40], [1, "A", 1, "A", 1, "A", 3, "C", 0, 0, "X"]])
    monkeypatch.setattr(switzerland, "load_swiss_workplace_workbook", lambda folder: raw)
    asset = switzerland.SwissWorkFlows()
    asset.opportunities = type("Opportunities", (), {"filter_by_local_admin_unit_id": lambda self, ids: (None, pd.DataFrame({"active_pop": [200.]}, index=pd.Index(["ch-1"], name="local_admin_unit_id")))})()
    monkeypatch.setattr(asset.inputs["workbook"], "_get", lambda: tmp_path / "workbook.xlsx")
    flows = asset.create_and_get_asset()
    assert flows["ref_flow_volume"].sum() == 200
    assert set(flows["mode"]) == {"car"}
    assert set(flows["local_admin_unit_id_to"]) == {"ch-1", "ch-2"}


def test_workplace_means_require_every_replication():
    from mobility.activities.work.workplace_plans import average_complete_replications

    rows = pd.DataFrame({"home": ["fr-1", "fr-1", "ch-1", "ch-1"],
                         "model_people": [10.0, 20.0, 10.0, float("nan")],
                         "model_share": [0.2, 0.4, 0.1, 0.3]})
    means = average_complete_replications(rows, ["home"], ["model_people", "model_share"]).set_index("home")
    assert means.loc["fr-1", "model_people"] == 15.0
    assert pd.isna(means.loc["ch-1", "model_people"])
    assert means.loc["ch-1", "model_people_replications"] == 1
    assert means.loc["ch-1", "model_share"] == pytest.approx(0.2)
