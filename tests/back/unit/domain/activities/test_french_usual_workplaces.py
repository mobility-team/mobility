import pandas as pd
import pytest

from mobility.activities.work.usual_workplaces import FrenchUsualWorkplaces, prepare_workplace_reference


def test_reference_keeps_residents_and_reconciles_destination_codes():
    records = pd.DataFrame({
        "COMMUNE": ["87085", "87085", "87085", "87085", "87085", "75056", "99998"],
        "DCFLT": ["99999", "99999", "99999", "99140", "99123", "99999", "99999"],
        "DCLT": ["87085", "75101", "87085", "00000", "00000", "69381", "87085"],
        "IPONDI": [60.0, 25.0, 3.0, 10.0, 5.0, 7.0, 100.0],
    })
    mapping = pd.DataFrame({"insee_id": ["99140"], "bfs_id": ["6621"]})
    result = prepare_workplace_reference(records, mapping, ["fr-87085", "fr-75056"])
    pairs = result["pairs"].set_index(["home", "workplace"])["reference_people"]
    assert pairs["fr-87085", "fr-87085"] == 63
    assert pairs["fr-87085", "fr-75056"] == 25
    assert pairs["fr-87085", "ch-6621"] == 10
    assert pairs["fr-75056", "fr-69123"] == 7
    coverage = result["coverage"].set_index("home")
    assert coverage.loc["fr-87085", "reference_people"] == 103
    assert coverage.loc["fr-87085", "unresolved_people"] == 5
    assert result["unresolved"].iloc[0]["source_foreign_code"] == "99123"


def test_arrondissement_cannot_be_requested_as_complete_commune(monkeypatch, tmp_path):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    with pytest.raises(ValueError, match="complete"):
        FrenchUsualWorkplaces(["fr-75101"])


def test_reference_batch_without_simulation(monkeypatch, tmp_path):
    import zipfile
    import mobility
    from mobility.activities.work import mobpro
    from mobility.activities.work.countries.france import FrenchWorkFlows

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    downloaded = []

    def fake_download(url, path):
        if path.exists():
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        downloaded.append(path.name)
        if str(path).endswith(".zip"):
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("FD_MOBPRO_2019.csv",
                                 "COMMUNE;ARM;DCFLT;DCLT;TRANS;IPONDI\n87085;ZZZZZ;99999;87085;5;2.5\n")
        else:
            pd.DataFrame({"insee_id": ["99140"], "bfs_id": ["6621"]}).to_excel(path, index=False)

    monkeypatch.setattr(mobpro, "download_file", fake_download)
    results = mobility.batch(
        reference=mobility.outputs.asset(FrenchUsualWorkplaces(["fr-87085", "fr-12345"])),
        by_mode=mobility.outputs.asset(FrenchWorkFlows()),
    ).compute()
    result = results["reference"]
    assert result["pairs"].iloc[0]["reference_people"] == 2.5
    coverage = result["coverage"].set_index("home")
    assert pd.isna(coverage.loc["fr-12345", "reference_people"])
    assert coverage.loc["fr-87085", "unresolved_people"] == 0
    assert results["by_mode"][["mode", "ref_flow_volume"]].iloc[0].to_dict() == {
        "mode": "car", "ref_flow_volume": 2.5,
    }
    assert downloaded == ["rp2019-mobpro-csv.zip", "insee_bfs_mapping.xlsx"]


def test_estimated_workplaces_count_each_weighted_allocation_once():
    from mobility.activities.work.estimated_workplaces import estimate_workplaces

    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    common = {**scope, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "work"}
    plans = pd.DataFrame([
        {**common, "demand_group_id": 1, "to": "home", "n_persons": 7.0, "duration": 56.0, "seq_step_index": 1},
        {**common, "demand_group_id": 1, "to": "outside", "n_persons": 7.0, "duration": 7.0, "seq_step_index": 2},
        {**common, "demand_group_id": 2, "to": "outside", "n_persons": 3.0, "duration": 24.0, "seq_step_index": 1},
    ])
    zones = pd.DataFrame({"transport_zone_id": ["home", "outside"], "local_admin_unit_id": ["fr-87085", "fr-87001"]})
    employment = pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])
    reference = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}), "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    result = estimate_workplaces(plans, pd.DataFrame([scope]), zones, employment, reference, ["fr-87085"])
    pairs = result["pairs"].set_index("workplace")
    assert pairs.loc["fr-87085", "model_people"] == 420
    assert pairs.loc["fr-87001", "model_people"] == 180
    assert pairs.loc["fr-87085", "gap"] == 20


def test_estimate_public_batch_reports_unresolved_and_missing(monkeypatch, tmp_path):
    import polars as pl
    import mobility
    from types import SimpleNamespace
    from mobility.activities.work import estimated_workplaces
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    common = {**scope, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "work"}
    plans = pd.DataFrame([
        {**common, "demand_group_id": 1, "to": "home", "n_persons": 7.0, "duration": 56.0, "seq_step_index": 1},
        {**common, "demand_group_id": 2, "to": "unknown", "n_persons": 3.0, "duration": 24.0, "seq_step_index": 1},
    ])
    class Fixture(InMemoryAsset):
        def __init__(self, value, name):
            self.data = value
            super().__init__({"name": name})
        def create_and_get_asset(self):
            return self.data
    zones = Fixture(pd.DataFrame({"transport_zone_id": ["home"], "local_admin_unit_id": ["fr-87085"], "weight": [1.0]}), "zones")
    zones.inputs["cutout_geometries"] = None
    plan_asset = Fixture(pl.from_pandas(plans).lazy(), "plans")
    demand_asset = Fixture(pl.from_pandas(pd.DataFrame([scope])).lazy(), "demand")
    builder = SimpleNamespace(plan_steps=lambda **kwargs: plan_asset, demand_groups=lambda **kwargs: demand_asset)
    model = SimpleNamespace(_validate_model_scope=lambda: None, population=SimpleNamespace(transport_zones=zones), _planner=SimpleNamespace(_table_builder=builder))
    reference_data = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}), "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    class Reference(Fixture):
        def __init__(self, homes):
            self.home_communes = tuple(homes)
            super().__init__(reference_data, "reference")
    monkeypatch.setattr(estimated_workplaces, "FrenchUsualWorkplaces", Reference)
    monkeypatch.setattr(estimated_workplaces, "FrenchWorkOpportunities", lambda: Fixture((None, pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])), "employment"))
    estimate = mobility.outputs.usual_workplace_comparison(model, home_communes=["fr-87085", "fr-87001"])
    result = mobility.batch(estimate=estimate).compute()["estimate"]
    coverage = result["coverage"].set_index("home")
    assert coverage.loc["fr-87085", "unresolved_people"] == 180
    assert coverage.loc["fr-87001", "status"] == "missing_home_zones"
    assert result["pairs"].iloc[0]["model_people"] == 420
    zones.data.loc[0, "weight"] = 0.5
    with pytest.raises(ValueError, match="part of a commune"):
        mobility.batch(estimate=estimate).compute()


def test_estimate_marks_no_work_distribution_unavailable():
    from mobility.activities.work.estimated_workplaces import estimate_workplaces

    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    plans = pd.DataFrame([{**scope, "demand_group_id": 1, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "home", "to": "home", "n_persons": 5., "duration": 120., "seq_step_index": 0}])
    zones = pd.DataFrame({"transport_zone_id": ["home"], "local_admin_unit_id": ["fr-87085"]})
    employment = pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])
    reference = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}), "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    result = estimate_workplaces(plans, pd.DataFrame([scope]), zones, employment, reference, ["fr-87085"])
    assert result["coverage"].iloc[0]["status"] == "no_work_distribution"
    assert pd.isna(result["pairs"].iloc[0]["model_people"])



def test_replications_are_scaled_before_averaging_and_ties_are_stable():
    from mobility.activities.work.estimated_workplaces import estimate_workplaces

    base = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "work"}
    plans = pd.DataFrame([
        {**base, "replication": 1, "demand_group_id": 1, "to": "home", "n_persons": 9., "duration": 72., "seq_step_index": 1},
        {**base, "replication": 1, "demand_group_id": 1, "to": "outside", "n_persons": 9., "duration": 72., "seq_step_index": 2},
        {**base, "replication": 2, "demand_group_id": 1, "to": "outside", "n_persons": 1., "duration": 8., "seq_step_index": 1},
    ])
    zones = pd.DataFrame({"transport_zone_id": ["home", "outside"], "local_admin_unit_id": ["fr-87085", "fr-87001"]})
    employment = pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])
    reference = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}), "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    scopes = plans[["scenario", "sensitivity_case", "day_type", "replication"]].drop_duplicates()
    result = estimate_workplaces(plans, scopes, zones, employment, reference, ["fr-87085"])
    pairs = result["pairs"].set_index("workplace")
    assert pairs.loc["fr-87085", "model_people"] == 300
    assert pairs.loc["fr-87001", "model_people"] == 300
    assert pairs.loc["fr-87085", "n_replications"] == 2
    assert pairs.loc["fr-87085", "model_share"] == 0.5


def test_unresolved_destinations_do_not_become_zero_pairs():
    from mobility.activities.work.estimated_workplaces import estimate_workplaces

    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 1}
    common = {**scope, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1, "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "home", "activity": "work"}
    plans = pd.DataFrame([{**common, "demand_group_id": 1, "to": "unknown", "n_persons": 1., "duration": 8., "seq_step_index": 1}])
    zones = pd.DataFrame({"transport_zone_id": ["home"], "local_admin_unit_id": ["fr-87085"]})
    employment = pd.DataFrame({"active_pop": [600.]}, index=["fr-87085"])
    reference = {"pairs": pd.DataFrame({"home": ["fr-87085"], "workplace": ["fr-87085"], "reference_people": [400.]}), "coverage": pd.DataFrame({"home": ["fr-87085"], "reference_people": [600.], "unresolved_people": [0.]})}
    result = estimate_workplaces(plans, pd.DataFrame([scope]), zones, employment, reference, ["fr-87085"])
    assert result["coverage"].iloc[0]["unresolved_people"] == 600
    assert pd.isna(result["pairs"].iloc[0]["model_people"])
    assert result["pairs"].iloc[0]["n_replications"] == 0
