from mobility.activities.work.workplace_plans import prepare_activity_stops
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

def test_reference_batch_without_simulation(monkeypatch, tmp_path):
    import zipfile
    import mobility
    from mobility.runtime.assets import downloaded_file
    from mobility.activities.work.countries.france import FrenchWorkFlows

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    with pytest.raises(ValueError, match="complete"):
        FrenchUsualWorkplaces(["fr-75101"])
    downloaded = []

    def fake_download(url, path):
        if path.exists():
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        downloaded.append(url)
        if str(path).endswith(".zip"):
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("FD_MOBPRO_2019.csv",
                                 "COMMUNE;ARM;DCFLT;DCLT;TRANS;IPONDI\n87085;ZZZZZ;99999;87085;5;2.5\n")
        else:
            pd.DataFrame({"insee_id": ["99140"], "bfs_id": ["6621"]}).to_excel(path, index=False)

    monkeypatch.setattr(downloaded_file, "download_file", fake_download)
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
    assert sorted(downloaded) == sorted(source.inputs["url"] for source in FrenchWorkFlows().inputs.values())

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
    result = estimate_workplaces(prepare_activity_stops(plans, zones, "work"), pd.DataFrame([scope]), employment, reference, ["fr-87085"])
    pairs = result["pairs"].set_index("workplace")
    assert pairs.loc["fr-87085", "model_people"] == 420
    assert pairs.loc["fr-87001", "model_people"] == 180
    assert pairs.loc["fr-87085", "gap"] == 20
    replication = result["per_replication"].set_index("workplace")
    assert replication.loc["fr-87085", "reference_people"] == 400
    assert replication.loc["fr-87085", "reference_share"] == pytest.approx(400 / 600)
    assert replication.loc["fr-87085", "model_share"] == pytest.approx(0.7)
    assert replication.loc["fr-87001", "reference_people"] == 0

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
    result = estimate_workplaces(prepare_activity_stops(plans, zones, "work"), scopes, employment, reference, ["fr-87085"])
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
    result = estimate_workplaces(prepare_activity_stops(plans, zones, "work"), pd.DataFrame([scope]), employment, reference, ["fr-87085"])
    assert result["coverage"].iloc[0]["unresolved_people"] == 600
    assert pd.isna(result["pairs"].iloc[0]["model_people"])
    assert result["pairs"].iloc[0]["n_replications"] == 0
    plans.loc[0, "activity"] = "home"
    result = estimate_workplaces(prepare_activity_stops(plans, zones, "work"), pd.DataFrame([scope]), employment, reference, ["fr-87085"])
    assert result["coverage"].iloc[0]["status"] == "no_work_distribution"
    assert pd.isna(result["pairs"].iloc[0]["model_people"])

def test_default_selects_only_complete_inner_local_admin_units():
    from mobility.activities.work.estimated_workplaces import complete_inner_local_admin_units

    records = [
        ("fr-87085", True, 0.6), ("fr-87085", True, 0.4),
        ("ch-1", True, 1.0), ("ch-2", False, 1.0),
        ("fr-87001", True, 0.4), ("fr-87001", False, 0.6),
        ("fr-87002", True, 0.5),
    ]
    records.extend((f"fr-{code}", True, 1.0) for code in range(75101, 75121))
    records.extend((f"fr-{code}", code != 69389, 1.0) for code in range(69381, 69390))
    zones = pd.DataFrame(records, columns=["local_admin_unit_id", "is_inner_zone", "weight"])
    assert complete_inner_local_admin_units(zones) == ("ch-1", "fr-75056", "fr-87085")
    zones.loc[zones["local_admin_unit_id"] == "fr-75101", "is_inner_zone"] = False
    assert "fr-75056" not in complete_inner_local_admin_units(zones)
