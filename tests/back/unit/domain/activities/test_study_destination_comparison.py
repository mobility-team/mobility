import pandas as pd
import pytest

from mobility.activities.studies.destination_comparison import compare_study_destinations


def inputs():
    scope = {"scenario": "base", "sensitivity_case": "base", "day_type": "weekday", "replication": 0}
    common = {**scope, "demand_subgroup_id": 0, "activity_seq_id": 1, "time_seq_id": 1,
              "dest_seq_id": 1, "mode_seq_id": 1, "home_zone_id": "h", "activity": "studies", "duration": 8.0, "seq_step_index": 1}
    plans = pd.DataFrame([{**common, "demand_group_id": 1, "to": "h", "n_persons": 7.0},
                          {**common, "demand_group_id": 2, "to": "o", "n_persons": 3.0}])
    zones = pd.DataFrame({"transport_zone_id": ["h", "o"], "local_admin_unit_id": ["fr-87085", "fr-87001"]})
    flows = pd.DataFrame({"local_admin_unit_id_from": ["fr-87085", "fr-87085", "fr-87001"],
                          "local_admin_unit_id_to": ["fr-87085", "fr-87001", "fr-87085"],
                          "school_type": ["1", "4", "1"], "n_students": [60.0, 40.0, 999.0]})
    return plans, pd.DataFrame([scope]), zones, flows


def test_resident_shares_include_same_and_outbound_destinations():
    plans, demand, zones, flows = inputs()
    result = compare_study_destinations(plans, demand, zones, flows, ["fr-87085"])
    pairs = result["pairs"].set_index("destination")
    assert pairs.loc["fr-87085", "model_share"] == pytest.approx(0.7)
    assert pairs.loc["fr-87085", "reference_share"] == pytest.approx(0.6)
    assert pairs.loc["fr-87085", "gap_pp"] == pytest.approx(10)
    assert pairs.loc["fr-87001", "gap_pp"] == pytest.approx(-10)
    assert result["coverage"].iloc[0]["reference_weight"] == 100


def test_unresolved_destinations_do_not_produce_gaps():
    plans, demand, zones, flows = inputs()
    plans.loc[1, "to"] = "outside"
    flows.loc[1, "local_admin_unit_id_to"] = "fr-99999"
    result = compare_study_destinations(plans, demand, zones, flows, ["fr-87085"])
    coverage = result["coverage"].iloc[0]
    assert coverage["model_unresolved"] == 3
    assert coverage["reference_unresolved"] == 40
    assert result["pairs"]["gap_pp"].isna().all()


def test_missing_home_and_no_study_are_not_zero_shares():
    plans, demand, zones, flows = inputs()
    plans = plans.iloc[0:0]
    result = compare_study_destinations(plans, demand, zones, flows, ["fr-87085", "fr-12345"])
    coverage = result["coverage"].set_index("home")
    assert coverage.loc["fr-87085", "status"] == "no_study_distribution"
    assert coverage.loc["fr-12345", "status"] == "missing_home_zones"
    assert result["pairs"]["gap_pp"].isna().all()


def test_batch_study_comparison_uses_selected_residents(monkeypatch, tmp_path):
    from types import SimpleNamespace
    import mobility
    import polars as pl
    from mobility.activities.studies import destination_comparison
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    plans, demand, zones, flows = inputs()
    zones["weight"] = 1.0
    zones["is_inner_zone"] = True

    class Fixture(InMemoryAsset):
        def __init__(self, value, name):
            self.data = value
            super().__init__({"name": name})

        def create_and_get_asset(self):
            return self.data

    zone_asset = Fixture(zones, "zones")
    builder = SimpleNamespace(
        plan_steps=lambda **kwargs: Fixture(pl.from_pandas(plans).lazy(), "plans"),
        demand_groups=lambda **kwargs: Fixture(pl.from_pandas(demand).lazy(), "demand"),
    )
    model = SimpleNamespace(_validate_model_scope=lambda: None,
                            population=SimpleNamespace(transport_zones=zone_asset),
                            _planner=SimpleNamespace(_table_builder=builder))
    monkeypatch.setattr(destination_comparison, "FrenchStudyFlows", lambda: Fixture(flows, "flows"))
    output = mobility.outputs.study_destination_comparison(model, home_local_admin_unit_ids=["fr-87085"])
    result = mobility.batch(studies=output).compute()["studies"]
    assert result["pairs"].set_index("destination").loc["fr-87085", "gap_pp"] == pytest.approx(10)
    assert result["metadata"]["source"] == "INSEE MOBSCO"


def test_replication_means_include_absent_destination_as_zero():
    plans, demand, zones, flows = inputs()
    second = plans.iloc[[0]].copy()
    second["replication"] = 1
    second["n_persons"] = 10.0
    plans = pd.concat([plans, second], ignore_index=True)
    demand = pd.concat([demand, demand.assign(replication=1)], ignore_index=True)
    result = compare_study_destinations(plans, demand, zones, flows, ["fr-87085"])
    pairs = result["pairs"].set_index("destination")
    assert pairs.loc["fr-87001", "model_share"] == pytest.approx(0.15)
    assert pairs.loc["fr-87001", "model_share_replications"] == 2


def test_unassigned_and_outside_selected_homes_are_reported():
    plans, demand, zones, flows = inputs()
    outside = plans.iloc[[0]].copy()
    outside["home_zone_id"] = "o"
    outside["demand_group_id"] = 3
    missing = outside.copy()
    missing["home_zone_id"] = "missing"
    missing["demand_group_id"] = 4
    result = compare_study_destinations(pd.concat([plans, outside, missing]), demand, zones, flows, ["fr-87085"])
    excluded = result["excluded_homes"].iloc[0]
    assert excluded["unassigned_home_weight"] == 7
    assert excluded["outside_selected_home_weight"] == 7


def test_mobsco_parser_keeps_unknown_destinations(monkeypatch, tmp_path):
    import zipfile

    import mobility
    from mobility.activities.studies.countries import france
    from mobility.runtime.assets import downloaded_file

    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    def download(url, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("FD_MOBSCO_2020.csv", "COMMUNE;DCETUF;AGEREV10;IPONDI\n87085;87085;6;2.5\n87085;;11;1.5\n")
        return path
    monkeypatch.setattr(downloaded_file, "download_file", download)
    flows = mobility.batch(flows=mobility.outputs.asset(france.FrenchStudyFlows())).compute()["flows"]
    assert flows["n_students"].sum() == 4.0
    assert flows.loc[flows["local_admin_unit_id_to"].isna(), "n_students"].sum() == 1.5


def test_empty_reference_and_no_study_return_coverage():
    plans, demand, zones, flows = inputs()
    result = compare_study_destinations(plans.iloc[:0], demand, zones, flows.iloc[:0], ["fr-87085"])
    assert result["pairs"].empty
    assert result["coverage"].iloc[0]["status"] == "no_study_distribution"
    assert pd.isna(result["coverage"].iloc[0]["reference_weight"])


def test_missing_reference_keeps_model_shares():
    plans, demand, zones, flows = inputs()
    result = compare_study_destinations(plans, demand, zones, flows.iloc[:0], ["fr-87085"])
    pairs = result["pairs"].set_index("destination")
    assert pairs.loc["fr-87085", "model_share"] == pytest.approx(0.7)
    assert pd.isna(pairs.loc["fr-87085", "reference_share"])
    assert pd.isna(pairs.loc["fr-87085", "gap_pp"])
    assert result["coverage"].iloc[0]["status"] == "missing_reference"


def test_unmodeled_reference_destinations_are_not_zero_model_shares():
    plans, demand, zones, flows = inputs()
    flows = pd.concat([flows, pd.DataFrame({"local_admin_unit_id_from": ["fr-87085"],
        "local_admin_unit_id_to": ["fr-87002"], "school_type": ["1"], "n_students": [100.0]})], ignore_index=True)
    # A represented destination with no modeled visits is a measured zero.
    zones = pd.concat([zones, pd.DataFrame({"transport_zone_id": ["z"], "local_admin_unit_id": ["fr-87003"]})], ignore_index=True)
    flows = pd.concat([flows, pd.DataFrame({"local_admin_unit_id_from": ["fr-87085"],
        "local_admin_unit_id_to": ["fr-87003"], "school_type": ["1"], "n_students": [50.0]})], ignore_index=True)
    result = compare_study_destinations(plans, demand, zones, flows, ["fr-87085"])
    pairs = result["pairs"].set_index("destination")
    assert not pairs.loc["fr-87002", "destination_in_model"]
    assert pairs.loc["fr-87002", "reference_share"] == pytest.approx(0.4)
    assert pd.isna(pairs.loc["fr-87002", "model_share"])
    assert pd.isna(pairs.loc["fr-87002", "gap_pp"])
    assert pairs.loc["fr-87003", "destination_in_model"]
    assert pairs.loc["fr-87003", "model_share"] == 0
    assert result["coverage"].iloc[0]["reference_outside_model"] == 100


def test_longest_study_stop_breaks_duration_ties_by_step():
    plans, demand, zones, flows = inputs()
    extra = plans.iloc[[0]].copy()
    extra["to"] = "o"
    extra["seq_step_index"] = 2
    result = compare_study_destinations(pd.concat([plans, extra]), demand, zones, flows, ["fr-87085"])
    assert result["pairs"].set_index("destination").loc["fr-87085", "model_share"] == pytest.approx(0.7)


def test_replication_average_keeps_unavailable_destinations_null():
    plans, demand, zones, flows = inputs()
    second = plans.iloc[[0]].copy()
    second["replication"] = 1
    second["to"] = "outside"
    plans = pd.concat([plans, second], ignore_index=True)
    demand = pd.concat([demand, demand.assign(replication=1)], ignore_index=True)
    result = compare_study_destinations(plans, demand, zones, flows, ["fr-87085"])
    pairs = result["pairs"].set_index("destination")
    assert pd.isna(pairs.loc["fr-87085", "model_share"])
    assert pairs.loc["fr-87085", "model_share_replications"] == 1
    assert pairs.loc["fr-87085", "reference_share"] == pytest.approx(0.6)
    assert pd.isna(pairs.loc["fr-87085", "gap_pp"])
