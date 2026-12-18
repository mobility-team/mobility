import pytest
from batch_test_support import resolve_for_test
from dataclasses import dataclass

import pandas as pd
import polars as pl
from mobility.runtime.assets.asset import Asset
from mobility.surveys import MobilitySurveyPlans, MobilitySurveyPlanSteps, SurveyPlanAssets
from mobility.trips.group_day_trips.evaluation.trip_pattern_distribution import (
    build_trip_pattern_distribution,
)
from mobility.trips.group_day_trips.evaluation.population_weighted_plan_steps import (
    _weight_reference_observations,
    PopulationWeightedSurveyReferenceSteps,
)

@dataclass
class _SurveyParams:
    survey_name: str
    country: str


@dataclass
class _ActivityOrModeParams:
    name: str | None
    survey_ids: list[str]


class _HashableStubAsset(Asset):
    def __init__(self, *, name: str | None = None, survey_ids: list[str] | None = None, is_anchor: bool = False):
        self.name = name
        self.is_anchor = is_anchor
        super().__init__({"parameters": _ActivityOrModeParams(name=name, survey_ids=survey_ids or [])})

    def _resolve(self, resolver):
        return self

    def get_cached_hash(self):
        return self.inputs_hash


class _StubSurvey(Asset):
    def __init__(self, cached):
        self._cached = cached
        super().__init__({"parameters": _SurveyParams(survey_name="stub-survey", country="fr")})

    def _resolve(self, resolver):
        return self._cached

    def create_and_get_asset(self):
        return self._cached

    def get_cached_hash(self):
        return self.inputs_hash

    def is_update_needed(self):
        return False


class _StubStudyArea:
    def __init__(self, frame: pd.DataFrame) -> None:
        self.frame = frame

    def get(self) -> pd.DataFrame:
        return self.frame
    _get = get


class _StubPopulation(Asset):
    def __init__(self, population_groups_path: str, study_area: pd.DataFrame) -> None:
        self.population_groups_path = population_groups_path
        self.transport_zones = type(
            "StubTransportZones",
            (),
            {"study_area": _StubStudyArea(study_area)},
        )()
        super().__init__({"version": 1, "population_groups_path": population_groups_path})

    def _resolve(self, resolver):
        return {"population_groups": self.population_groups_path}

    def get_cached_hash(self):
        return self.inputs_hash
def _make_activity(name: str, survey_ids: list[str]):
    asset = _HashableStubAsset(name=name, survey_ids=survey_ids, is_anchor=(name == "home"))
    asset.name = name
    return asset


def _make_mode(name: str, survey_ids: list[str]):
    return _HashableStubAsset(name=name, survey_ids=survey_ids)


def test_survey_plan_assets_return_weighted_step_level_plans():
    survey = _StubSurvey(
        {
            "days_trip": pd.DataFrame(
                {
                    "day_id": [10, 20],
                    "day_of_week": [1, 1],
                    "pondki": [1.0, 3.0],
                    "city_category": ["urban", "urban"],
                    "csp": ["A", "A"],
                    "n_cars": [1, 1],
                }
            ),
            "short_trips": pd.DataFrame(
                {
                    "day_id": [10, 10, 20, 20],
                    "individual_id": [1, 1, 2, 2],
                    "daily_trip_index": [1, 2, 1, 2],
                    "departure_time": [8 * 3600, 17 * 3600, 8 * 3600, 17 * 3600],
                    "arrival_time": [9 * 3600, 18 * 3600, 9 * 3600, 18 * 3600],
                    "motive": ["1", "2", "1", "2"],
                    "mode_id": ["car", "walk", "car", "walk"],
                    "distance": [10.0, 10.0, 10.0, 10.0],
                }
            ),
        }
    )

    activities = [
        _make_activity("work", ["1"]),
        _make_activity("home", ["2"]),
    ]
    modes = [
        _make_mode("car", ["car"]),
        _make_mode("walk", ["walk"]),
    ]

    plan_steps_asset = MobilitySurveyPlanSteps(survey=survey, activities=activities, modes=modes)
    plan_steps = resolve_for_test(plan_steps_asset).sort(["activity_seq_id", "time_seq_id", "seq_step_index"])
    plans = resolve_for_test(MobilitySurveyPlans(plan_steps=plan_steps_asset)).sort(["activity_seq_id", "time_seq_id"])

    assert plans.select(["activity_seq_id", "time_seq_id"]).n_unique() == 1
    assert plan_steps["activity"].to_list() == ["work", "home"]
    assert plan_steps["mode"].to_list() == ["car", "walk"]
    assert plan_steps["plan_weight_mass"].to_list() == [4.0, 4.0]
    assert plans["p_plan"].to_list() == [1.0]
    assert plans["plan_weight_mass"].to_list() == [4.0]


@pytest.mark.usefixtures("internal_asset_execution")
def test_survey_plan_steps_truncate_to_ten_trips_then_force_last_trip_home():
    survey = _StubSurvey(
        {
            "days_trip": pd.DataFrame(
                {
                    "day_id": [10, 20],
                    "day_of_week": [1, 2],
                    "pondki": [1.0, 1.0],
                    "city_category": ["urban", "urban"],
                    "csp": ["A", "A"],
                    "n_cars": [1, 1],
                }
            ),
            "short_trips": pd.DataFrame(
                {
                    "day_id": [10] * 12 + [20] * 2,
                    "individual_id": [1] * 12 + [2] * 2,
                    "daily_trip_index": list(range(1, 13)) + [1, 2],
                    "departure_time": [i * 3600 for i in range(12)] + [8 * 3600, 17 * 3600],
                    "arrival_time": [(i + 0.5) * 3600 for i in range(12)] + [9 * 3600, 18 * 3600],
                    "motive": ["1"] * 12 + ["1", "1"],
                    "mode_id": ["car"] * 14,
                    "distance": [10.0] * 14,
                }
            ),
        }
    )

    activities = [
        _make_activity("work", ["1"]),
        _make_activity("home", ["2"]),
    ]
    modes = [_make_mode("car", ["car"])]

    plan_steps_asset = MobilitySurveyPlanSteps(survey=survey, activities=activities, modes=modes)
    plan_steps = plan_steps_asset._prepare_survey_plans()

    truncated_day = plan_steps.filter(pl.col("day_id") == 10).sort("seq_step_index")
    short_day = plan_steps.filter(pl.col("day_id") == 20).sort("seq_step_index")

    assert truncated_day["seq_step_index"].to_list() == list(range(1, 11))
    assert truncated_day["activity"].to_list() == ["work"] * 9 + ["home"]
    assert truncated_day["step_count"].to_list() == [10] * 10

    assert short_day["seq_step_index"].to_list() == [1, 2]
    assert short_day["activity"].to_list() == ["work", "home"]
    assert short_day["step_count"].to_list() == [2, 2]


@pytest.mark.usefixtures("internal_asset_execution")
def test_survey_plan_steps_does_not_pool_travel_time_across_respondent_days():
    survey = _StubSurvey(
        {
            "days_trip": pd.DataFrame(
                {
                    "day_id": [10, 20],
                    "day_of_week": [1, 1],
                    "pondki": [1.0, 1.0],
                    "city_category": ["urban", "urban"],
                    "csp": ["A", "A"],
                    "n_cars": [1, 1],
                }
            ),
            "short_trips": pd.DataFrame(
                {
                    "day_id": [10, 10, 20, 20],
                    "individual_id": [1, 1, 2, 2],
                    "daily_trip_index": [1, 2, 1, 2],
                    "departure_time": [1 * 3600, 12 * 3600, 1 * 3600, 12 * 3600],
                    "arrival_time": [7.5 * 3600, 18.5 * 3600, 7.5 * 3600, 18.5 * 3600],
                    "motive": ["1", "2", "1", "2"],
                    "mode_id": ["car"] * 4,
                    "distance": [10.0] * 4,
                }
            ),
        }
    )
    activities = [
        _make_activity("work", ["1"]),
        _make_activity("home", ["2"]),
    ]
    modes = [_make_mode("car", ["car"])]

    plan_steps = MobilitySurveyPlanSteps(
        survey=survey,
        activities=activities,
        modes=modes,
    )._prepare_survey_plans()

    assert plan_steps["day_id"].unique().sort().to_list() == [10, 20]
    assert (
        plan_steps.group_by("day_id")
        .agg(day_travel_time=pl.col("travel_time").sum())
        .sort("day_id")["day_travel_time"]
        .to_list()
        == [13.0, 13.0]
    )


@pytest.mark.usefixtures("internal_asset_execution")
def test_reference_mode_share_keeps_original_weights_for_identical_timed_plans(tmp_path, monkeypatch):
    monkeypatch.setenv("MOBILITY_PACKAGE_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("MOBILITY_PROJECT_DATA_FOLDER", str(tmp_path / "project"))
    survey = _StubSurvey(
        {
            "days_trip": pd.DataFrame(
                {
                    "day_id": [10, 20],
                    "day_of_week": [1, 1],
                    "pondki": [6.0, 4.0],
                    "city_category": ["urban", "urban"],
                    "csp": ["A", "A"],
                    "n_cars": [1, 1],
                }
            ),
            "short_trips": pd.DataFrame(
                {
                    "day_id": [10, 10, 20, 20],
                    "individual_id": [1, 1, 2, 2],
                    "daily_trip_index": [1, 2, 1, 2],
                    "departure_time": [8 * 3600, 17 * 3600, 8 * 3600, 17 * 3600],
                    "arrival_time": [9 * 3600, 18 * 3600, 9 * 3600, 18 * 3600],
                    "motive": ["9.91", "1.1", "9.91", "1.1"],
                    "mode_id": ["car", "car", "train", "train"],
                    "distance": [10.0, 10.0, 10.0, 10.0],
                }
            ),
        }
    )
    activities = [_make_activity("work", ["9.91"]), _make_activity("home", ["1.1"])]
    modes = [_make_mode("car", ["car"]), _make_mode("train", ["train"])]
    plan_steps_asset = MobilitySurveyPlanSteps(
        survey=survey,
        activities=activities,
        modes=modes,
    )

    sampling_steps = plan_steps_asset.create_and_get_asset()
    reference_steps = plan_steps_asset.get_reference_observations().with_columns(
        survey_name=pl.lit("test"),
        country=pl.lit("fr"),
    )
    weighted_steps = _weight_reference_observations(reference_steps)
    mode_shares = (
        weighted_steps
        .group_by("mode")
        .agg(weight=pl.col("p_plan").sum())
        .with_columns(share=pl.col("weight") / pl.col("weight").sum())
        .sort("mode")
    )

    assert reference_steps.select("activity_seq_id", "time_seq_id").n_unique() == 1
    first_trip_mode = (
        sampling_steps
        .filter(pl.col("seq_step_index") == 1)["mode"]
        .cast(pl.String)
        .to_list()
    )
    assert first_trip_mode == ["car"]
    assert sampling_steps["plan_weight_mass"].unique().to_list() == [10.0]
    assert mode_shares.select("mode").to_series().to_list() == ["car", "train"]
    assert [round(value, 6) for value in mode_shares["share"]] == [0.6, 0.4]
    reference_patterns = build_trip_pattern_distribution(
        reference_steps.lazy().with_columns(
            n_persons=pl.col("pondki"),
            activity_seq_id=pl.lit(1),
        )
    )
    assert [round(value, 6) for value in reference_patterns["probability"]] == [0.6, 0.4]

    population_groups_path = tmp_path / "population_groups.parquet"
    pl.DataFrame(
        {
            "local_admin_unit_id": ["lau1", "lau1", "lau2", "lau2", "lau3"],
            "transport_zone_id": [101, 102, 103, 104, 105],
            "socio_pro_category": ["A", "B", "A", "B", "A"],
            "weight": [100.0, 40.0, 50.0, 20.0, 10.0],
            "n_cars": [1, 1, 1, 2, 1],
        }
    ).write_parquet(population_groups_path)
    population = _StubPopulation(
        str(population_groups_path),
        pd.DataFrame(
            {
                "local_admin_unit_id": ["lau1", "lau2", "lau3"],
                "country": ["fr", "fr", "ch"],
                "urban_unit_category": ["urban", "rural", "urban"],
                "geometry": [None, None, None],
            }
        ),
    )
    survey_plan_assets = SurveyPlanAssets(
        surveys=[survey],
        activities=activities,
        modes=modes,
    )
    legacy_reference = PopulationWeightedSurveyReferenceSteps(
        population=population,
        survey_plan_assets=survey_plan_assets,
        is_weekday=True,
    )
    resolve_for_test(legacy_reference)
    assert legacy_reference.unsupported_demand_mass == 70.0
    weighted_reference = legacy_reference.full_population_reference()

    assert weighted_reference.assets_missing()
    population_weighted_steps = resolve_for_test(weighted_reference).collect()
    assert not weighted_reference.assets_missing()
    assert weighted_reference.unsupported_demand_mass == 10.0
    # The public batch output resolves coverage without requesting a simulation.
    import mobility
    from types import SimpleNamespace

    model = SimpleNamespace(
        population=population, surveys=[survey], modes=modes, activities=activities,
        day_type="weekday", _validate_model_scope=lambda: None,
        _prepare_surveys=lambda population, surveys: surveys,
    )
    def unexpected_execution(*args, **kwargs):
        raise AssertionError("Coverage must not bind routing or expand survey steps")

    for mode in modes:
        monkeypatch.setattr(mode, "bind_for_execution", unexpected_execution, raising=False)
    monkeypatch.setattr(PopulationWeightedSurveyReferenceSteps, "create_and_get_asset", unexpected_execution)
    batch = mobility.batch(coverage=mobility.outputs.survey_reference_population_coverage(model))
    assert batch.explain()["simulation"] == "No simulation is required for these outputs."
    assert batch.compute()["coverage"].to_dict(as_series=False) == {
        "home_zone_id": [101, 102, 103, 104, 105],
        "exact_match_population": [100.0, 0.0, 0.0, 0.0, 0.0],
        "fallback_population": [0.0, 40.0, 50.0, 20.0, 0.0],
        "fallback_city_population": [0.0, 0.0, 50.0, 0.0, 0.0],
        "fallback_car_ownership_population": [0.0, 40.0, 0.0, 0.0, 0.0],
        "fallback_country_population": [0.0, 0.0, 0.0, 20.0, 0.0],
        "uncovered_population": [0.0, 0.0, 0.0, 0.0, 10.0],
    }
    assert weighted_reference.population_coverage.sort("support")["n_persons"].to_list() == [100.0, 50.0, 40.0, 20.0, 10.0]
    fallback = population_weighted_steps.filter(pl.col("home_zone_id") == 103)
    assert fallback.group_by("day_id").agg(pl.col("n_persons").first()).sort("day_id")["n_persons"].to_list() == pytest.approx([30.0, 20.0])
    expanded_mode_weights = (
        population_weighted_steps
        .group_by("mode")
        .agg(weight=pl.col("n_persons").sum())
        .with_columns(share=pl.col("weight") / pl.col("weight").sum())
        .sort("mode")
    )
    assert [round(value, 6) for value in expanded_mode_weights["share"]] == [0.6, 0.4]

    # Reducing survey segments before matching must give the same values as
    # the expanded reference, including each fallback and analysis split.
    from mobility.trips.group_day_trips.results.survey_comparison import SurveyTripReference
    survey._cached["p_immobility"] = pd.DataFrame(
        {"immobility_weekday": [0.2, 0.4]}, index=pd.Index(["A", "B"], name="csp")
    )
    from mobility.trips.group_day_trips.results.assets.person_metrics import with_analysis_dimensions
    from polars.testing import assert_frame_equal
    from mobility.runtime.assets.in_memory_asset import InMemoryAsset
    from mobility.runtime.assets.resolver import asset_resolution_context

    observations, groups, levels = weighted_reference.matches._get()

    class FixtureMatches(InMemoryAsset):
        def __init__(self, covered_only=False):
            self.covered_only = covered_only
            super().__init__({"covered_only": covered_only})

        def create_and_get_asset(self):
            selected = groups.filter(pl.col("support") != "uncovered") if self.covered_only else groups
            return observations, selected, levels

    fixture_matches = FixtureMatches()

    for dimension in (None, "mode", "activity", "distance_bin", "time_bin"):
        steps = population_weighted_steps.lazy()
        steps = steps.rename({"travel_time": "time"}).with_columns(
            mobile_fraction=pl.when(pl.col("csp") == "A").then(0.8).otherwise(0.6)
        )
        steps = with_analysis_dimensions(steps, [dimension] if dimension else [])
        if dimension is None:
            steps = steps.with_columns(all_residents=pl.lit(True))
        key = dimension or "all_residents"
        expected = steps.group_by(key).agg(
            trip_count=(pl.col("n_persons") * pl.col("mobile_fraction")).sum(),
            travel_distance=(pl.col("distance") * pl.col("n_persons") * pl.col("mobile_fraction")).sum(),
            travel_time=(pl.col("time") * pl.col("n_persons") * pl.col("mobile_fraction")).sum(),
        ).collect()
        actual = resolve_for_test(SurveyTripReference(
            matches=fixture_matches, surveys=[survey], day_type="weekday", dimension=dimension,
        ))
        assert actual[1:3] == (220.0, "population_uncovered")
        assert_frame_equal(actual[0].sort(key), expected.sort(key), check_exact=False)

    # Missing rates remain unavailable; a rate of one gives valid zero trips.
    matches = FixtureMatches(covered_only=True)
    survey._cached["p_immobility"] = pd.DataFrame(
        {"immobility_weekday": [1.0, None]}, index=pd.Index(["A", "B"], name="csp")
    )
    with asset_resolution_context():
        missing = resolve_for_test(SurveyTripReference(matches=matches, surveys=[survey],
                                                        day_type="weekday", dimension=None))
    assert missing[2] == "immobility_unavailable", missing
    survey._cached["p_immobility"]["immobility_weekday"] = 1.0
    with asset_resolution_context():
        zero = resolve_for_test(SurveyTripReference(matches=matches, surveys=[survey],
                                                     day_type="weekday", dimension=None))
    assert zero[2] == "available"
    assert zero[0]["trip_count"].item() == 0.0


def test_pooled_reference_weights_count_each_day_once_across_cities():
    """Pooled days retain original weights even when days have different step counts."""
    observations = pl.DataFrame(
        {
            "survey_name": ["s"] * 4, "country": ["fr"] * 4,
            "city_category": ["urban", "urban", "town", "town"],
            "csp": ["A"] * 4, "n_cars": [1] * 4,
            "individual_id": [1, 1, 2, 3], "day_id": [10, 10, 20, 30],
            "pondki": [6.0, 6.0, 3.0, 1.0],
        }
    )
    weighted = _weight_reference_observations(observations, pool_city_categories=True)
    shares = weighted.group_by("day_id").agg(pl.col("p_plan").first()).sort("day_id")
    assert shares["p_plan"].to_list() == pytest.approx([0.6, 0.3, 0.1])
