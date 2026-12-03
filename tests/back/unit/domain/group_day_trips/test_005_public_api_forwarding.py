from mobility.group_day_trips.outputs import parameters as _test_output_declaration
import warnings
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from pydantic import BaseModel

from mobility.runtime.parameter_values import DEFAULT_SCENARIO, ParameterValue, SensitivityCase
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.scenarios import Scenario
from mobility.trips.group_day_trips import BehaviorChangePhase, BehaviorChangeScope, PopulationGroupDayTrips
from mobility.trips.group_day_trips.core.parameters import (
    GroupDayTripsActivitySequenceParameters,
    GroupDayTripsBehaviorChangeParameters,
    GroupDayTripsDestinationSequenceParameters,
    GroupDayTripsModeSequenceParameters,
    GroupDayTripsOutputParameters,
    GroupDayTripsParameters,
    GroupDayTripsPeriodParameters,
    GroupDayTripsPlanUpdateParameters,
    GroupDayTripsRunParameters,
)
from mobility.trips.group_day_trips.core import group_day_trips as group_day_trips_module


@pytest.fixture(autouse=True)
def _fake_cohort_state_fingerprint(monkeypatch):
    # These API-forwarding tests intentionally use placeholder modes and activities.
    monkeypatch.setattr(group_day_trips_module, "_cohort_state_fingerprint", lambda *args: "test-cohort")


class _FakeRun:
    removed_runs = []

    def __init__(self, *, parameters, is_weekday, enabled, survey_plan_assets, scenario=None, **kwargs):
        self.parameters = parameters
        self.is_weekday = is_weekday
        self.enabled = enabled
        self.survey_plan_assets = survey_plan_assets
        self.scenario_context = scenario if isinstance(scenario, Scenario) else Scenario(name=scenario)
        self.scenario = self.scenario_context.name
        self.replication = kwargs.get("replication")
        self.cohort_identity = kwargs.get("cohort_identity")
        sensitivity_case = self.scenario_context.sensitivity_case or kwargs.get("sensitivity_case")
        self.sensitivity_case_id = (
            "base" if sensitivity_case is None else sensitivity_case.case_id
        )
        # The coordinator identifies each run and checks its restart state.
        context_hash = f"{scenario}-{self.replication}-{is_weekday}"
        self.run_context = SimpleNamespace(inputs_hash=context_hash)
        self.iterations = SimpleNamespace(
            run_inputs_hash=context_hash,
        )
        self.iteration_state_assets = []
        base = Path("cache") / ("weekday" if is_weekday else "weekend")
        self.cache_path = {
            "plan_steps": base / "plan_steps.parquet",
            "opportunities": base / "opportunities.parquet",
            "costs": base / "costs.parquet",
            "chains": base / "chains.parquet",
            "transitions": base / "transitions.parquet",
            "demand_groups": base / "demand_groups.parquet",
        }

    def remove(self):
        self.removed_runs.append((self.scenario, self.parameters.run.seed, self.is_weekday))


class _FakeSurveyPlanAssets:
    def __init__(self, *, surveys, activities, modes):
        self.surveys = surveys
        self.activities = activities
        self.modes = modes


class _FakeSurvey:
    def __init__(self, country: str):
        self.inputs = {"parameters": SimpleNamespace(country=country)}


class _AssetBox(BaseModel):
    child: object


def _patch_group_day_trips_wrapper(monkeypatch):
    """Replace heavy grouped day-trip dependencies with small test doubles."""
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)


def _make_population(*countries: str):
    rows = [
        {
            "local_admin_unit_id": f"{country}001",
            "country": country,
        }
        for country in countries
    ]
    study_area = SimpleNamespace(get=lambda: pd.DataFrame(rows), countries=sorted(countries))
    transport_zones = SimpleNamespace(
        study_area=study_area,
        countries=sorted(countries),
        get_study_area_countries=lambda: sorted(countries),
    )
    return SimpleNamespace(transport_zones=transport_zones)


def test_group_day_trips_requires_at_least_one_output(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    inputs = {
        "population": _make_population("fr"),
        "modes": [object()],
        "activities": [object()],
        "surveys": [_FakeSurvey("fr")],
    }
    with pytest.raises(TypeError, match="outputs"):
        PopulationGroupDayTrips(**inputs)
    with pytest.raises(ValueError, match="at least one output"):
        PopulationGroupDayTrips(**inputs, outputs={})


def test_weekend_requires_weekend_simulation_to_be_enabled(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    inputs = dict(
        population=_make_population("fr"), modes=[object()], activities=[object()],
        surveys=[_FakeSurvey("fr")], outputs={"parameters": _test_output_declaration()},
        day_type="weekend",
    )
    with pytest.raises(ValueError, match="simulate_weekend=True"):
        PopulationGroupDayTrips(**inputs)
    model = PopulationGroupDayTrips(
        **inputs, parameters=GroupDayTripsParameters(
            periods=GroupDayTripsPeriodParameters(simulate_weekend=True),
        ),
    )
    assert model._cohort_run("weekend").enabled


@pytest.mark.parametrize("change", ["replace_mode", "mutate_mode", "mutate_nested_asset"])
def test_model_rejects_input_changes_after_building_a_cohort(monkeypatch, change):
    _patch_group_day_trips_wrapper(monkeypatch)
    child = InMemoryAsset({"value": 1})
    modes = [InMemoryAsset({"value": 1, "nested": _AssetBox(child=child)})]
    model = PopulationGroupDayTrips(
        population=_make_population("fr"), modes=modes, activities=[object()],
        surveys=[_FakeSurvey("fr")], outputs={"parameters": _test_output_declaration()},
    )
    model._cohort_run("weekday")
    if change == "replace_mode":
        modes[0] = InMemoryAsset({"value": 2})
    elif change == "mutate_mode":
        modes[0].inputs["value"] = 2
    else:
        child.inputs["value"] = 2
    with pytest.raises(ValueError, match="simulation scope has changed"):
        model.get()


def test_group_day_trips_wrapper_uses_explicit_nested_parameters(monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)

    wrapper = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[object()],
        activities=[object()],
        surveys=[_FakeSurvey("fr")],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(
                n_steps=4,
                n_replications=4,
                seeds=[0, 1, 3, 4],
            ),
            periods=GroupDayTripsPeriodParameters(simulate_weekend=False),
            behavior_change=GroupDayTripsBehaviorChangeParameters(
                phases=[
                    BehaviorChangePhase(start_step=2, scope=BehaviorChangeScope.MODE_REPLANNING),
                ],
            ),
            activity_sequences=GroupDayTripsActivitySequenceParameters(k_activity_sequences=5),
            destination_sequences=GroupDayTripsDestinationSequenceParameters(
                refresh_active_mode_alternatives=True,
            ),
            mode_sequences=GroupDayTripsModeSequenceParameters(use_rust_mode_sequence_search=True),
            plan_update=GroupDayTripsPlanUpdateParameters(
                n_warmup_steps=2,
                max_inactive_age=3,
                transition_revision_probability=0.4,
                transition_logit_scale=0.75,
                use_destination_shadow_prices=True,
                enable_opportunity_congestion=False,
                min_transition_utility_gain=0.1,
                min_plan_persons=2.5,
                plan_pruning_start_step=3,
                enable_transition_distance_model=True,
                transition_distance_threshold=8.0,
                transition_distance_friction=1.5,
                plan_embedding_dimension_weights=[1.0, 2.0, 3.0],
            ),
        ),
    )

    weekday_run = wrapper._cohort_run("weekday", replication=2)
    parameters = weekday_run.parameters

    assert parameters.run.n_steps == 4
    assert parameters.activity_sequences.k_activity_sequences == 5
    assert parameters.plan_update.n_warmup_steps == 2
    assert parameters.plan_update.max_inactive_age == 3
    assert parameters.destination_sequences.refresh_active_mode_alternatives is True
    assert parameters.plan_update.transition_revision_probability == 0.4
    assert parameters.plan_update.transition_logit_scale == 0.75
    assert parameters.plan_update.use_destination_shadow_prices is True
    assert parameters.plan_update.enable_opportunity_congestion is False
    assert parameters.plan_update.min_transition_utility_gain == 0.1
    assert parameters.plan_update.min_plan_persons == 2.5
    assert parameters.plan_update.plan_pruning_start_step == 3
    assert parameters.run.n_replications == 1
    assert parameters.run.seeds is None
    assert parameters.mode_sequences.use_rust_mode_sequence_search is True
    assert parameters.plan_update.enable_transition_distance_model is True
    assert parameters.plan_update.transition_distance_threshold == 8.0
    assert parameters.plan_update.transition_distance_friction == 1.5
    assert parameters.plan_update.plan_embedding_dimension_weights == [1.0, 2.0, 3.0]
    assert parameters.behavior_change.phases == [
        BehaviorChangePhase(start_step=2, scope=BehaviorChangeScope.MODE_REPLANNING)
    ]
    assert [survey.inputs["parameters"].country for survey in weekday_run.survey_plan_assets.surveys] == ["fr"]
    assert weekday_run.replication == 2
    assert weekday_run.parameters.outputs.checkpoint_each_step is False


def test_group_day_trips_wrapper_raises_when_population_country_has_no_matching_survey(monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)

    with pytest.raises(ValueError, match="Missing survey coverage for: be"):
        PopulationGroupDayTrips(
            outputs={"parameters": _test_output_declaration()},
            population=_make_population("fr", "be"),
            modes=[object()],
            activities=[object()],
            surveys=[_FakeSurvey("fr")],
        )


def test_group_day_trips_wrapper_warns_when_some_surveys_will_not_be_used(monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        wrapper = PopulationGroupDayTrips(
            outputs={"parameters": _test_output_declaration()},
            population=_make_population("fr"),
            modes=[object()],
            activities=[object()],
            surveys=[_FakeSurvey("fr"), _FakeSurvey("be")],
        )

    assert len(caught) == 1
    assert "will not be used" in str(caught[0].message)
    weekday_run = wrapper._cohort_run("weekday")
    assert [survey.inputs["parameters"].country for survey in weekday_run.survey_plan_assets.surveys] == ["fr"]


def test_group_day_trips_wrapper_forwards_opt_in_iteration_checkpoints(monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)

    wrapper = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[object()],
        activities=[object()],
        surveys=[_FakeSurvey("fr")],
        parameters=GroupDayTripsParameters(
            periods=GroupDayTripsPeriodParameters(simulate_weekend=True),
            outputs=GroupDayTripsOutputParameters(checkpoint_each_step=True),
        ),
    )

    weekday_run = wrapper._cohort_run("weekday")

    assert weekday_run.parameters.outputs.checkpoint_each_step is True


def test_parameters_seed_for_replication_uses_default_run_index_seeds():
    parameters = GroupDayTripsRunParameters(n_replications=3)

    assert parameters.seed_for_replication(0) == 0
    assert parameters.seed_for_replication(1) == 1
    assert parameters.seed_for_replication(2) == 2


def test_parameters_seed_for_replication_uses_explicit_seeds():
    parameters = GroupDayTripsRunParameters(n_replications=4, seeds=[0, 1, 3, 4])

    assert parameters.seed_for_replication(0) == 0
    assert parameters.seed_for_replication(2) == 3
    assert parameters.seed_for_replication(3) == 4


def test_parameters_for_replication_returns_single_replication_parameters():
    parameters = GroupDayTripsRunParameters(n_replications=4, seeds=[0, 1, 3, 4])

    replication_parameters = parameters.with_replication(2)

    assert replication_parameters.seed == 3
    assert replication_parameters.n_replications == 1
    assert replication_parameters.seeds is None


def test_parameters_raise_when_replication_seed_count_does_not_match():
    with pytest.raises(ValueError, match="one seed per replication"):
        GroupDayTripsRunParameters(n_replications=2, seeds=[0])


def test_group_day_trips_warns_about_behavior_phase_after_final_step(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    with pytest.warns(UserWarning, match="starts at step 3.*final simulation step 2"):
        PopulationGroupDayTrips(
            population=_make_population("fr"), modes=[object()], activities=[object()],
            surveys=[_FakeSurvey("fr")], outputs={"parameters": _test_output_declaration()},
            parameters=GroupDayTripsParameters(
                run=GroupDayTripsRunParameters(n_steps=2),
                behavior_change=GroupDayTripsBehaviorChangeParameters(phases=[
                    BehaviorChangePhase(start_step=3, scope=BehaviorChangeScope.MODE_REPLANNING),
                ]),
            ),
        )


@pytest.mark.parametrize(
    ("scenarios", "error", "message"),
    [
        ([], ValueError, "At least one"),
        ([Scenario(name="off", enabled=False)], ValueError, "enabled"),
        ([Scenario(name="same"), Scenario(name="same")], ValueError, "duplicate"),
        ([Scenario(name="project", reference="missing")], ValueError, "Missing references"),
        ([Scenario(name="off", enabled=False), Scenario(name="project", reference="off")],
         ValueError, "Disabled references"),
        (["project"], TypeError, "Scenario objects"),
    ],
)
def test_scenario_list_validation(monkeypatch, scenarios, error, message):
    _patch_group_day_trips_wrapper(monkeypatch)
    with pytest.raises(error, match=message):
        PopulationGroupDayTrips(
            population=_make_population("fr"), modes=[object()], activities=[object()],
            surveys=[_FakeSurvey("fr")], scenarios=scenarios,
            outputs={"parameters": _test_output_declaration()},
        )


def test_group_day_trips_documents_scenarios_and_changes(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        wrapper = PopulationGroupDayTrips(
            outputs={"parameters": _test_output_declaration()},
            population=_make_population("fr"),
            modes=[
                ParameterValue.by_scenario_and_step(
                    default="base",
                    saleve_jura={
                        1: "base",
                        5: "project",
                    },
                )
            ],
            activities=[object()],
            surveys=[_FakeSurvey("fr")],
            parameters=GroupDayTripsParameters(
                run=GroupDayTripsRunParameters(n_steps=4),
            ),
            scenarios=[
                Scenario(name="default"),
                Scenario(
                    name="saleve_jura",
                    title="Saleve-Jura RER",
                    description="Adds the Saleve-Jura RER service from iteration 5.",
                    reference="default",
                )
            ],
        )

    assert wrapper.scenarios == ["default", "saleve_jura"]
    assert wrapper.scenario_definitions["saleve_jura"].display_title == "Saleve-Jura RER"
    assert "Scenario 'saleve_jura' changes setup['modes'][0] at steps [5]" in str(caught[0].message)



def test_group_day_trips_rejects_undeclared_parameter_scenario(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    with pytest.raises(ValueError, match="saleve_jura"):
        wrapper = PopulationGroupDayTrips(
            outputs={"parameters": _test_output_declaration()},
            population=_make_population("fr"),
            modes=[ParameterValue.by_scenario(default="base", saleve_jura="project")],
            activities=[object()], surveys=[_FakeSurvey("fr")],
        )


def test_group_day_trips_warns_when_declared_scenario_changes_nothing(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        PopulationGroupDayTrips(
            outputs={"parameters": _test_output_declaration()},
            population=_make_population("fr"),
            modes=[object()],
            activities=[object()],
            surveys=[_FakeSurvey("fr")],
            scenarios=[Scenario(name="unused_project")],
        )

    assert "do not change any ParameterValue" in str(caught[0].message)
    assert "unused_project" in str(caught[0].message)


def test_group_day_trips_rejects_unknown_requested_scenario(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    wrapper = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[object()],
        activities=[object()],
        surveys=[_FakeSurvey("fr")],
    )

    with pytest.raises(ValueError, match="not part of this simulation"):
        wrapper._cohort_run("weekday", scenario="typo")


def test_group_day_trips_run_can_select_scenario_and_replication(monkeypatch):
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)

    wrapper = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[ParameterValue.by_scenario(baseline="base", saleve_jura="project")],
        activities=[object()],
        surveys=[_FakeSurvey("fr")],
        scenarios=[
            Scenario(name="baseline"),
            Scenario(name="saleve_jura"),
        ],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(n_replications=4, seeds=[0, 1, 3, 4]),
        ),
    )

    default_run = wrapper._cohort_run("weekday", scenario="baseline", replication=2)

    weekday_run = wrapper._cohort_run("weekday", scenario="saleve_jura", replication=2)

    assert default_run.scenario == "baseline"
    assert weekday_run.parameters.run.seed == 3
    assert weekday_run.parameters.run.n_replications == 1
    assert weekday_run.parameters.run.seeds is None
    assert weekday_run.scenario == "saleve_jura"


def test_cohort_builds_scenarios_and_sensitivities_in_each_seed(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    monkeypatch.setattr(
        _FakeRun, "parameters_dataframe",
        lambda self, recursive=True: pd.DataFrame({"parameter": ["test"], "value": [1]}),
        raising=False,
    )
    case = SensitivityCase(case_id="car_cost_1", parameter_name="car_cost", variation_value=2.0)
    monkeypatch.setattr(PopulationGroupDayTrips, "_collect_sensitivity_cases", lambda self: [None, case])
    setup = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[ParameterValue.by_scenario(default=1.0, project=2.0)],
        activities=[object()], surveys=[_FakeSurvey("fr")],
        scenarios=[Scenario(name="default"), Scenario(name="project")],
        parameters=GroupDayTripsParameters(run=GroupDayTripsRunParameters(n_replications=2, seeds=[12, 34])),
    )
    contexts = setup.run_contexts
    assert len(contexts) == 8
    contexts.pop()
    assert len(setup.run_contexts) == 8

    input_state = PopulationGroupDayTrips._input_state
    checks = []

    def count_input_check(model):
        checks.append(True)
        return input_state(model)

    monkeypatch.setattr(PopulationGroupDayTrips, "_input_state", count_input_check)
    assert setup.explain()["cohort_member_count"] == 8
    assert len(checks) == 1
    assert len(setup.get()["parameters"]) == 8
    assert len(checks) == 2
    first = setup._cohort_run("weekday", scenario="default", replication=0)
    project = setup._cohort_run("weekday", scenario="project", replication=0)
    second = setup._cohort_run("weekday", scenario="default", replication=1)
    assert first.coordinated_run_asset is project.coordinated_run_asset
    assert first.coordinated_run_asset is not second.coordinated_run_asset
    assert len(first.coordinated_run_asset.runs) == 4
    assert {run.sensitivity_case_id for run in first.coordinated_run_asset.runs.values()} == {"base", "car_cost_1"}
    for legacy_name in ("run", "experiment", "results", "sensitivity"):
        assert not hasattr(setup, legacy_name)

    def failed_request(requests):
        raise RuntimeError("request failed")

    monkeypatch.setattr(setup, "_execute_requests", failed_request)
    with pytest.raises(RuntimeError, match="request failed"):
        setup.get()
    setup.parameters.run.n_steps += 1
    with pytest.raises(ValueError, match="simulation scope has changed"):
        setup.explain()


def test_disabled_scenario_is_declared_but_does_not_run(monkeypatch):
    _patch_group_day_trips_wrapper(monkeypatch)
    setup = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[ParameterValue.by_scenario(default=1.0, project=2.0, future=3.0)],
        activities=[object()], surveys=[_FakeSurvey("fr")],
        scenarios=[
            Scenario(name="default"), Scenario(name="project", reference="default"),
            Scenario(name="future", reference="default", enabled=False),
        ],
    )
    assert list(setup.scenario_definitions) == ["default", "project", "future"]
    assert setup.scenarios == ["default", "project"]
    assert {context.scenario for context in setup.run_contexts} == {"default", "project"}
    with pytest.raises(ValueError, match="not part of this simulation"):
        setup._cohort_run("weekday", scenario="future")


def test_group_day_trips_remove_clears_all_known_scenario_replications(monkeypatch):
    _FakeRun.removed_runs = []
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_modes", lambda self, modes: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_activities", lambda self, activities: None)
    monkeypatch.setattr(PopulationGroupDayTrips, "_validate_surveys", lambda self, surveys: None)
    monkeypatch.setattr(group_day_trips_module, "Run", _FakeRun)
    monkeypatch.setattr(group_day_trips_module, "TransportCosts", lambda modes: SimpleNamespace(modes=modes))
    monkeypatch.setattr(group_day_trips_module, "SurveyPlanAssets", _FakeSurveyPlanAssets)

    wrapper = PopulationGroupDayTrips(
        outputs={"parameters": _test_output_declaration()},
        population=_make_population("fr"),
        modes=[ParameterValue.by_scenario(default="base", saleve_jura="project")],
        activities=[object()],
        surveys=[_FakeSurvey("fr")],
        scenarios=[Scenario(name="default"), Scenario(name="saleve_jura")],
        parameters=GroupDayTripsParameters(
            run=GroupDayTripsRunParameters(n_replications=2, seeds=[0, 10]),
            periods=GroupDayTripsPeriodParameters(simulate_weekend=True),
        ),
    )

    wrapper.remove()

    assert set(_FakeRun.removed_runs) == {
        ("default", 0, True),
        ("default", 10, True),
        ("saleve_jura", 0, True),
        ("saleve_jura", 10, True),
    }
