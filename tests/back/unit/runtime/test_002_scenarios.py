import pytest
from pydantic import BaseModel

from mobility.runtime.parameter_values import DEFAULT_SCENARIO, ParameterValue
from mobility.runtime.scenarios import (
    Scenario,
    ScenarioParameterChange,
    collect_parameter_value_changes,
)


class ScenarioSetupParameters(BaseModel):
    speed_limit: object
    nested_values: object


def test_scenario_validates_name_and_uses_name_as_default_title():
    with pytest.raises(ValueError, match="should not be empty"):
        Scenario(name="")
    assert Scenario(name="project").display_title == "project"
    assert Scenario(name="project", title="Project").display_title == "Project"


def test_collect_parameter_value_changes_finds_values_inside_nested_objects():
    setup = ScenarioSetupParameters(
        speed_limit=ParameterValue.by_scenario(
            {DEFAULT_SCENARIO: 50, "saleve-jura": 40}
        ),
        nested_values=[
            {
                "files": ParameterValue.by_scenario_and_step(
                    {"saleve-jura": {1: ["base.zip"], 2: ["project.zip"]}}
                )
            }
        ],
    )

    changes = collect_parameter_value_changes(setup)

    assert changes == [
        ScenarioParameterChange(
            path="setup.speed_limit",
            scenario_names=("default", "saleve-jura"),
            iteration_points_by_scenario={
                "default": (1,),
                "saleve-jura": (1,),
            },
        ),
        ScenarioParameterChange(
            path="setup.nested_values[0]['files']",
            scenario_names=("saleve-jura",),
            iteration_points_by_scenario={"saleve-jura": (1, 2)},
        ),
    ]


def test_expanded_scenarios_have_case_first_ids_independent_of_declaration_order(monkeypatch):
    from mobility.runtime.parameter_values import SensitivityValue
    from mobility.trips.group_day_trips.core.group_day_trips import PopulationGroupDayTrips

    case = SensitivityValue.relative(1.0, [0.2], name="cost").cases()[0]

    monkeypatch.setattr("mobility.runtime.scenarios._collect_sensitivity_cases", lambda *args: [None, case])
    setup = object.__new__(PopulationGroupDayTrips)

    def expand(names):
        _, members = setup._prepare_scenarios([Scenario(name=name) for name in names], [], [], {})
        return [(item.scenario_id, item.name, item.sensitivity_case_id) for item in members]

    assert expand(["project", "default"]) == expand(["default", "project"]) == [
        (0, "default", "base"), (1, "project", "base"),
        (2, "default", "cost_1"), (3, "project", "cost_1"),
    ]


def test_prepare_scenarios_accepts_disabled_references_without_expanding_them():
    from mobility.runtime.scenarios import prepare_scenarios

    inputs = {"cost": ParameterValue.by_scenario(default=1, future=2)}
    declarations, variants = prepare_scenarios(
        [Scenario(name="default"), Scenario(name="future", enabled=False)], inputs,
    )
    assert [scenario.name for scenario in declarations] == ["default", "future"]
    assert [scenario.name for scenario in variants] == ["default"]


def test_scenario_identity_does_not_depend_on_cohort_id():
    from mobility.runtime.scenarios import prepare_scenarios

    inputs = {"cost": ParameterValue.by_scenario(default=1, project=2)}
    _, together = prepare_scenarios([Scenario(name="default"), Scenario(name="project")], inputs)
    project = next(variant for variant in together if variant.name == "project")
    _, alone = prepare_scenarios(
        [Scenario(name="default", enabled=False), Scenario(name="project")], inputs,
    )
    assert project.scenario_id != alone[0].scenario_id
    assert project.computational_identity() == alone[0].computational_identity()
