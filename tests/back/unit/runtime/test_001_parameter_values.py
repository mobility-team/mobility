from mobility.runtime.scenarios import _collect_sensitivity_cases
import pytest
from types import SimpleNamespace

from mobility.runtime.parameter_values import (
    ParameterValue,
    SensitivityCase,
    SensitivityValue,
    bind_sensitivity_names,
    resolve_parameter_values,
)
from mobility.runtime.scenarios import Scenario
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.transport.costs.parameters.generalized_cost_parameters import GeneralizedCostParameters
from mobility.transport.costs.path.path_generalized_cost import PathGeneralizedCost
from mobility.activities.home import HomeActivity
from mobility.trips.group_day_trips.core.group_day_trips import PopulationGroupDayTrips
from mobility.runtime.population_segments import (
    PopulationSegment,
    resolve_population_segment_values,
)


def test_parameter_value_accepts_scenario_mapping_with_non_identifier_names():
    value = ParameterValue.by_scenario(
        {
            "default": 1.0,
            "saleve-jura": 2.0,
        }
    )

    assert resolve_parameter_values(value) == 1.0
    assert resolve_parameter_values(value, scenario="saleve-jura") == 2.0


def test_parameter_value_can_be_read_at_a_simulation_step():
    value = ParameterValue.by_step({1: "base", 3: "changed"})
    assert value.at(step=2) == "base"
    assert value.at(step=3) == "changed"


def test_parameter_value_accepts_scenario_iteration_mapping():
    value = ParameterValue.by_scenario_and_step(
        {
            "default": {1: ["base.zip"]},
            "saleve-jura": {
                1: ["base.zip"],
                3: ["base.zip", "project.zip"],
            },
        }
    )

    assert resolve_parameter_values(value, scenario="saleve-jura", iteration=1) == [
        "base.zip"
    ]
    assert resolve_parameter_values(value, scenario="saleve-jura", iteration=3) == [
        "base.zip",
        "project.zip",
    ]


def test_parameter_value_uses_explicit_default_for_other_scenarios():
    value = ParameterValue.by_scenario(default=0.0, carbon_tax=0.12)

    assert resolve_parameter_values(value, scenario="ljls") == 0.0
    assert resolve_parameter_values(value, scenario="carbon_tax") == 0.12


def test_parameter_value_uses_explicit_default_iterations_for_other_scenarios():
    value = ParameterValue.by_scenario_and_step(
        default=0.0,
        carbon_tax={1: 0.0, 5: 0.12},
    )

    assert resolve_parameter_values(value, scenario="ljls", iteration=1) == 0.0
    assert resolve_parameter_values(value, scenario="ljls", iteration=5) == 0.0
    assert resolve_parameter_values(value, scenario="carbon_tax", iteration=5) == 0.12


def test_parameter_value_returns_deep_copied_mutable_values():
    value = ParameterValue.constant({"files": ["base.zip"]})

    first = resolve_parameter_values(value)
    first["files"].append("project.zip")

    second = resolve_parameter_values(value)

    assert second == {"files": ["base.zip"]}


def test_parameter_value_requires_at_least_one_scenario():
    with pytest.raises(ValueError, match="needs at least one scenario"):
        ParameterValue.by_scenario()


def test_sensitivity_value_resolves_to_base_value_without_case():
    value = SensitivityValue.relative(
        3.0,
        changes=[-0.2, 0.2],
        name="cost_constant",
    )

    assert resolve_parameter_values(value) == 3.0


def test_sensitivity_value_applies_matching_relative_case():
    value = SensitivityValue.relative(
        3.0,
        changes=[-0.2, 0.2],
        name="cost_constant",
    )
    case = value.cases()[1]

    assert resolve_parameter_values(value, scenario=Scenario(name="default")._for_case(case, 0)) == pytest.approx(3.6)


def test_unnamed_sensitivity_uses_its_mode_parameter_path():
    sensitivity = SensitivityValue.relative(3.0, changes=[-0.2, 0.2])
    params = GeneralizedCostParameters(cost_constant=sensitivity)
    cost = PathGeneralizedCost(InMemoryAsset({}), params, mode_name="car")
    bound = cost.inputs["parameters"].cost_constant

    assert sensitivity.name is None
    assert bound.name == "car.generalized_cost.cost_constant"
    assert bound.cases()[0].parameter_label == "Car · cost constant"
    assert bound.cases()[0].variation_label == "-20%"
    resolved = cost.for_iteration(1, travel_costs=cost.inputs["travel_costs"], scenario=Scenario(name="default")._for_case(bound.cases()[0], 0))
    assert resolved.inputs["parameters"].cost_constant == pytest.approx(2.4)


def test_scenario_specific_values_share_the_same_logical_parameter_name():
    value = ParameterValue.by_scenario(
        default=SensitivityValue.relative(3.0, [-0.2]),
        project=SensitivityValue.relative(4.0, [-0.2]),
    )
    bound = bind_sensitivity_names(value, "car.generalized_cost.cost_constant")
    default = bound.values_by_scenario["default"][1]
    project = bound.values_by_scenario["project"][1]
    assert default.name == project.name == "car.generalized_cost.cost_constant"
    assert resolve_parameter_values(bound, scenario=Scenario(name="project")._for_case(default.cases()[0], 0)) == pytest.approx(3.2)


def test_unnamed_sensitivity_in_sequence_needs_an_explicit_name():
    with pytest.raises(ValueError, match="in a sequence"):
        bind_sensitivity_names([SensitivityValue.relative(1.0, [0.2])], "mode.parameters")


def test_reused_unnamed_sensitivity_requires_a_linking_name():
    value = SensitivityValue.relative(1.0, [0.2])
    parameters = GeneralizedCostParameters(cost_constant=value, cost_of_distance=value)
    with pytest.raises(ValueError, match="same unnamed sensitivity"):
        bind_sensitivity_names(parameters, "car.generalized_cost")


def test_unnamed_sensitivity_reused_in_two_owners_requires_a_name():
    value = SensitivityValue.relative(1.0, [0.2])
    first = bind_sensitivity_names(value, "car.generalized_cost.cost_constant")
    second = bind_sensitivity_names(value, "walk.generalized_cost.cost_constant")
    setup = SimpleNamespace(modes=[first, second], activities=[], parameters={})
    with pytest.raises(ValueError, match="same unnamed sensitivity"):
        _collect_sensitivity_cases({"modes": setup.modes, "activities": setup.activities, "parameters": setup.parameters})


def test_automatic_sensitivity_identity_does_not_depend_on_python_object_identity():
    first = bind_sensitivity_names(SensitivityValue.relative(1.0, [0.2]), "car.cost")
    second = bind_sensitivity_names(SensitivityValue.relative(1.0, [0.2]), "car.cost")
    assert first._unnamed_source is not second._unnamed_source
    assert hash_inputs({"value": first}) == hash_inputs({"value": second})


def test_home_stay_value_and_its_legacy_alias_share_one_sensitivity():
    home = HomeActivity(value_of_time_stay_home=SensitivityValue.relative(2.0, [0.2]))
    parameters = home.inputs["parameters"]
    sensitivity = parameters.value_of_time_stay_home
    assert sensitivity.name == "activity.home.value_of_time_stay_home"
    assert parameters.value_of_time_v2.name == sensitivity.name
    resolved = home.get_parameters_for_iteration(1, scenario=Scenario(name="default")._for_case(sensitivity.cases()[0], 0))
    assert resolved.value_of_time_stay_home == pytest.approx(2.4)
    assert resolved.value_of_time_v2 == pytest.approx(2.4)


def test_sensitivity_display_labels_do_not_change_asset_identity():
    first = SensitivityValue.relative(3.0, [-0.2], name="car.cost", label="Car", labels=["Low"])
    second = SensitivityValue.relative(3.0, [-0.2], name="car.cost", label="Driving", labels=["Reduced"])
    changed = SensitivityValue.relative(3.0, [-0.3], name="car.cost", label="Car")
    first_params = GeneralizedCostParameters(cost_constant=first)
    second_params = GeneralizedCostParameters(cost_constant=second)
    assert hash_inputs({"parameters": first_params}) == hash_inputs({"parameters": second_params})
    assert hash_inputs({"parameter": ParameterValue.by_scenario(default=first)}) == hash_inputs(
        {"parameter": ParameterValue.by_scenario(default=second)}
    )
    assert hash_inputs({"case": first.cases()[0]}) == hash_inputs({"case": second.cases()[0]})
    assert hash_inputs({"parameters": first_params}) != hash_inputs({"parameters": GeneralizedCostParameters(cost_constant=changed)})
    assert first.model_dump()["label"] == "Car"


def test_sensitivity_value_ignores_non_matching_case():
    value = SensitivityValue.absolute(
        3.0,
        changes=[-1.0, 1.0],
        name="cost_constant",
    )
    other_case = SensitivityCase(
        case_id="other_1",
        parameter_name="other",
        variation_type="absolute",
        variation_value=10.0,
    )

    assert resolve_parameter_values(value, scenario=Scenario(name="default")._for_case(other_case, 0)) == 3.0


def test_sensitivity_value_rejects_wrapping_parameter_value():
    with pytest.raises(ValueError, match="inside the relevant ParameterValue"):
        SensitivityValue.relative(
            ParameterValue.by_scenario(default=1.0, carbon_tax=2.0),
            changes=[-0.2, 0.2],
            name="carbon_tax",
        )


def test_sensitivity_value_inside_scenario_iteration_value():
    value = ParameterValue.by_scenario_and_step(
        default=0.0,
        carbon_tax={
            1: 0.0,
            5: SensitivityValue.relative(
                0.12,
                changes=[-0.2, 0.2],
                name="pt_carbon_tax",
                label="PT carbon tax",
            ),
        },
    )
    case = value.values_by_scenario["carbon_tax"][5].cases()[1]

    assert resolve_parameter_values(value, scenario="carbon_tax", iteration=1) == 0.0
    assert resolve_parameter_values(value, scenario="carbon_tax", iteration=5) == 0.12
    assert resolve_parameter_values(
        value,
        scenario=Scenario(name="carbon_tax")._for_case(case, 0),
        iteration=5,
    ) == pytest.approx(0.144)


def test_population_segment_value_composes_with_iteration_values():
    value = ParameterValue.by_population_segment(
        default=ParameterValue.by_step({1: 1.0, 5: 1.2}),
        segment_values={
            "localist_pupils": ParameterValue.by_scenario(
                default=2.0,
                school_policy=2.5,
            )
        },
    )
    resolved = resolve_parameter_values(
        value,
        scenario="school_policy",
        iteration=5,
    )

    assert resolve_population_segment_values(
        resolved,
        memberships=set(),
        segments=[
            PopulationSegment(name="localist_pupils", csp="8a", share=0.3)
        ],
    ) == 1.2
    assert resolve_population_segment_values(
        resolved,
        memberships={"localist_pupils"},
        segments=[
            PopulationSegment(name="localist_pupils", csp="8a", share=0.3)
        ],
    ) == 2.5


def test_most_specific_population_segment_value_wins():
    segments = [
        PopulationSegment(name="pupils", csp=["8a", "8b"]),
        PopulationSegment(name="csp_8a", csp="8a"),
        PopulationSegment(name="zone_30_pupils", csp="8a", home_zone_id=30),
    ]
    value = ParameterValue.by_population_segment(
        default=1.0,
        segment_values={
            "pupils": 2.0,
            "csp_8a": 3.0,
            "zone_30_pupils": 4.0,
        },
    )

    assert resolve_population_segment_values(
        value,
        memberships={segment.name for segment in segments},
        segments=segments,
    ) == 4.0


def test_incomparable_population_segment_values_are_rejected():
    segments = [
        PopulationSegment(name="pupils", csp="8a"),
        PopulationSegment(name="zone_30", home_zone_id=30),
    ]
    value = ParameterValue.by_population_segment(
        default=1.0,
        segment_values={"pupils": 2.0, "zone_30": 3.0},
    )

    with pytest.raises(ValueError, match="ambiguous"):
        resolve_population_segment_values(
            value,
            memberships={"pupils", "zone_30"},
            segments=segments,
        )


def test_population_segment_value_rejects_unknown_segment_name():
    value = ParameterValue.by_population_segment(
        default=1.0,
        segment_values={"missing": 2.0},
    )

    with pytest.raises(ValueError, match="undefined population segments: missing"):
        resolve_population_segment_values(
            value,
            memberships=set(),
            segments=[PopulationSegment(name="pupils", csp="8a")],
        )


def test_partial_share_value_is_more_specific_than_its_full_segment():
    segments = [
        PopulationSegment(name="pupils", csp="8a"),
        PopulationSegment(name="localist_pupils", csp="8a", share=0.3),
    ]
    value = ParameterValue.by_population_segment(
        default=1.0,
        segment_values={"pupils": 2.0, "localist_pupils": 3.0},
    )

    assert resolve_population_segment_values(
        value,
        memberships={"pupils", "localist_pupils"},
        segments=segments,
    ) == 3.0


def test_scenario_context_selects_step_before_sensitivity_and_disabled_is_plain():
    from mobility.runtime.scenarios import Scenario

    sensitivity = SensitivityValue.relative(4.0, [0.5], name="cost")
    case = sensitivity.cases()[0]
    context = Scenario(name="project")._for_case(case, 7)
    parameter = ParameterValue.by_scenario_and_step({
        "default": {1: 1.0},
        "project": {1: 2.0, 3: sensitivity, 5: SensitivityValue.relative(8.0, [0.5], name="other")},
    })
    assert resolve_parameter_values(parameter, scenario=context, iteration=1) == 2.0
    assert resolve_parameter_values(parameter, scenario=context, iteration=3) == 6.0
    assert resolve_parameter_values(parameter, scenario=context, iteration=5) == 8.0
    disabled = SensitivityValue.relative(4.0, [0.5], name="cost", enabled=False)
    assert disabled.cases() == []
    assert resolve_parameter_values(disabled, scenario=context) == 4.0
    assert disabled.model_copy(update={"enabled": True}).cases()[0].case_id == case.case_id


def test_scenario_member_hash_excludes_labels_and_id_but_includes_full_case():
    from mobility.runtime.scenarios import Scenario

    value = SensitivityValue.relative(4.0, [0.5], name="cost", label="Cost", labels=["High"])
    changed_label = SensitivityValue.relative(4.0, [0.5], name="cost", label="Price", labels=["More"])
    changed_value = SensitivityValue.relative(4.0, [0.7], name="cost")
    first = Scenario(name="project", title="Project")._for_case(value.cases()[0], 1)
    same = Scenario(name="project", title="Plan")._for_case(changed_label.cases()[0], 9)
    changed = Scenario(name="project", title="Project")._for_case(changed_value.cases()[0], 1)
    assert hash_inputs({"member": first}) == hash_inputs({"member": same})
    assert hash_inputs({"member": first}) != hash_inputs({"member": changed})


def test_conflicting_enabled_settings_for_same_sensitivity_name_are_rejected():
    values = [SensitivityValue.relative(1.0, [0.2], name="cost"),
              SensitivityValue.relative(1.0, [0.2], name="cost", enabled=False)]
    setup = SimpleNamespace(modes=values, activities=[], parameters={})
    with pytest.raises(ValueError, match="Conflicting name"):
        _collect_sensitivity_cases({"modes": setup.modes, "activities": setup.activities, "parameters": setup.parameters})


def test_disabled_unnamed_sensitivity_can_be_reused_across_fields():
    value = SensitivityValue.relative(1.0, [0.2], enabled=False)
    parameters = GeneralizedCostParameters(cost_constant=value, cost_of_distance=value)
    cost = PathGeneralizedCost(InMemoryAsset({}), parameters, mode_name="car")
    bound = cost.inputs["parameters"]
    assert bound.cost_constant.name is None and bound.cost_of_distance.name is None
    resolved = cost.for_iteration(1, travel_costs=cost.inputs["travel_costs"])
    assert resolved.inputs["parameters"].cost_constant == 1.0
    assert resolved.inputs["parameters"].cost_of_distance == 1.0


def test_disabled_unnamed_sensitivity_can_occur_in_sequences():
    value = SensitivityValue.relative(1.0, [0.2], enabled=False)
    bound = bind_sensitivity_names([value, value], "parameters")
    assert resolve_parameter_values(bound) == [1.0, 1.0]
