from __future__ import annotations

from dataclasses import dataclass
import warnings
from typing import Any

from pydantic import BaseModel, ConfigDict, PrivateAttr, model_serializer, model_validator

from mobility.runtime.assets.asset import Asset
from mobility.runtime.parameter_values import (
    DEFAULT_SCENARIO, ParameterValue, SensitivityCase, SensitivityValue, collect_sensitivity_values,
)


class Scenario(BaseModel):
    """Named scenario shown in reports and checked against parameter values."""

    model_config = ConfigDict(frozen=True)

    name: str
    title: str | None = None
    description: str | None = None
    reference: str | None = None
    enabled: bool = True
    _sensitivity_case: SensitivityCase | None = PrivateAttr(default=None)
    _scenario_id: int | None = PrivateAttr(default=None)

    @model_serializer(mode="wrap")
    def _serialize(self, handler, info):
        if info.context and info.context.get("asset_hash"):
            return {"member": self.computational_identity()}
        return handler(self)

    @property
    def sensitivity_case(self) -> SensitivityCase | None:
        return self._sensitivity_case

    @property
    def sensitivity_case_id(self) -> str:
        return "base" if self._sensitivity_case is None else self._sensitivity_case.case_id

    @property
    def scenario_id(self) -> int | None:
        return self._scenario_id

    def computational_identity(self) -> tuple:
        """Identity for simulation caches, independent of presentation and local ID."""
        case = self._sensitivity_case
        return (
            self.name,
            None if case is None else (
                case.case_id, case.parameter_name, case.variation_type, case.variation_value,
            ),
        )

    def _for_case(self, case: SensitivityCase | None, scenario_id: int) -> "Scenario":
        scenario = self.model_copy()
        scenario._sensitivity_case = case
        scenario._scenario_id = scenario_id
        return scenario

    @model_validator(mode="after")
    def validate_name(self) -> "Scenario":
        """Check that the scenario can be used as a stable identifier."""
        if not self.name:
            raise ValueError("Scenario.name should not be empty.")
        return self

    @property
    def display_title(self) -> str:
        """Return the title to show when no explicit title was provided."""
        return self.title or self.name


@dataclass(frozen=True)
class ScenarioParameterChange:
    """One parameter value that changes by scenario or iteration."""

    path: str
    scenario_names: tuple[str, ...]
    iteration_points_by_scenario: dict[str, tuple[int, ...]]


def collect_parameter_value_changes(value: Any) -> list[ScenarioParameterChange]:
    """Return parameter values that define scenario-specific values."""
    seen = set()
    changes: list[ScenarioParameterChange] = []

    def collect(item: Any, path: str) -> None:
        if isinstance(item, ParameterValue):
            if item.has_scenarios():
                changes.append(_change_from_parameter_value(item, path))
            return

        if isinstance(item, (Asset, BaseModel, dict, list, tuple, set)):
            item_id = id(item)
            if item_id in seen:
                return
            seen.add(item_id)

        if isinstance(item, Asset):
            collect(item.inputs, f"{path}.inputs")
            return

        if isinstance(item, BaseModel):
            for field_name in item.__class__.model_fields:
                collect(getattr(item, field_name), f"{path}.{field_name}")
            return

        if isinstance(item, dict):
            for key, dict_value in item.items():
                key_path = _format_path_part(key)
                collect(dict_value, f"{path}[{key_path}]")
            return

        if isinstance(item, (list, tuple)):
            for index, list_value in enumerate(item):
                collect(list_value, f"{path}[{index}]")
            return

        if isinstance(item, set):
            for index, set_value in enumerate(sorted(item, key=repr)):
                collect(set_value, f"{path}[{index}]")

    collect(value, "setup")
    return changes


def _change_from_parameter_value(
    value: ParameterValue,
    path: str,
) -> ScenarioParameterChange:
    scenario_names = tuple(sorted(value.scenario_names()))
    iteration_points_by_scenario = {
        scenario: tuple(sorted(points))
        for scenario, points in value.values_by_scenario.items()
        if scenario is not None
    }
    return ScenarioParameterChange(
        path=path,
        scenario_names=scenario_names,
        iteration_points_by_scenario=iteration_points_by_scenario,
    )


def _format_path_part(value: Any) -> str:
    if isinstance(value, str):
        return repr(value)
    return str(value)


def _collect_sensitivity_cases(inputs) -> list[SensitivityCase | None]:
    """Return the unique, deterministic sensitivity cases available in a setup."""
    sensitivity_values = collect_sensitivity_values(inputs)
    by_name: dict[str, SensitivityValue] = {}
    unnamed_sources = []
    for value in sensitivity_values:
        if value.name is None and not value.enabled:
            continue
        if value.name is None:
            raise ValueError(
                "An unnamed sensitivity value occurs in a parameter that does not "
                "yet provide a stable automatic name. Give it an explicit name."
            )
        if value._unnamed_source is not None:
            for source, previous_name in unnamed_sources:
                if source is value._unnamed_source and previous_name != value.name:
                    raise ValueError(
                        f"The same unnamed sensitivity value occurs at {previous_name!r} "
                        f"and {value.name!r}. Give it an explicit name to vary both together."
                    )
            unnamed_sources.append((value._unnamed_source, value.name))
        existing = by_name.get(value.name)
        if existing is None:
            by_name[value.name] = value
            continue
        if (
            existing.enabled != value.enabled
            or existing.label != value.label
            or existing.variation_type != value.variation_type
            or existing.variation_values != value.variation_values
            or existing.variation_labels != value.variation_labels
        ):
            raise ValueError(
                "SensitivityValue names should be unique unless all "
                f"settings match. Conflicting name: {value.name!r}."
            )

    cases: list[SensitivityCase | None] = [None]
    for name in sorted(by_name):
        cases.extend(by_name[name].cases())
    return cases



def prepare_scenarios(scenarios: list[Scenario] | None, inputs) -> tuple[list[Scenario], tuple[Scenario, ...]]:
    """Validate declarations and expand enabled scenarios with stable IDs."""
    if scenarios is None:
        scenarios = [Scenario(name=DEFAULT_SCENARIO, title="Reference")]
    if not isinstance(scenarios, list):
        raise TypeError("scenarios should be a list of Scenario objects or None.")
    if not all(isinstance(scenario, Scenario) for scenario in scenarios):
        raise TypeError("scenarios should contain Scenario objects.")
    if not scenarios:
        raise ValueError("At least one scenario must be declared and enabled.")
    names = [scenario.name for scenario in scenarios]
    duplicates = sorted(name for name in set(names) if names.count(name) > 1)
    if duplicates:
        raise ValueError(f"scenarios should not contain duplicate names: {duplicates}.")
    enabled = {scenario.name for scenario in scenarios if scenario.enabled}
    if not enabled:
        raise ValueError("At least one scenario must be enabled.")
    missing_references = sorted({
        scenario.reference for scenario in scenarios
        if scenario.reference is not None and scenario.reference not in names
    })
    if missing_references:
        raise ValueError(f"Scenario.reference should point to a declared scenario. Missing references: {missing_references}.")
    disabled_references = sorted({
        scenario.reference for scenario in scenarios
        if scenario.enabled and scenario.reference is not None and scenario.reference not in enabled
    })
    if disabled_references:
        raise ValueError(f"Enabled scenarios must reference enabled scenarios. Disabled references: {disabled_references}.")

    changes = collect_parameter_value_changes(inputs)
    used = {name for change in changes for name in change.scenario_names}
    undeclared = sorted(used - set(names) - {DEFAULT_SCENARIO})
    if undeclared:
        raise ValueError(f"Scenario-varying ParameterValue objects use undeclared scenarios. Missing declarations: {undeclared}.")
    unused = sorted(enabled - used - {DEFAULT_SCENARIO})
    if unused:
        warnings.warn(
            "Some declared scenarios do not change any ParameterValue in this "
            f"setup: {unused}.", stacklevel=2,
        )
    cases = _collect_sensitivity_cases(inputs)
    definitions = {scenario.name: scenario for scenario in scenarios if scenario.enabled}
    ordered_cases = sorted(cases, key=lambda case: (case is not None, "" if case is None else case.case_id))
    expanded_scenarios = tuple(
        definitions[name]._for_case(case, index)
        for index, (case, name) in enumerate(
            (case, name) for case in ordered_cases for name in sorted(definitions)
        )
    )
    return scenarios, expanded_scenarios
