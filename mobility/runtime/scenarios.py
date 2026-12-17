from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, PrivateAttr, model_serializer, model_validator

from mobility.runtime.assets.asset import Asset
from mobility.runtime.parameter_values import ParameterValue, SensitivityCase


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


def expand_scenarios(scenarios: list[Scenario], cases: list[SensitivityCase | None]) -> tuple[Scenario, ...]:
    """Assign stable case-first IDs to enabled scenario members."""
    definitions = {scenario.name: scenario for scenario in scenarios if scenario.enabled}
    ordered_cases = sorted(cases, key=lambda case: (case is not None, "" if case is None else case.case_id))
    return tuple(
        definitions[name]._for_case(case, index)
        for index, (case, name) in enumerate(
            (case, name) for case in ordered_cases for name in sorted(definitions)
        )
    )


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
