from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, model_validator

from mobility.runtime.assets.asset import Asset
from mobility.runtime.parameter_values import ParameterValue


class Scenario(BaseModel):
    """Named scenario shown in reports and checked against parameter values."""

    model_config = ConfigDict(frozen=True)

    name: str
    title: str | None = None
    description: str | None = None
    reference: str | None = None
    enabled: bool = True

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
