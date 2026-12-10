"""Output declarations for a shared Mobility execution batch."""

from dataclasses import dataclass
from typing import Any, Callable

import polars as pl

from mobility.runtime.assets.asset import Asset
from mobility.transport.costs.transport_costs import TransportCosts
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.assets.scoped_tables import ScopedRunTable


@dataclass(frozen=True, eq=False)
class Output:
    """A result requested from a configured model or another output."""

    kind: str
    model: Any = None
    options: dict | None = None
    source: "Output | None" = None
    transform: Callable | None = None

    def bind(self):
        """Return this output's planner request and direct transport assets."""
        return None, None, ()

    def project(self, value):
        """Return the requested view of a computed value."""
        return value

    def resolve(self, assets):
        """Resolve direct asset inputs for this output."""
        raise NotImplementedError

    def _validate_model(self):
        self.model._validate_model_scope()
        scenario = self.options["scenario"]
        if scenario is not None and scenario not in self.model.scenarios:
            raise ValueError(f"Unknown configured scenario {scenario!r}.")
        return scenario


class MetricOutput(Output):
    """A metric depending on a grouped day-trip simulation."""

    def bind(self):
        scenario = self._validate_model()
        options = dict(self.options)
        options["scenarios"] = options.pop("scenario")
        request = getattr(self.model._planner._metric_builder, self.kind)(**options)
        return self.model._planner, request, ()


class TableOutput(Output):
    """A transient table over selected members of a simulation cohort."""

    def bind(self):
        scenario = self._validate_model()
        options = dict(self.options)
        options.pop("scenario")
        columns = options.get("columns")
        if scenario is not None and columns is not None and "scenario" not in columns:
            options["columns"] = [*columns, "scenario"]
        return self.model._planner, getattr(self.model._planner._table_builder, self.kind)(**options), ()

    def project(self, value):
        scenario = self.options["scenario"]
        if scenario is not None:
            value = value.filter(pl.col("scenario") == scenario)
            if self.options["columns"] is not None:
                value = value.select(self.options["columns"])
        return value


class TransportCostsOutput(Output):
    """Free-flow costs, independent of simulation advancement."""

    def bind(self):
        scenario = self._validate_model()
        step = self.options["steps"]
        if not isinstance(step, int) or isinstance(step, bool) or step < 1:
            raise ValueError("Transport costs need a positive integer step.")
        variants = [item for item in self.model.expanded_scenarios
                    if scenario is None or item.name == scenario]
        costs = getattr(self.model, "_transport_costs", None)
        if costs is None:
            costs = TransportCosts(self.model.modes)
        return None, None, tuple((variant, costs.for_iteration(step, scenario=variant))
                                 for variant in variants)

    def resolve(self, assets):
        return pl.concat([
            asset.get().with_columns(
                pl.lit(variant.name).alias("scenario"),
                pl.lit(variant.sensitivity_case_id).alias("sensitivity_case"),
            ) for variant, asset in assets
        ], how="diagonal")


class AssetOutput(Output):
    """An independently resolvable Mobility asset."""

    def bind(self):
        value = self.options["asset"]
        if isinstance(value, (Metric, ScopedRunTable)) and value.results is not None:
            return value.results, value, ()
        return None, None, ((None, value),)

    def resolve(self, assets):
        return assets[0][1].get()


def trip_count(model, *, scenario=None, steps="last", **options):
    """Count trips for a selected scenario and simulation step."""
    return MetricOutput("trip_count", model, {"scenario": scenario, "steps": steps, **options})


def travel_time(model, *, scenario=None, steps="last", **options):
    """Calculate travel time for a selected scenario and simulation step."""
    return MetricOutput("travel_time", model, {"scenario": scenario, "steps": steps, **options})


def plan_steps(model, *, scenario=None, steps="last", columns=None):
    """Return a disk-backed table of plan steps."""
    return TableOutput("plan_steps", model, {"scenario": scenario, "steps": steps, "columns": columns})


def transitions(model, *, scenario=None, steps="last", columns=None):
    """Return a disk-backed table of recorded step transitions."""
    return TableOutput("transitions", model, {"scenario": scenario, "steps": steps, "columns": columns})


def transport_costs(model, *, scenario=None, steps=1):
    """Calculate free-flow transport costs without advancing the simulation."""
    return TransportCostsOutput("transport_costs", model, {"scenario": scenario, "steps": steps})


def asset(value):
    """Request a Mobility asset alongside other outputs in a batch."""
    if not isinstance(value, Asset):
        raise TypeError("asset needs a Mobility Asset.")
    return AssetOutput("asset", options={"asset": value})


def derived(source, transform):
    """Apply a calculation to another declared output."""
    if not isinstance(source, Output) or not callable(transform):
        raise TypeError("derived needs an output and a callable transform.")
    return Output("derived", source=source, transform=transform)
