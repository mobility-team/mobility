"""Output declarations for a shared Mobility execution batch."""

from dataclasses import dataclass
import inspect
from typing import Any, Callable

import pandas as pd
import polars as pl

from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.transport.costs.transport_costs import TransportCosts
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.assets.scoped_tables import ScopedRunTable
from mobility.trips.group_day_trips.results import declarations as _declarations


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
        scenario = self.options.get("scenario")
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
            if self.options.get("columns") is not None:
                value = value.select(self.options["columns"])
        return value


_TABLE_OUTPUTS = {
    "plan_steps", "demand_groups", "costs", "transitions", "step_metrics",
    "adaptive_search_diagnostics", "mnl_od_mode_flows",
}


class ConfiguredOutput(Output):
    """An output bound to the existing result builders for a model."""

    def bind(self):
        scenario = self._validate_model()
        options = dict(self.options)
        options.pop("scenario")
        if self.kind in _TABLE_OUTPUTS:
            return TableOutput(self.kind, self.model, self.options).bind()
        if self.kind == "transition_waterfall" and not self.model.parameters.outputs.cache_step_events:
            raise ValueError("Transition waterfalls require parameters.outputs.cache_step_events=True.")
        name = "travel_cost_comparison" if self.kind == "travel_costs" else self.kind
        builder = getattr(self.model._planner._metric_builder, name)
        if scenario is not None:
            signature = inspect.signature(builder)
            if "scenarios" not in signature.parameters and not any(
                parameter.kind is inspect.Parameter.VAR_KEYWORD
                for parameter in signature.parameters.values()
            ):
                raise ValueError(f"Scenario selection is not supported for {self.kind!r}.")
            options["scenarios"] = scenario
        return self.model._planner, builder(**options), ()

    def project(self, value):
        if self.kind in _TABLE_OUTPUTS:
            return TableOutput(self.kind, self.model, self.options).project(value)
        return value


class ParametersReportAsset(InMemoryAsset):
    """Describe configured run parameters without executing the simulation."""

    def __init__(self, model, recursive):
        self.model = model
        self.recursive = recursive
        contexts = model.run_contexts
        super().__init__({
            "runs": tuple((getattr(getattr(context.run, "run_context", None), "inputs_hash",
                                    getattr(context.run, "inputs_hash", None)), context.scenario,
                           context.sensitivity_case_id, context.day_type, context.replication)
                          for context in contexts),
            "recursive": recursive,
        })

    def create_and_get_asset(self):
        reports = []
        for context in self.model.run_contexts:
            report = context.run.parameters_dataframe(recursive=self.recursive).copy()
            report["scenario"] = context.scenario
            report["sensitivity_case"] = context.sensitivity_case_id
            report["day_type"] = context.day_type
            report["replication"] = context.replication
            reports.append(report)
        return pd.concat(reports, ignore_index=True)


class ParametersOutput(Output):
    """A parameter report for a model's configured cohort."""

    def bind(self):
        self.model._validate_model_scope()
        return None, None, ((None, ParametersReportAsset(self.model, self.options["recursive"])),)

    def resolve(self, assets):
        return assets[0][1].get()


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


def parameters(model, *, recursive=True):
    """Describe the parameters used by each configured run."""
    return ParametersOutput("parameters", model, {"recursive": recursive})


def travel_distance(model, *, by_variable=None, by_zone=None, output='table', show_sensitivity=False, per_replication=False, scenario=None, **options):
    """Calculate represented travel distance."""
    declaration = _declarations.travel_distance(by_variable=by_variable, by_zone=by_zone, output=output, show_sensitivity=show_sensitivity, per_replication=per_replication, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def cost(model, *, by_variable=None, by_zone=None, output='table', show_sensitivity=False, per_replication=False, scenario=None, **options):
    """Calculate represented generalized travel cost."""
    declaration = _declarations.cost(by_variable=by_variable, by_zone=by_zone, output=output, show_sensitivity=show_sensitivity, per_replication=per_replication, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def ghg_emissions(model, *, by_variable=None, by_zone=None, output='table', show_sensitivity=False, per_replication=False, scenario=None, **options):
    """Calculate represented greenhouse gas emissions."""
    declaration = _declarations.ghg_emissions(by_variable=by_variable, by_zone=by_zone, output=output, show_sensitivity=show_sensitivity, per_replication=per_replication, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def demand_groups(model, *, steps='last', columns=None, scenario=None):
    """Return the transient demand groups table."""
    declaration = _declarations.demand_groups(steps=steps, columns=columns)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def costs(model, *, steps='last', columns=None, scenario=None):
    """Return the transient travel costs table."""
    declaration = _declarations.costs(steps=steps, columns=columns)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def step_metrics(model, *, steps='last', columns=None, scenario=None):
    """Return simulation step diagnostics."""
    declaration = _declarations.step_metrics(steps=steps, columns=columns)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def adaptive_search_diagnostics(model, *, columns=None, scenario=None):
    """Return adaptive search diagnostics."""
    declaration = _declarations.adaptive_search_diagnostics(columns=columns)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def mnl_od_mode_flows(model, *, scenario=None):
    """Return the final inner mode-choice flow estimate."""
    declaration = _declarations.mnl_od_mode_flows()
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def immobility(model, *, scenario=None, **options):
    """Calculate the share of people who do not travel."""
    declaration = _declarations.immobility(**options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def trip_count_by_demand_group(model, *, scenario=None, **options):
    """Count represented trips by demand group."""
    declaration = _declarations.trip_count_by_demand_group(**options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def demand_group_metric(model, metric='travel_distance', *, scenario=None, **options):
    """Calculate a weighted travel metric for each residential demand group."""
    declaration = _declarations.demand_group_metric(metric=metric, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def zone_map(model, metric='trip_count', *, scenario=None, **options):
    """Map a selected metric, optionally against a scenario or model."""
    declaration = _declarations.zone_map(metric=metric, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def od_flows(model, *, scenario=None, **options):
    """Count or map represented origin–destination flows."""
    declaration = _declarations.od_flows(**options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def travel_indicators(model, *, by_variable=None, normalize=True, steps='last', output='table', scenario=None, **options):
    """Compare trip counts, travel time and distance with survey values."""
    declaration = _declarations.travel_indicators(by_variable=by_variable, normalize=normalize, steps=steps, output=output, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def activity_duration_distribution(model, *, output='table', show_sensitivity=False, scenario=None, **options):
    """Calculate or plot the distribution of activity durations."""
    declaration = _declarations.activity_duration_distribution(output=output, show_sensitivity=show_sensitivity, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def activity_time_series(model, *, output='table', show_sensitivity=False, scenario=None, **options):
    """Calculate or plot activity occupancy over the day."""
    declaration = _declarations.activity_time_series(output=output, show_sensitivity=show_sensitivity, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def opportunity_occupation(model, *, output='table', show_sensitivity=False, scenario=None, **options):
    """Calculate or plot occupation of activity opportunities."""
    declaration = _declarations.opportunity_occupation(output=output, show_sensitivity=show_sensitivity, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def transition_waterfall(model, *, quantity='distance', steps='all', top_n=5, demand_group_ids=None, view='summary', scenario=None):
    """Describe a transition waterfall table or plot for each run."""
    declaration = _declarations.transition_waterfall(quantity=quantity, steps=steps, top_n=top_n, demand_group_ids=demand_group_ids, view=view)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def calibration_loss(model, *, view='summary', steps='last', group_columns=None, epsilon=None, observed_plan_steps=None, scenario=None):
    """Describe a calibration loss diagnostic."""
    declaration = _declarations.calibration_loss(view=view, steps=steps, group_columns=group_columns, epsilon=epsilon, observed_plan_steps=observed_plan_steps)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def trip_pattern_entropy(model, *, view='summary', steps='last', epsilon=None, observed_plan_steps=None, scenario=None):
    """Describe a trip-pattern entropy diagnostic."""
    declaration = _declarations.trip_pattern_entropy(view=view, steps=steps, epsilon=epsilon, observed_plan_steps=observed_plan_steps)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def trip_count_distribution(model, *, view='comparison', steps='last', epsilon=None, observed_plan_steps=None, scenario=None):
    """Describe a trip-count distribution diagnostic."""
    declaration = _declarations.trip_count_distribution(view=view, steps=steps, epsilon=epsilon, observed_plan_steps=observed_plan_steps)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def routing(model, routes, *, destination=None, overwrite=False, scenario=None):
    """Describe route geometries and an optional GeoPackage export."""
    declaration = _declarations.routing(routes=routes, destination=destination, overwrite=overwrite)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def public_transport_network(model, *, destination=None, overwrite=False, scenario=None):
    """Describe public-transport network geometry and an optional export."""
    declaration = _declarations.public_transport_network(destination=destination, overwrite=overwrite)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def car_traffic(model, *, steps='last', destination=None, overwrite=False, scenario=None):
    """Describe congestion geometry for selected steps and optional exports."""
    declaration = _declarations.car_traffic(steps=steps, destination=destination, overwrite=overwrite)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def travel_costs(model, ref_costs, *, variable='time', steps='last', output='table', destination=None, overwrite=False, width=760, height=560, scenario=None):
    """Compare modeled travel costs with reference observations."""
    declaration = _declarations.travel_costs(ref_costs=ref_costs, variable=variable, steps=steps, output=output, destination=destination, overwrite=overwrite, width=width, height=height)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def modal_share_delta_animation(model, *, reference, modes, steps='all', by_zone='home_zone', duration_ms=500, value_type='modal_share_delta', inner_zones_only=False, color_range=None, labels=True, width=1200, height=850, max_labels=30, simplify_tolerance=50.0, destination=None, overwrite=False, scenarios=None, show_sensitivity=False, scenario=None):
    """Describe animated maps of per-step mode-share or trip-count changes."""
    declaration = _declarations.modal_share_delta_animation(reference=reference, modes=modes, steps=steps, by_zone=by_zone, duration_ms=duration_ms, value_type=value_type, inner_zones_only=inner_zones_only, color_range=color_range, labels=labels, width=width, height=height, max_labels=max_labels, simplify_tolerance=simplify_tolerance, destination=destination, overwrite=overwrite, scenarios=scenarios, show_sensitivity=show_sensitivity)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def mean_utility(model, *, by_zone='home_zone', output='table', scenario=None, **options):
    """Calculate the population-weighted mean plan utility."""
    declaration = _declarations.mean_utility(by_zone=by_zone, output=output, **options)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})


def modal_share_evolution(model, *, reference=None, steps='all', modes=None, aggregate_public_transport=True, inner_zones_only=False, chart_type=None, output='table', destination=None, overwrite=False, width=980, height=560, scenarios=None, show_sensitivity=False, scenario=None):
    """Describe mode shares or paired changes over simulation steps."""
    declaration = _declarations.modal_share_evolution(reference=reference, steps=steps, modes=modes, aggregate_public_transport=aggregate_public_transport, inner_zones_only=inner_zones_only, chart_type=chart_type, output=output, destination=destination, overwrite=overwrite, width=width, height=height, scenarios=scenarios, show_sensitivity=show_sensitivity)
    return ConfiguredOutput(declaration.name, model, {"scenario": scenario, **declaration.options})
