"""Output declarations for a shared Mobility execution batch."""

from dataclasses import dataclass
import inspect
import warnings
from typing import Any

import pandas as pd
import polars as pl

from mobility.activities.work.estimated_workplaces import EstimatedWorkplaces
from mobility.activities.studies.destination_comparison import StudyDestinationComparison
from mobility.runtime.assets.asset import Asset
from mobility.runtime.scenarios import Scenario
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.graph import build_asset_graph
from mobility.transport.costs.transport_costs import TransportCosts
from mobility.surveys import SurveyPlanAssets
from mobility.trips.group_day_trips.evaluation.population_weighted_plan_steps import SurveyReferenceMatches
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.fit_summary import FitSummaryAsset
from mobility.trips.group_day_trips.results.rendered_request import RenderedRequest
from mobility.trips.group_day_trips.results.assets.scoped_tables import ScopedRunTable
from mobility.trips.group_day_trips.results.plots import select_scenarios


_UNSET = object()


def _scenario_selection(scenarios, scenario):
    if scenario is not _UNSET:
        if scenarios is not _UNSET:
            raise ValueError("Use scenarios= alone. The scenario= argument is deprecated.")
        warnings.warn("scenario= is deprecated. Use scenarios= instead.", FutureWarning, stacklevel=3)
        scenarios = scenario
    if isinstance(scenarios, list):
        return tuple(scenarios)
    return None if scenarios is _UNSET else scenarios


@dataclass(frozen=True, eq=False)
class Output:
    """A result requested from a configured model or another output."""

    kind: str
    model: Any = None
    options: dict | None = None

    def simulation_models(self):
        """Return models whose simulation coordinator this output uses."""
        return ()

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
        scenarios = self.options.get("scenarios")
        if scenarios is not None:
            select_scenarios(self.model, scenarios)
        return scenarios


def _warn_legacy_scenario_comparison(options):
    """Warn when the older table call has a side-by-side replacement."""
    reference = options.get("reference")
    if (options.get("compare_with") is None and isinstance(reference, tuple) and len(reference) == 2
          and reference[0] == "scenario" and options.get("output", "table") == "table"
          and not options.get("per_replication", False)
          and options.get("reference_view", "gap") == "gap"
          and options.get("change", "absolute") == "absolute"
          and options.get("normalize_by") != "person_count"
          and not (options.get("normalize_by") == "metric_total" and options.get("normalize_scope") == "zone")):
        result_description = (
            "its change is reported in percentage points."
            if options.get("normalize_by") == "metric_total" else
            "its relative gap compares the two means, rather than averaging pair percentages."
        )
        warnings.warn(
            f"Scenario tuple references will change in a future release. Use "
            f"compare_with=Scenario(name={reference[1]!r}) for a side-by-side table; "
            + result_description,
            FutureWarning, stacklevel=3,
        )


class TableOutput(Output):
    """A transient table over selected members of a simulation cohort."""

    def simulation_models(self):
        return (self.model,)

    def bind(self):
        scenarios = self._validate_model()
        options = dict(self.options)
        options.pop("scenarios", None)
        columns = options.get("columns")
        if scenarios is not None and columns is not None and "scenario" not in columns:
            options["columns"] = [*columns, "scenario"]
        return self.model._planner, getattr(self.model._planner._table_builder, self.kind)(**options), ()

    def project(self, value):
        if self.kind == "plan_steps" and self.options.get("steps") == "last" and self.options.get("columns") is None:
            value = value.select(pl.exclude("demand_group_id", "demand_subgroup_id"))
        scenarios = self.options["scenarios"]
        if scenarios is not None:
            names = [scenarios] if isinstance(scenarios, str) else scenarios
            value = value.filter(pl.col("scenario").is_in(names))
            if self.options.get("columns") is not None:
                value = value.select(self.options["columns"])
        return value


class ConfiguredOutput(Output):
    """An output bound to the existing result builders for a model."""

    def simulation_models(self):
        return (self.model,)

    def bind(self):
        scenarios = self._validate_model()
        options = dict(self.options)
        if self.kind in {"trip_count", "travel_distance", "travel_time"}:
            _warn_legacy_scenario_comparison(options)
        name = "travel_cost_comparison" if self.kind == "travel_costs" else self.kind
        builder = getattr(self.model._planner._metric_builder, name)
        if scenarios is None:
            options.pop("scenarios", None)
        else:
            signature = inspect.signature(builder)
            if "scenarios" not in signature.parameters and not any(
                parameter.kind is inspect.Parameter.VAR_KEYWORD
                for parameter in signature.parameters.values()
            ):
                raise ValueError(f"Scenario selection is not supported for {self.kind!r}.")
        return self.model._planner, builder(**options), ()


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
        return assets[0][1]._get()


class SurveyReferencePopulationCoverageOutput(Output):
    """Survey support by home zone, without running the trip simulation."""

    def bind(self):
        self.model._validate_model_scope()
        surveys = self.model._prepare_surveys(self.model.population, self.model.surveys)
        survey_assets = SurveyPlanAssets(
            surveys=surveys, activities=self.model.activities, modes=self.model.modes,
        )
        matches = SurveyReferenceMatches(
            population=self.model.population,
            reference_plan_assets=survey_assets.get_reference_plan_assets_by_survey(),
            is_weekday=self.model.day_type == "weekday",
        )
        return None, None, ((None, matches),)

    def resolve(self, assets):
        _, groups, _ = assets[0][1]._get()
        coverage = groups.group_by(["home_zone_id", "support"]).agg(pl.col("n_persons").sum())
        return (
            coverage.group_by("home_zone_id")
            .agg(
                pl.col("n_persons").filter(pl.col("support") == "exact").sum().alias("exact_match_population"),
                pl.col("n_persons").filter(pl.col("support").is_in(
                    ["fallback", "fallback_car_ownership", "fallback_country"]
                )).sum().alias("fallback_population"),
                pl.col("n_persons").filter(pl.col("support") == "fallback").sum().alias("fallback_city_population"),
                pl.col("n_persons").filter(pl.col("support") == "fallback_car_ownership").sum().alias("fallback_car_ownership_population"),
                pl.col("n_persons").filter(pl.col("support") == "fallback_country").sum().alias("fallback_country_population"),
                pl.col("n_persons").filter(pl.col("support") == "uncovered").sum().alias("uncovered_population"),
            )
            .sort("home_zone_id")
        )


class TransportCostsOutput(Output):
    """Free-flow costs, independent of simulation advancement."""

    def bind(self):
        scenarios = self._validate_model()
        step = self.options["steps"]
        if not isinstance(step, int) or isinstance(step, bool) or step < 1:
            raise ValueError("Transport costs need a positive integer step.")
        names = [scenarios] if isinstance(scenarios, str) else scenarios
        variants = [item for item in self.model.expanded_scenarios if names is None or item.name in names]
        costs = getattr(self.model, "_transport_costs", None)
        if costs is None:
            costs = TransportCosts(self.model.modes)
        return None, None, tuple((variant, costs.for_iteration(step, scenario=variant))
                                 for variant in variants)

    def resolve(self, assets):
        return pl.concat([
            asset._get().with_columns(
                pl.lit(variant.name).alias("scenario"),
                pl.lit(variant.sensitivity_case_id).alias("sensitivity_case"),
            ) for variant, asset in assets
        ], how="diagonal")



class UsualWorkplaceComparisonOutput(Output):
    """Estimate workplaces after binding the selected model inputs."""

    def simulation_models(self):
        return (self.model,)

    def bind(self):
        self._validate_model()
        asset = EstimatedWorkplaces(self.model, self.options["home_local_admin_unit_ids"])
        return None, None, ((None, asset),)

    def resolve(self, assets):
        return assets[0][1]._get()


def usual_workplace_comparison(model, *, home_local_admin_unit_ids=None):
    """Compare workplace estimates with French or Swiss reference counts."""
    return UsualWorkplaceComparisonOutput(
        "usual_workplace_comparison", model, {"home_local_admin_unit_ids": None if home_local_admin_unit_ids is None else tuple(home_local_admin_unit_ids)}
    )

class StudyDestinationComparisonOutput(Output):
    """Compare study destinations after the model runs."""

    def simulation_models(self):
        return (self.model,)

    def bind(self):
        self._validate_model()
        return None, None, ((None, StudyDestinationComparison(self.model, self.options["home_local_admin_unit_ids"])),)

    def resolve(self, assets):
        return assets[0][1]._get()


def study_destination_comparison(model, *, home_local_admin_unit_ids=None):
    """Compare modeled study-stop shares with MOBSCO enrolled-resident shares."""
    return StudyDestinationComparisonOutput(
        "study_destination_comparison", model,
        {"home_local_admin_unit_ids": None if home_local_admin_unit_ids is None else tuple(home_local_admin_unit_ids)},
    )


class FitSummaryOutput(Output):
    """Combine named table comparisons from one model in the same batch."""

    def simulation_models(self):
        return (self.model,)

    def bind(self):
        components = []
        for name, output in self.options["components"]:
            _, metric, assets = output.bind()
            if isinstance(metric, RenderedRequest) and metric.result_type == "table":
                metric = metric.metric
            if assets or not isinstance(metric, Metric):
                raise ValueError(f"Comparison {name!r} must produce a metric table.")
            options = output.options
            role = "survey" if options["compare_with"] == "survey" else "scenario_baseline"
            components.append((name, output.kind, options.get("normalize_by"), role, metric))
        return None, None, ((None, FitSummaryAsset(components)),)

    def resolve(self, assets):
        return assets[0][1]._get()


def fit_summary(components):
    """Combine named survey or scenario comparison tables from one model."""
    if not isinstance(components, dict) or not components:
        raise ValueError("fit_summary needs a nonempty dictionary of named comparisons.")
    model = None
    for name, output in components.items():
        if not isinstance(name, str) or not name:
            raise ValueError("Each fit summary component needs a nonempty name.")
        if not isinstance(output, ConfiguredOutput) or output.kind not in {"trip_count", "travel_distance", "travel_time"}:
            raise ValueError(f"Comparison {name!r} must be a trip count, distance or time declaration.")
        options = output.options
        comparison = options.get("compare_with")
        if not (comparison == "survey" or isinstance(comparison, Scenario)):
            raise ValueError(f"Comparison {name!r} needs compare_with='survey' or a Scenario.")
        if (options.get("output", "table") != "table" or options.get("per_replication", False)
                or options.get("reference_view", "gap") != "gap" or options.get("change", "absolute") != "absolute"):
            raise ValueError(f"Comparison {name!r} must be a summary table.")
        if model is not None and output.model is not model:
            raise ValueError("All fit summary comparisons must use the same model.")
        model = output.model
    return FitSummaryOutput("fit_summary", model, {"components": tuple(components.items())})


class AssetOutput(Output):
    """An independently resolvable Mobility asset."""

    def simulation_models(self):
        models = []
        graph = build_asset_graph(self.options["asset"], include_node_data=False)
        for dependency in graph:
            if isinstance(dependency, (Metric, ScopedRunTable)):
                model = getattr(getattr(dependency, "results", None), "model", None)
                if model is not None and not any(model is item for item in models):
                    models.append(model)
        return tuple(models)

    def bind(self):
        value = self.options["asset"]
        bind = getattr(value, "bind_for_execution", None)
        if bind is not None:
            value = bind()
        if isinstance(value, (Metric, ScopedRunTable)) and value.results is not None:
            return value.results, value, ()
        return None, None, ((None, value),)

    def resolve(self, assets):
        return assets[0][1]._get()


def survey_reference_population_coverage(model):
    """Return survey coverage as population counts for each home zone.

    Use this output before simulation or in the same batch as travel indicators::

        coverage = mobility.batch(
            coverage=mobility.outputs.survey_reference_population_coverage(model),
        ).compute()["coverage"]

    Filter home_zone_id to the same zones as the comparison. For example, a
    zone may have exact_match_population=100, fallback_population=50 and
    uncovered_population=0. Missing categories are reported as zero.
    """
    return SurveyReferencePopulationCoverageOutput("survey_reference_population_coverage", model, {})


def _survey_comparison_options(options):
    """Reject explicit legacy view options on a survey comparison."""
    if options.get("compare_with") == "survey" and (
        options.get("reference") is not None or "reference_view" in options
    ):
        raise ValueError("Use compare_with without the old reference or reference_view arguments.")
    return options


def trip_count(model, *, scenarios=_UNSET, scenario=_UNSET, steps="last", **options):
    """Count trips for a selected scenario and simulation step."""
    return ConfiguredOutput("trip_count", model, {"scenarios": _scenario_selection(scenarios, scenario), "steps": steps, **_survey_comparison_options(options)})


def travel_time(model, *, scenarios=_UNSET, scenario=_UNSET, steps="last", **options):
    """Calculate travel time for a selected scenario and simulation step."""
    return ConfiguredOutput("travel_time", model, {"scenarios": _scenario_selection(scenarios, scenario), "steps": steps, **_survey_comparison_options(options)})


def plan_steps(model, *, scenarios=_UNSET, scenario=_UNSET, steps="last", columns=None):
    """Return a disk-backed table of plan steps."""
    return TableOutput("plan_steps", model, {"scenarios": _scenario_selection(scenarios, scenario), "steps": steps, "columns": columns})


def transitions(model, *, scenarios=_UNSET, scenario=_UNSET, steps="last", columns=None):
    """Return a disk-backed table of recorded step transitions."""
    return TableOutput("transitions", model, {"scenarios": _scenario_selection(scenarios, scenario), "steps": steps, "columns": columns})


def transport_costs(model, *, scenarios=_UNSET, scenario=_UNSET, steps=1):
    """Calculate free-flow transport costs without advancing the simulation."""
    return TransportCostsOutput("transport_costs", model, {"scenarios": _scenario_selection(scenarios, scenario), "steps": steps})


def asset(value):
    """Request a Mobility asset alongside other outputs in a batch."""
    if not isinstance(value, Asset):
        raise TypeError("asset needs a Mobility Asset.")
    return AssetOutput("asset", options={"asset": value})


def parameters(model, *, recursive=True):
    """Describe the parameters used by each configured run."""
    return ParametersOutput("parameters", model, {"recursive": recursive})


def travel_distance(model, *, by_variable=None, by_zone=None, output='table', show_sensitivity=False, per_replication=False, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate represented travel distance."""
    return ConfiguredOutput('travel_distance', model, {'scenarios': _scenario_selection(scenarios, scenario), 'by_variable': by_variable, 'by_zone': by_zone, 'output': output, 'show_sensitivity': show_sensitivity, 'per_replication': per_replication, **_survey_comparison_options(options)})


def cost(model, *, by_variable=None, by_zone=None, output='table', show_sensitivity=False, per_replication=False, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate represented generalized travel cost."""
    return ConfiguredOutput('cost', model, {'scenarios': _scenario_selection(scenarios, scenario), 'by_variable': by_variable, 'by_zone': by_zone, 'output': output, 'show_sensitivity': show_sensitivity, 'per_replication': per_replication, **options})


def ghg_emissions(model, *, by_variable=None, by_zone=None, output='table', show_sensitivity=False, per_replication=False, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate represented greenhouse gas emissions."""
    return ConfiguredOutput('ghg_emissions', model, {'scenarios': _scenario_selection(scenarios, scenario), 'by_variable': by_variable, 'by_zone': by_zone, 'output': output, 'show_sensitivity': show_sensitivity, 'per_replication': per_replication, **options})


def demand_groups(model, *, steps='last', columns=None, scenarios=_UNSET, scenario=_UNSET):
    """Return the transient demand groups table."""
    return TableOutput('demand_groups', model, {'scenarios': _scenario_selection(scenarios, scenario), 'steps': steps, 'columns': columns})


def costs(model, *, steps='last', columns=None, scenarios=_UNSET, scenario=_UNSET):
    """Return the transient travel costs table."""
    return TableOutput('costs', model, {'scenarios': _scenario_selection(scenarios, scenario), 'steps': steps, 'columns': columns})


def step_metrics(model, *, steps='last', columns=None, scenarios=_UNSET, scenario=_UNSET):
    """Return simulation step diagnostics."""
    return TableOutput('step_metrics', model, {'scenarios': _scenario_selection(scenarios, scenario), 'steps': steps, 'columns': columns})


def adaptive_search_diagnostics(model, *, columns=None, scenarios=_UNSET, scenario=_UNSET):
    """Return adaptive search diagnostics."""
    return TableOutput('adaptive_search_diagnostics', model, {'scenarios': _scenario_selection(scenarios, scenario), 'columns': columns})


def mnl_od_mode_flows(model, *, scenarios=_UNSET, scenario=_UNSET):
    """Return the final inner mode-choice flow estimate."""
    return TableOutput('mnl_od_mode_flows', model, {'scenarios': _scenario_selection(scenarios, scenario)})


def immobility(model, *, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate the share of people who do not travel."""
    return ConfiguredOutput('immobility', model, {'scenarios': _scenario_selection(scenarios, scenario), **_survey_comparison_options(options)})


def trip_count_by_demand_group(model, *, scenarios=_UNSET, scenario=_UNSET, **options):
    """Count represented trips by demand group."""
    return ConfiguredOutput('trip_count_by_demand_group', model, {'scenarios': _scenario_selection(scenarios, scenario), **options})


def demand_group_metric(model, metric='travel_distance', *, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate a weighted travel metric for each residential demand group."""
    return ConfiguredOutput('demand_group_metric', model, {'scenarios': _scenario_selection(scenarios, scenario), 'metric': metric, **options})


def zone_map(model, metric='trip_count', *, scenarios=_UNSET, scenario=_UNSET, **options):
    """Map a selected metric, optionally against a scenario or model."""
    return ConfiguredOutput('zone_map', model, {'scenarios': _scenario_selection(scenarios, scenario), 'metric': metric, **options})


def od_flows(model, *, scenarios=_UNSET, scenario=_UNSET, **options):
    """Count or map represented origin–destination flows."""
    return ConfiguredOutput('od_flows', model, {'scenarios': _scenario_selection(scenarios, scenario), **options})


def travel_indicators(model, *, by_variable=None, normalize=True, steps='last', output='table', scenarios=_UNSET, scenario=_UNSET, **options):
    """Compare trip counts, travel time and distance with survey values."""
    return ConfiguredOutput('travel_indicators', model, {'scenarios': _scenario_selection(scenarios, scenario), 'by_variable': by_variable, 'normalize': normalize, 'steps': steps, 'output': output, **options})


def activity_duration_distribution(model, *, output='table', show_sensitivity=False, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate or plot the distribution of activity durations."""
    return ConfiguredOutput('activity_duration_distribution', model, {'scenarios': _scenario_selection(scenarios, scenario), 'output': output, 'show_sensitivity': show_sensitivity, **_survey_comparison_options(options)})


def activity_time_series(model, *, output='table', show_sensitivity=False, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate or plot activity occupancy over the day."""
    return ConfiguredOutput('activity_time_series', model, {'scenarios': _scenario_selection(scenarios, scenario), 'output': output, 'show_sensitivity': show_sensitivity, **options})


def opportunity_occupation(model, *, output='table', show_sensitivity=False, scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate or plot occupation of activity opportunities."""
    return ConfiguredOutput('opportunity_occupation', model, {'scenarios': _scenario_selection(scenarios, scenario), 'output': output, 'show_sensitivity': show_sensitivity, **options})


def transition_waterfall(model, *, quantity='distance', steps='all', top_n=5, demand_group_ids=None, view='summary', scenarios=_UNSET, scenario=_UNSET):
    """Describe a transition waterfall table or plot for each run."""
    return ConfiguredOutput('transition_waterfall', model, {'scenarios': _scenario_selection(scenarios, scenario), 'quantity': quantity, 'steps': steps, 'top_n': top_n, 'demand_group_ids': demand_group_ids, 'view': view})


def calibration_loss(model, *, view='summary', steps='last', group_columns=None, epsilon=None, observed_plan_steps=None, scenarios=_UNSET, scenario=_UNSET):
    """Describe a calibration loss diagnostic."""
    return ConfiguredOutput('calibration_loss', model, {'scenarios': _scenario_selection(scenarios, scenario), 'view': view, 'steps': steps, 'group_columns': group_columns, 'epsilon': epsilon, 'observed_plan_steps': observed_plan_steps})


def trip_pattern_entropy(model, *, view='summary', steps='last', epsilon=None, observed_plan_steps=None, scenarios=_UNSET, scenario=_UNSET):
    """Describe a trip-pattern entropy diagnostic."""
    return ConfiguredOutput('trip_pattern_entropy', model, {'scenarios': _scenario_selection(scenarios, scenario), 'view': view, 'steps': steps, 'epsilon': epsilon, 'observed_plan_steps': observed_plan_steps})


def trip_count_distribution(model, *, view='comparison', steps='last', epsilon=None, observed_plan_steps=None, scenarios=_UNSET, scenario=_UNSET):
    """Describe a trip-count distribution diagnostic."""
    return ConfiguredOutput('trip_count_distribution', model, {'scenarios': _scenario_selection(scenarios, scenario), 'view': view, 'steps': steps, 'epsilon': epsilon, 'observed_plan_steps': observed_plan_steps})


def routing(model, routes, *, destination=None, overwrite=False, scenarios=_UNSET, scenario=_UNSET):
    """Describe route geometries and an optional GeoPackage export."""
    return ConfiguredOutput('routing', model, {'scenarios': _scenario_selection(scenarios, scenario), 'routes': routes, 'destination': destination, 'overwrite': overwrite})


def public_transport_network(model, *, destination=None, overwrite=False, scenarios=_UNSET, scenario=_UNSET):
    """Describe public-transport network geometry and an optional export."""
    return ConfiguredOutput('public_transport_network', model, {'scenarios': _scenario_selection(scenarios, scenario), 'destination': destination, 'overwrite': overwrite})


def car_traffic(model, *, steps='last', destination=None, overwrite=False, scenarios=_UNSET, scenario=_UNSET):
    """Describe congestion geometry for selected steps and optional exports."""
    return ConfiguredOutput('car_traffic', model, {'scenarios': _scenario_selection(scenarios, scenario), 'steps': steps, 'destination': destination, 'overwrite': overwrite})


def travel_costs(model, ref_costs, *, variable='time', steps='last', output='table', destination=None, overwrite=False, width=760, height=560, scenarios=_UNSET, scenario=_UNSET):
    """Compare modeled travel costs with reference observations."""
    return ConfiguredOutput('travel_costs', model, {'scenarios': _scenario_selection(scenarios, scenario), 'ref_costs': ref_costs, 'variable': variable, 'steps': steps, 'output': output, 'destination': destination, 'overwrite': overwrite, 'width': width, 'height': height})


def modal_share_delta_animation(model, *, reference, modes, steps='all', by_zone='home_zone', duration_ms=500, value_type='modal_share_delta', inner_zones_only=False, color_range=None, labels=True, width=1200, height=850, max_labels=30, simplify_tolerance=50.0, destination=None, overwrite=False, scenarios=_UNSET, show_sensitivity=False, scenario=_UNSET):
    """Describe animated maps of per-step mode-share or trip-count changes."""
    return ConfiguredOutput('modal_share_delta_animation', model, {'scenarios': _scenario_selection(scenarios, scenario), 'reference': reference, 'modes': modes, 'steps': steps, 'by_zone': by_zone, 'duration_ms': duration_ms, 'value_type': value_type, 'inner_zones_only': inner_zones_only, 'color_range': color_range, 'labels': labels, 'width': width, 'height': height, 'max_labels': max_labels, 'simplify_tolerance': simplify_tolerance, 'destination': destination, 'overwrite': overwrite, 'show_sensitivity': show_sensitivity})


def mean_utility(model, *, by_zone='home_zone', output='table', scenarios=_UNSET, scenario=_UNSET, **options):
    """Calculate the population-weighted mean plan utility."""
    return ConfiguredOutput('mean_utility', model, {'scenarios': _scenario_selection(scenarios, scenario), 'by_zone': by_zone, 'output': output, **options})


def modal_share_evolution(model, *, reference=None, steps='all', modes=None, aggregate_public_transport=True, inner_zones_only=False, chart_type=None, output='table', destination=None, overwrite=False, width=980, height=560, scenarios=_UNSET, show_sensitivity=False, scenario=_UNSET):
    """Describe mode shares or paired changes over simulation steps."""
    return ConfiguredOutput('modal_share_evolution', model, {'scenarios': _scenario_selection(scenarios, scenario), 'reference': reference, 'steps': steps, 'modes': modes, 'aggregate_public_transport': aggregate_public_transport, 'inner_zones_only': inner_zones_only, 'chart_type': chart_type, 'output': output, 'destination': destination, 'overwrite': overwrite, 'width': width, 'height': height, 'show_sensitivity': show_sensitivity})
