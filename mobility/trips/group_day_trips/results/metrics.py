from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import polars as pl

from mobility.reports import TransportZoneMaps
from mobility.trips.group_day_trips.core.pooled_run_result import SimulationDemand
from mobility.runtime.assets.resolver import (
    asset_resolution_context,
    get_current_asset_resolver,
)

from .assets.final_state_metrics import (
    Immobility,
    SurveyImmobilityReference,
    TripCountByDemandGroup,
)
from .assets.metric import Metric, MetricLaneResult
from .artifacts import ArtifactExport
from .rendered_request import RenderedRequest
from .comparison_formats import comparison_markdown, comparison_plot
from .waterfall import transition_waterfall
from .diagnostics import diagnostic
from .network_outputs import network_output
from .travel_cost_comparison import travel_cost_comparison
from .survey_comparison import SurveyTripReference, survey_comparison_table
from .survey_metadata import survey_sources
from .animation import modal_share_delta_animation
from .modal_share_evolution import modal_share_evolution
from .assets.person_metrics import (
    DEMAND_GROUP_COLUMNS,
    RESULT_COLUMNS,
    SCOPE_COLUMNS,
    add_demand_group_columns,
    complete_missing_replication_groups,
    filter_demand_groups_to_inner_zone_residents,
    filter_plan_steps_to_inner_zone_residents,
    with_analysis_dimensions,
)
from .assets.scoped_tables import ScopedRunTable, release_scoped_run_tables
from .assets.survey_diagnostics import SurveyReferenceComparison, SurveyReferenceMarginal
from .assets.survey_time_diagnostics import ActivityDurationDistribution, ActivityTimeSeries
from .plots import (
    plot_activity_duration_distribution,
    plot_activity_time_series,
    plot_metric_flows_by_zone,
    plot_metric_by_dimension,
    plot_metric_by_zone,
    plot_metric_grid_by_zone,
    plot_metric_over_iterations,
    plot_reference_metric_by_dimension,
    select_scenarios,
    validate_output,
)

ZoneDimension = Literal["home_zone", "origin_zone", "destination_zone"]
ZoneDimensions = ZoneDimension | list[ZoneDimension] | tuple[ZoneDimension, ...]
VariableDimension = Literal["mode", "activity", "distance_bin", "time_bin", "csp"]
MetricName = Literal["trip_count", "travel_distance", "travel_time", "cost", "ghg_emissions", "mean_utility"]
MetricOutput = Literal["table", "plot"]
NormalizeBy = Literal["person_count", "metric_total"]
NormalizeScope = Literal["zone", "study_area"]
IterationSelector = str | int | list[int] | range
MetricReference = Literal["external"] | tuple[Literal["scenario"], str] | None
ReferenceView = Literal["gap", "values"]
DemandGroupSelector = str | int | list[str | int] | tuple[str | int, ...] | None

REFERENCE_DIMENSIONS = {"mode", "activity", "distance_bin", "time_bin"}


def _mask_zone_outliers(values, *, transport_zones, zone_column, metric, groups):
    """Apply the map's IQR filter over the full zone domain for each facet."""
    zones = pl.DataFrame(transport_zones._get().drop("geometry", axis=1, errors="ignore"))
    zones = zones.select(pl.col("transport_zone_id").cast(pl.String).alias(zone_column))
    values = values.with_columns(pl.col(zone_column).cast(pl.String))
    values = (values.select(groups).unique().join(zones, how="cross")
              .join(values, on=groups + [zone_column], how="left")
              .with_columns(pl.col(metric).fill_null(0.0)))
    q1 = pl.col(metric).quantile(0.25, interpolation="linear").over(groups)
    q3 = pl.col(metric).quantile(0.75, interpolation="linear").over(groups)
    return values.with_columns(
        pl.when(pl.col(metric).is_between(q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)))
        .then(pl.col(metric)).otherwise(None).alias(metric)
    )


@dataclass(frozen=True)
class MetricSpec:
    """Definition of one simple trip metric exposed by the public API."""

    quantity: str
    quantity_column: str | None
    indicator: str | None


METRIC_SPECS: dict[MetricName, MetricSpec] = {
    "mean_utility": MetricSpec(quantity="mean_utility", quantity_column="utility", indicator=None),
    "trip_count": MetricSpec(
        quantity="trip_count",
        quantity_column=None,
        indicator="trip_count",
    ),
    "travel_distance": MetricSpec(
        quantity="travel_distance",
        quantity_column="distance",
        indicator="travel_distance",
    ),
    "travel_time": MetricSpec(
        quantity="travel_time",
        quantity_column="time",
        indicator="travel_time",
    ),
    "cost": MetricSpec(
        quantity="cost",
        quantity_column="cost",
        indicator=None,
    ),
    "ghg_emissions": MetricSpec(
        quantity="ghg_emissions",
        quantity_column="ghg_emissions_per_trip",
        indicator=None,
    ),
}


class GroupDayTripsResultMetrics:
    """Transport indicators for one or more scenarios and replications."""

    def __init__(self, results) -> None:
        self.results = results
        self._transport_zone_maps = None

    def _replication_scope(self, iterations):
        """Include selected runs even when no trips survive a filter."""
        resolver = get_current_asset_resolver()
        coordinator = getattr(resolver, "result_coordinator", None) if resolver else None
        rows = [
            {"scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id,
             "day_type": context.day_type, "step": step, "replication": context.replication}
            for context in self.results.run_contexts
            if coordinator is None or context.run.pooled_run is coordinator
            for step in self.results.selected_iterations(iterations)
        ]
        return pl.DataFrame(rows).with_columns(
            pl.col("step", "replication").cast(pl.Int32)
        ).lazy()

    def _table(
        self,
        table_name: str,
        *,
        iterations: IterationSelector = "last",
        columns: list[str] | tuple[str, ...] | None = None,
    ) -> ScopedRunTable:
        """Return one scoped run output table for this result set."""
        return ScopedRunTable(
            results=self.results,
            table_name=table_name,
            iterations=iterations,
            columns=columns,
        )

    def _tables_by_step(
        self,
        table_name: str,
        *,
        iterations: IterationSelector,
    ) -> list[ScopedRunTable]:
        """Declare one root per requested iteration, or the final output root."""
        selected_iterations = self.results.selected_iterations(iterations)
        if self.results.uses_last_iteration(iterations):
            return [self._table(table_name, iterations="last")]
        return [
            self._table(table_name, iterations=iteration)
            for iteration in selected_iterations
        ]

    @staticmethod
    def _planned_outputs(dependencies) -> tuple:
        """Return concrete run outputs covered by the declared table roots."""
        outputs = []
        for dependency in dependencies:
            for run_outputs in getattr(dependency, "run_output_assets", ()):
                outputs.extend(run_outputs)
        return tuple(outputs)

    def _declare_lane_demand(self, metric, tables):
        """Describe the live tables used by a lane before it is executed."""
        metric.simulation_demand = SimulationDemand(
            steps=metric.selected_iterations,
            artifacts=tuple(sorted({table.table_name for table in tables
                                    if isinstance(table, ScopedRunTable)})),
            final_outputs=not (
                metric.selected_iterations and (
                    metric.step_scoped or all(
                        step < self.results.last_iteration for step in metric.selected_iterations
                    )
                )
            ),
            mnl_flows=any(getattr(item, "table_name", None) == "mnl_od_mode_flows"
                          for item in metric.planned_outputs),
        )

    def _metric_asset(
        self,
        *,
        name: str,
        dependencies,
        planned_outputs=(),
        query: dict,
        compute,
        compute_iteration=None,
        require_completed_steps=False,
    ) -> Metric:
        """Declare one persisted result and its iteration-level calculation."""
        selected_iterations = self.results.selected_iterations(
            query.get("iterations", "last")
        )
        normalized_query = dict(query)
        if "iterations" in normalized_query:
            normalized_query["iterations"] = tuple(selected_iterations)
        metric = Metric(
            name=name,
            results=self.results,
            dependencies=dependencies,
            planned_outputs=planned_outputs,
            query=normalized_query,
            compute=compute,
            selected_iterations=selected_iterations,
            compute_iteration=compute_iteration,
            require_completed_steps=require_completed_steps,
        )
        return metric

    def metric(
        self,
        name: MetricName,
        *,
        by_zone: ZoneDimensions | None = None,
        by_variable: VariableDimension | None = None,
        normalize_by: NormalizeBy | None = None,
        normalize_scope: NormalizeScope | None = None,
        reference: MetricReference = None,
        compare_with=None,
        reference_view: ReferenceView = "gap",
        inner_zone_residents_only: bool = False,
        steps: IterationSelector = "last",
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
        modes: DemandGroupSelector = None,
        output: MetricOutput = "table",
        show_sensitivity: bool = False,
        per_replication: bool = False,
        scenarios: str | list[str] | tuple[str, ...] | None = None,
        width: int = 760,
        height: int = 460,
        labels: bool = True,
        n_largest: int | None = None,
        min_value: float | None = None,
        min_share: float | None = None,
        max_line_width: float = 8.0,
        min_line_width: float = 0.1,
        change: str = "absolute",
        _require_completed_steps: bool = False,
    ) -> Metric | RenderedRequest:
        """Declare a metric table or plot for later execution."""
        survey_comparison = compare_with == "survey"
        side_by_side = compare_with is not None and not survey_comparison
        if compare_with is not None:
            if name not in {"trip_count", "travel_distance", "travel_time"}:
                raise ValueError("compare_with is available for trip_count, travel_distance and travel_time.")
            if reference is not None:
                raise ValueError("Use either reference or compare_with, not both.")
        if side_by_side:
            from mobility.runtime.scenarios import Scenario
            if not isinstance(compare_with, Scenario):
                raise TypeError("compare_with must be a Scenario.")
            if not compare_with.enabled or compare_with.name not in self.results.scenarios:
                raise ValueError("compare_with must name an enabled scenario in this model.")
            if output not in {"table", "plot", "markdown"} or per_replication or reference_view != "gap" or change != "absolute":
                raise ValueError("compare_with requires summary tables, plots or Markdown.")
            if normalize_by == "person_count" or (normalize_by == "metric_total" and normalize_scope == "zone"):
                raise ValueError("compare_with does not yet support this normalization scope.")
            if normalize_by is not None and normalize_scope is None:
                normalize_scope = "study_area"
            reference = ("scenario", compare_with.name)
        if isinstance(reference, tuple) and reference and reference[0] == "model":
            raise ValueError("Model references have been removed; use a scenario reference within this model.")
        if change not in {"absolute", "relative"}:
            raise ValueError("change must be 'absolute' or 'relative'.")
        if change == "relative" and reference_view != "gap":
            raise ValueError("Relative change requires reference_view='gap'.")
        if change == "relative" and name == "trip_count" and normalize_by == "metric_total":
            raise ValueError("Modal shares use percentage-point differences.")
        if compare_with is not None and output == "plot":
            if by_zone is not None or len(self.results.selected_iterations(steps)) != 1:
                raise ValueError("Comparison plots require one step and no zone grouping.")
            if scenarios is None and len(self.results.scenarios) != 1:
                raise ValueError("Comparison plots require one scenario.")
            if scenarios is not None and not isinstance(scenarios, str) and len(scenarios) != 1:
                raise ValueError("Comparison plots require one scenario.")
            selected_scenario = (self.results.scenarios[0] if scenarios is None else
                                 scenarios if isinstance(scenarios, str) else scenarios[0])
            cases = {item.sensitivity_case_id for item in self.results.expanded_scenarios
                     if item.name == selected_scenario}
            if len(cases) > 1:
                raise ValueError(
                    "Comparison plots require one sensitivity case. Use output='table' "
                    "and filter sensitivity_case before plotting."
                )
        if isinstance(reference, tuple) and len(reference) in (2, 3) and reference[0] == "scenario":
            from .model_comparison import model_comparison
            comparison = model_comparison(
                self, name, reference=reference, side_by_side=side_by_side,
                change=change, by_zone=by_zone, by_variable=by_variable, normalize_by=normalize_by,
                normalize_scope=normalize_scope, reference_view=reference_view,
                inner_zone_residents_only=inner_zone_residents_only, steps=steps,
                home_zone_ids=home_zone_ids, csp=csp, modes=modes, output="table" if side_by_side else output,
                show_sensitivity=show_sensitivity, per_replication=per_replication,
                scenarios=scenarios, width=width, height=height, labels=labels,
                n_largest=n_largest, min_value=min_value, min_share=min_share,
                max_line_width=max_line_width, min_line_width=min_line_width,
            )
            if side_by_side and output != "table":
                metric_column = self._metric_column(METRIC_SPECS[name].quantity, normalize_by)
                render = comparison_markdown if output == "markdown" else lambda values: comparison_plot(
                    values, metric=metric_column, dimension=by_variable,
                    reference=f"Scenario: {compare_with.name}", normalize_by=normalize_by,
                    width=width, height=height,
                )
                return RenderedRequest(comparison, render, result_type=output)
            return comparison
        if change == "relative":
            raise ValueError("Relative change requires a scenario reference.")
        if name == "mean_utility":
            from .mean_utility import mean_utility
            return mean_utility(
                self, by_zone=by_zone, by_variable=by_variable, normalize_by=normalize_by,
                normalize_scope=normalize_scope, reference=reference, reference_view=reference_view,
                inner_zone_residents_only=inner_zone_residents_only, steps=steps,
                home_zone_ids=home_zone_ids, csp=csp, modes=modes, output=output,
                show_sensitivity=show_sensitivity, per_replication=per_replication,
                scenarios=scenarios, width=width, height=height, labels=labels,
                n_largest=n_largest, min_value=min_value, min_share=min_share,
                max_line_width=max_line_width, min_line_width=min_line_width,
                require_completed_steps=_require_completed_steps,
            )
        if not survey_comparison:
            validate_output(output)
        elif output not in {"table", "plot", "markdown"}:
            raise ValueError("Survey comparisons require a table, plot or Markdown.")
        if per_replication and (reference is not None or output != "table"):
            raise ValueError("Per-replication metrics currently require a table without a reference.")
        separate_replications = per_replication
        if output == "plot" and not survey_comparison and not self.results.has_multiple_iterations(steps):
            zone_columns = self._zone_columns(by_zone)
            if not zone_columns and by_variable is None:
                raise ValueError('output="plot" needs `by_zone` or `by_variable`.')
            if len(zone_columns) > 1:
                if by_variable is not None:
                    raise ValueError("OD flow plots do not support `by_variable` yet.")
                if zone_columns != ["origin_zone_id", "destination_zone_id"]:
                    raise ValueError('output="plot" with multiple zone dimensions only supports '
                                     'by_zone=["origin_zone", "destination_zone"].')
        spec = METRIC_SPECS.get(name)
        if spec is None:
            raise ValueError(
                "Unknown metric name. Expected one of: "
                + ", ".join(sorted(METRIC_SPECS))
                + "."
            )
        if survey_comparison:
            if per_replication or reference_view != "gap":
                raise ValueError("Survey comparisons require summary values.")
            if normalize_by is not None and normalize_scope is None:
                normalize_scope = "study_area"
        self._validate_metric_arguments(
            quantity=spec.quantity,
            indicator=spec.indicator,
            by_zone=by_zone,
            by_variable=by_variable,
            normalize_by=normalize_by,
            normalize_scope=normalize_scope,
            reference="external" if survey_comparison else reference,
            reference_view=reference_view,
            iterations=steps,
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        metric_query = {
            "reduction_version": 1,
            "name": name,
            "by_zone": by_zone,
            "by_variable": by_variable,
            "normalize_by": normalize_by,
            "normalize_scope": normalize_scope,
            "reference": reference,
            "reference_view": reference_view,
            "inner_zone_residents_only": inner_zone_residents_only,
            "iterations": steps,
            "home_zone_ids": home_zone_ids,
            "csp": csp,
            "modes": modes,
            "scenarios": scenarios,
            "per_replication": per_replication,
        }
        survey_reference = None
        if survey_comparison:
            metric_query["compare_with"] = "survey"
            survey_reference = SurveyTripReference(
                matches=self.results.survey_reference_plan_steps.full_population_matches(),
                surveys=self.results.surveys,
                day_type=self.results.day_type,
                dimension=by_variable,
                inner_zones=self.results.transport_zones if inner_zone_residents_only else None,
            )
        allocation_count = name == "trip_count" and by_variable not in {"distance_bin", "time_bin"}
        allocation_only = allocation_count and self.results.uses_last_iteration(steps)
        analysis_steps = self.results.selected_iterations(steps) if allocation_only else steps
        with asset_resolution_context(get_current_asset_resolver()):
            def calculate(iterations) -> pl.DataFrame:
                selected = self.results.selected_iterations(iterations)
                return pl.concat([finish_lanes([compute_lane(iteration)]) for iteration in selected],
                                 how="diagonal_relaxed")

            compute = lambda: calculate(steps)

            def compute_iteration(iteration: int) -> pl.DataFrame:
                return calculate("last" if self.results.uses_last_iteration(steps) else iteration)

            group_columns = self._zone_columns(by_zone)
            if by_variable is not None:
                group_columns.append(self._variable_column(by_variable))
            zone_columns = self._zone_columns(by_zone)
            zone_column = zone_columns[0] if len(zone_columns) == 1 else None
            needs_demand_groups = (
                normalize_by == "person_count"
                or inner_zone_residents_only
                or home_zone_ids is not None
                or csp is not None
                or any(column in DEMAND_GROUP_COLUMNS for column in group_columns)
                or (self._reference_kind(reference) == "external" and not self.results.uses_last_iteration(steps))
            )
            dependencies = [self._table("plan_steps", iterations=analysis_steps)]
            if needs_demand_groups:
                dependencies.append(
                    self._table("demand_groups", iterations=analysis_steps)
                )
            if not self.results.uses_last_iteration(steps) and not allocation_count:
                dependencies.append(self._table("costs", iterations=steps))
            if self._reference_kind(reference) == "external":
                dependencies.append(self.results.survey_reference_plan_steps)
            if survey_reference is not None:
                dependencies.append(survey_reference)
            if inner_zone_residents_only or self._reference_kind(reference) == "external":
                dependencies.append(self.results.transport_zones)
            metric = self._metric_asset(
                name=name,
                dependencies=dependencies,
                planned_outputs=self._planned_outputs(dependencies),
                query=metric_query,
                compute=compute,
                compute_iteration=compute_iteration,
                require_completed_steps=_require_completed_steps,
            )
            metric.step_scoped = allocation_only or not self.results.uses_last_iteration(steps)
            # Keep one value per seed and group until all lanes have run. This
            # preserves zero-filled groups and paired scenario comparisons.
            reference_kind = self._reference_kind(reference)
            metric_column = self._metric_column(spec.quantity, normalize_by)
            def compute_lane(iteration):
                selected_step = "last" if self.results.uses_last_iteration(steps) and not allocation_only else iteration
                values = self._metric_by_replication(
                    quantity=spec.quantity,
                    quantity_column=spec.quantity_column,
                    group_columns=group_columns,
                    inner_zone_residents_only=inner_zone_residents_only,
                    iterations=selected_step,
                    home_zone_ids=home_zone_ids,
                    csp=csp,
                    modes=modes,
                )
                population = None
                if normalize_by == "person_count":
                    population = self._population(
                        zone_column=zone_column if normalize_scope == "zone" else None,
                        by_replication=True,
                        inner_zone_residents_only=inner_zone_residents_only,
                        iterations=selected_step,
                        home_zone_ids=home_zone_ids,
                        csp=csp,
                    )
                reference_values = None
                if reference_kind == "external":
                    reference_values = self._external_reference_values(
                        by_variable=by_variable, indicator=spec.indicator,
                        metric_column=metric_column, normalize_by=normalize_by,
                        normalize_scope=normalize_scope, iterations=selected_step,
                    )
                scope = self._replication_scope(selected_step).collect()
                return MetricLaneResult(values, population, reference_values, scope)

            def finish_lanes(parts):
                populations = None
                if normalize_by == "person_count":
                    populations = pl.concat([part.population for part in parts], how="vertical_relaxed")
                if reference_kind == "external":
                    reference_values = pl.concat(
                        [part.reference_values for part in parts], how="vertical_relaxed"
                    )
                    reference_column = f"{metric_column}_reference"
                    reference_keys = [column for column in reference_values.columns if column != reference_column]
                    reference_values = reference_values.group_by(reference_keys).agg(
                        pl.col(reference_column).mean()
                    )
                per_replication = pl.concat([part.values for part in parts], how="vertical_relaxed")
                scope = pl.concat([part.scope for part in parts]).lazy()
                if survey_reference is not None and by_variable is not None:
                    survey_totals, _, _, _, _ = survey_reference._get()
                    # Reference-only categories are part of the comparison's
                    # domain, even if a simulation produced no trips in them.
                    survey_groups = (
                        scope.unique().join(survey_totals.select(by_variable).lazy(), how="cross")
                        .join(per_replication.lazy().select(SCOPE_COLUMNS + [by_variable]),
                              on=SCOPE_COLUMNS + [by_variable], how="anti", nulls_equal=True)
                        .with_columns(pl.lit(0.0).alias(spec.quantity))
                        .select(per_replication.columns).collect()
                    )
                    per_replication = pl.concat([per_replication, survey_groups], how="vertical_relaxed")
                per_replication = complete_missing_replication_groups(
                    per_replication.lazy(), group_columns=group_columns,
                    value_column=spec.quantity,
                    scope=scope,
                ).collect(engine="streaming")
                output_columns = RESULT_COLUMNS + group_columns
                if normalize_by == "metric_total":
                    denominator_columns = self._denominator_columns(
                        normalize_scope=normalize_scope, zone_column=zone_column,
                    )
                    per_replication = self._with_metric_total_share_by_replication(
                        per_replication, denominator_columns=denominator_columns,
                        group_columns=group_columns, value_column=spec.quantity,
                        output_column=metric_column,
                    )
                elif normalize_by == "person_count":
                    population_dimensions = [zone_column] if normalize_scope == "zone" else []
                    if population_dimensions:
                        per_replication = per_replication.with_columns(pl.col(zone_column).cast(pl.String))
                    population_size = pl.col("n_persons")
                    denominator = pl.when(population_size > 0).then(population_size) if survey_comparison else population_size.clip(1e-12)
                    per_replication = (
                        per_replication.join(populations, on=SCOPE_COLUMNS + population_dimensions, how="left")
                        .with_columns(
                            (pl.col(spec.quantity) / denominator).alias(metric_column),
                        )
                        .select(SCOPE_COLUMNS + group_columns + [metric_column])
                    )
                if separate_replications:
                    return self._filter_scenarios(per_replication, scenarios=scenarios)
                values = (
                    per_replication.group_by(output_columns)
                    .agg(pl.col(metric_column).mean(),
                         pl.col(metric_column).std().alias(f"{metric_column}_std"),
                         pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"))
                    .sort(output_columns)
                )
                if survey_reference is not None:
                    values = survey_comparison_table(
                        values, survey_reference, spec.quantity, metric_column, normalize_by,
                    )
                    if by_variable == "mode" and getattr(self.results, "model", None) is not None:
                        configured_modes = [
                            mode.inputs["parameters"].name for mode in self.results.model.modes
                        ]
                        values = values.with_columns(
                            model_mode_configured=pl.col("mode").is_in(configured_modes),
                        )
                    return self._filter_scenarios(values, scenarios=scenarios)
                if reference_kind == "external":
                    if reference_view == "gap":
                        values = self._with_external_reference(
                            values, by_variable=by_variable, indicator=spec.indicator,
                            metric_column=metric_column, normalize_by=normalize_by,
                            normalize_scope=normalize_scope, iterations="last",
                            reference_values=reference_values,
                        )
                        return self._filter_scenarios(values, scenarios=scenarios)
                    return self._with_external_reference_values(
                        values, by_variable=by_variable, indicator=spec.indicator,
                        metric_column=metric_column, normalize_by=normalize_by,
                        normalize_scope=normalize_scope, iterations="last",
                        scenarios=scenarios, reference_values=reference_values,
                    )
                return self._filter_scenarios(values, scenarios=scenarios)

            metric.compute_lane = compute_lane
            metric.finish_lanes = finish_lanes
            self._declare_lane_demand(metric, dependencies)
            if survey_reference is not None and output in {"plot", "markdown"}:
                render = comparison_markdown if output == "markdown" else lambda values: comparison_plot(
                    values, metric=metric_column, dimension=by_variable, reference="Survey",
                    normalize_by=normalize_by, width=width, height=height,
                )
                return RenderedRequest(metric, render, result_type=output, explain_metadata={
                    "reference_sources": survey_reference.sources,
                })
            if output == "plot":
                return RenderedRequest(metric, lambda values: self._plot_metric_table(
                    values,
                    name=name,
                    by_zone=by_zone,
                    by_variable=by_variable,
                    normalize_by=normalize_by,
                    normalize_scope=normalize_scope,
                    reference=reference,
                    reference_view=reference_view,
                    scenarios=scenarios,
                    show_sensitivity=show_sensitivity,
                    width=width,
                    height=height,
                    labels=labels,
                    n_largest=n_largest,
                    min_value=min_value,
                    min_share=min_share,
                    max_line_width=max_line_width,
                    min_line_width=min_line_width,
                ))
            if survey_reference is not None:
                return RenderedRequest(metric, lambda values: values, result_type="table", explain_metadata={
                    "reference_sources": survey_reference.sources,
                    "reference_preparation": "Weight eligible survey days to the represented residents using the survey fallback levels.",
                })
            return metric

    def _plot_metric_table(
        self,
        values: pl.DataFrame,
        *,
        name: MetricName,
        by_zone: ZoneDimensions | None,
        by_variable: VariableDimension | None,
        normalize_by: NormalizeBy | None,
        normalize_scope: NormalizeScope | None,
        reference: MetricReference,
        reference_view: ReferenceView,
        scenarios: str | list[str] | tuple[str, ...] | None,
        show_sensitivity: bool,
        width: int,
        height: int,
        labels: bool,
        n_largest: int | None,
        min_value: float | None,
        min_share: float | None,
        max_line_width: float,
        min_line_width: float,
    ):
        """Render a computed metric table without retaining run state."""
        values, scenario_titles = self._plot_sensitivity_scope(values, show_sensitivity)
        # The metric already selected scenarios before plot labels were made.
        if show_sensitivity:
            scenarios = None
        spec = METRIC_SPECS[name]
        metric_column = self._metric_column(spec.quantity, normalize_by)
        zone_columns = self._zone_columns(by_zone)
        zone_column = zone_columns[0] if len(zone_columns) == 1 else None
        variable_column = self._variable_column(by_variable) if by_variable is not None else None
        group_columns = zone_columns + ([variable_column] if variable_column is not None else [])
        reference_kind = self._reference_kind(reference)
        plot_metric_column = (
            "gap"
            if reference_kind != "none" and reference_view == "gap"
            else metric_column
        )
        plot_title = self._plot_title(
            spec.quantity,
            by_zone=by_zone,
            by_variable=by_variable,
            normalize_by=normalize_by,
            reference_kind=reference_kind,
            reference_view=reference_view,
        )
        if "step" in values.columns and values["step"].n_unique() > 1:
            return plot_metric_over_iterations(
                values,
                metric=plot_metric_column,
                title=plot_title,
                dimension_columns=group_columns + (
                    ["series"] if "series" in values.columns else []
                ),
                scenario_titles=scenario_titles,
                width=width,
                height=height,
            )
        if by_zone is None and by_variable is None:
            raise ValueError('output="plot" needs `by_zone` or `by_variable`.')
        if len(zone_columns) > 1:
            if by_variable is not None:
                raise ValueError("OD flow plots do not support `by_variable` yet.")
            if zone_columns != ["origin_zone_id", "destination_zone_id"]:
                raise ValueError(
                    'output="plot" with multiple zone dimensions only supports '
                    'by_zone=["origin_zone", "destination_zone"].'
                )
            return plot_metric_flows_by_zone(
                self._maps(),
                values,
                metric=plot_metric_column,
                origin_column="origin_zone_id",
                destination_column="destination_zone_id",
                title=plot_title,
                scenario_titles=scenario_titles,
                width=width,
                height=height,
                labels=labels,
                n_largest=100 if n_largest is None else n_largest,
                min_value=min_value,
                min_share=min_share,
                max_line_width=max_line_width,
                min_line_width=min_line_width,
            )
        if zone_column is not None and by_variable is not None:
            return plot_metric_grid_by_zone(
                self._maps(),
                values,
                metric=plot_metric_column,
                zone_column=zone_column,
                variable_column=variable_column,
                title=plot_title,
                scenario_titles=scenario_titles,
                diverging_center=0.0 if plot_metric_column == "gap" else None,
                width=width,
                height=height,
                labels=labels,
            )
        if zone_column is not None:
            return plot_metric_by_zone(
                self._maps(),
                values,
                metric=plot_metric_column,
                zone_column=zone_column,
                title=plot_title,
                scenario_titles=scenario_titles,
                diverging_center=0.0 if plot_metric_column == "gap" else None,
                width=width,
                height=height,
                labels=labels,
            )
        return plot_metric_by_dimension(
            values,
            dimension=variable_column,
            metric=plot_metric_column,
            yaxis_title=plot_metric_column.replace("_", " "),
            title=plot_title,
            scenarios=None if reference_kind != "none" else scenarios,
            scenario_titles=scenario_titles,
            width=width,
            height=height,
        )

    def _plot_sensitivity_scope(self, values: pl.DataFrame, show_sensitivity: bool):
        """Give each plotted scenario and sensitivity case its own series."""
        titles = self.results.scenario_titles
        if "sensitivity_case" not in values.columns:
            return values, titles
        if not show_sensitivity:
            return values.filter(pl.col("sensitivity_case") == "base"), titles

        cases = {"base": "base"}
        for case in self.results.sensitivity_cases:
            if case is not None:
                parameter = case.parameter_label or case.parameter_name or case.case_id
                variation = case.variation_label or case.case_id
                cases[case.case_id] = f"{parameter} {variation}"

        pairs = values.select("scenario", "sensitivity_case").unique(maintain_order=True)
        mappings = []
        for scenario, case_id in pairs.iter_rows():
            # A length prefix prevents a scenario or case name from colliding.
            key = f"{len(scenario)}:{scenario}{case_id}"
            label = f"{titles.get(scenario, scenario)} · {cases.get(case_id, case_id)}"
            mappings.append((scenario, case_id, key, label))
        counts = {}
        for _, _, _, label in mappings:
            counts[label] = counts.get(label, 0) + 1
        plot_titles = {
            key: label if counts[label] == 1 else f"{label} ({scenario}, {case_id})"
            for scenario, case_id, key, label in mappings
        }
        if not mappings:
            return values, plot_titles
        scope = pl.DataFrame(
            [(scenario, case_id, key) for scenario, case_id, key, _ in mappings],
            schema=["scenario", "sensitivity_case", "_plot_series"],
            orient="row",
        )
        return (
            values.join(scope, on=["scenario", "sensitivity_case"], how="left")
            .drop("scenario").rename({"_plot_series": "scenario"}),
            plot_titles,
        )

    def _render_scoped_plot(self, values, show_sensitivity, renderer):
        """Apply the same case selection to every type of plot."""
        values, titles = self._plot_sensitivity_scope(values, show_sensitivity)
        return renderer(values, titles)

    def _validate_metric_arguments(
        self,
        *,
        quantity: str,
        indicator: str | None,
        by_zone: ZoneDimensions | None,
        by_variable: VariableDimension | None,
        normalize_by: NormalizeBy | None,
        normalize_scope: NormalizeScope | None,
        reference: MetricReference,
        reference_view: ReferenceView,
        iterations: IterationSelector,
        home_zone_ids: DemandGroupSelector,
        csp: DemandGroupSelector,
        modes: DemandGroupSelector,
    ) -> None:
        """Reject unsupported metric requests before creating an asset."""
        self._validate_grouping(by_zone=by_zone, by_variable=by_variable)
        self._validate_normalization(
            normalize_by=normalize_by,
            normalize_scope=normalize_scope,
            by_zone=by_zone,
            by_variable=by_variable,
        )
        self._validate_demand_group_filters(
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        reference_kind = self._reference_kind(reference)
        self._validate_reference_view(reference_view, reference_kind=reference_kind)
        if reference_kind == "external" and self._has_metric_filter(
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        ):
            raise ValueError("External references are not available with metric filters.")
        if reference_kind == "external" and indicator is None:
            raise ValueError(f"No reference is available for {quantity}.")
        if reference_kind == "external" and by_zone is not None:
            raise ValueError("External references are not available by zone.")
        if (
            reference_kind == "external"
            and by_variable not in REFERENCE_DIMENSIONS
            and by_variable is not None
        ):
            raise ValueError(
                "External references are available by mode, activity, distance_bin, "
                f"or time_bin. Received by_variable={by_variable!r}."
            )

    def mean_utility(self, **kwargs) -> Metric | RenderedRequest:
        """Return mean plan utility across the represented population."""
        return self.metric("mean_utility", **kwargs)

    def trip_count(self, **kwargs) -> Metric | RenderedRequest:
        """Return trip counts, optionally split and normalized."""
        return self.metric("trip_count", **kwargs)

    def travel_distance(self, **kwargs) -> Metric | RenderedRequest:
        """Return travelled distance, optionally split and normalized."""
        return self.metric("travel_distance", **kwargs)

    def travel_time(self, **kwargs) -> Metric | RenderedRequest:
        """Return travelled time, optionally split and normalized."""
        return self.metric("travel_time", **kwargs)

    def cost(self, **kwargs) -> Metric | RenderedRequest:
        """Return travelled cost, optionally split and normalized."""
        return self.metric("cost", **kwargs)

    def ghg_emissions(self, **kwargs) -> Metric | RenderedRequest:
        """Return greenhouse gas emissions, optionally split and normalized."""
        return self.metric("ghg_emissions", **kwargs)

    def immobility(
        self,
        *,
        reference: MetricReference = None,
        compare_with=None,
        steps: IterationSelector = "last",
        output: MetricOutput = "table",
        show_sensitivity: bool = False,
        width: int = 820,
        height: int = 480,
    ) -> Metric | RenderedRequest:
        """Declare immobility by country and socio-professional category."""
        validate_output(output)
        if compare_with is not None and compare_with != "survey":
            raise ValueError("Immobility compare_with only supports 'survey'.")
        if compare_with is not None and reference is not None:
            raise ValueError("Use either reference or compare_with, not both.")
        if compare_with is not None and output != "table":
            raise ValueError("Immobility compare_with currently supports summary tables only.")
        reference_kind = self._reference_kind(reference)
        if reference_kind == "scenario":
            raise ValueError("Scenario references are not available for immobility yet.")
        if output == "plot" and self.results.has_multiple_iterations(steps):
            raise ValueError('Immobility plots require one selected step.')
        plan_steps = self._tables_by_step("plan_steps", iterations=steps)
        demand_groups = self._tables_by_step("demand_groups", iterations=steps)
        survey_immobility = (
            SurveyImmobilityReference(
                surveys=self.results.surveys,
                is_weekday=self.results.is_weekday,
                allow_missing=compare_with == "survey",
            )
            if reference_kind == "external" or compare_with == "survey"
            else None
        )
        sources = survey_sources(self.results.surveys) if compare_with == "survey" else None
        calculation = Immobility(
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            transport_zones=self.results.transport_zones,
            survey_immobility=survey_immobility,
            survey_comparison=compare_with == "survey",
        )

        def compute_iteration(iteration: int) -> pl.DataFrame:
            iteration_calculation = Immobility(
                plan_steps=self._tables_by_step(
                    "plan_steps",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                demand_groups=self._tables_by_step(
                    "demand_groups",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                transport_zones=self.results.transport_zones,
                survey_immobility=survey_immobility,
                survey_comparison=compare_with == "survey",
            )
            return iteration_calculation._get()

        metric = self._metric_asset(
            name="immobility",
            dependencies=[calculation],
            planned_outputs=self._planned_outputs(plan_steps + demand_groups),
            query={"reference": reference, "compare_with": compare_with, "iterations": steps},
            compute=calculation._get,
            compute_iteration=compute_iteration,
        )

        def compute_lane(iteration):
            selected_step = "last" if self.results.uses_last_iteration(steps) else iteration
            values = calculation.iteration_by_replication(
                self._table("plan_steps", iterations=selected_step),
                self._table("demand_groups", iterations=selected_step),
            )
            return MetricLaneResult(values)

        def finish_lanes(parts):
            values = calculation.combine_replications(pl.concat([part.values for part in parts]))
            if survey_immobility is not None:
                values = calculation._with_survey_reference(
                    values, survey_immobility._get(), comparison=compare_with == "survey",
                    sources=sources,
                )
            return values

        metric.compute_lane = compute_lane
        metric.finish_lanes = finish_lanes
        self._declare_lane_demand(metric, plan_steps + demand_groups)
        if output == "plot":
            if reference_kind == "external":
                return RenderedRequest(metric, lambda values: self._render_scoped_plot(
                    values, show_sensitivity,
                    lambda scoped, titles: plot_reference_metric_by_dimension(
                        scoped, dimension="csp", metric="n_persons_imm", title="Immobility",
                        scenario_titles=titles, width=width, height=height,
                    ),
                ))
            return RenderedRequest(metric, lambda values: self._render_scoped_plot(
                values, show_sensitivity,
                lambda scoped, titles: plot_metric_by_dimension(
                    scoped, dimension="csp", metric="n_persons_imm", yaxis_title="Immobile persons",
                    title="Immobility", scenario_titles=titles, width=width, height=height,
                ),
            ))
        return metric

    def modal_share_evolution(self, **options):
        """Declare mode shares or changes over selected steps."""
        return modal_share_evolution(self, **options)

    def zone_map(self, **options):
        """Declare one map per selected scenario and step."""
        from .zone_map import zone_map
        return zone_map(self, **options)

    def od_flows(self, **options):
        """Declare represented origin–destination flows."""
        from .od_flows import od_flows
        return od_flows(self, **options)

    def demand_group_metric(self, **options):
        """Declare a weighted metric by residential demand group."""
        from .demand_group_metric import demand_group_metric
        return demand_group_metric(self.results, **options)

    def travel_indicators(self, **options):
        """Declare combined model-versus-survey travel indicators."""
        from .travel_indicators import travel_indicators
        return travel_indicators(self.results, **options)

    def modal_share_delta_animation(self, **options):
        """Declare animated maps of per-step mode changes."""
        return modal_share_delta_animation(self, **options)

    def travel_cost_comparison(self, ref_costs, **options):
        """Declare a comparison with observed travel costs."""
        return travel_cost_comparison(self.results, ref_costs, **options)

    def car_traffic(self, **options):
        """Declare congestion geometry for selected steps."""
        return network_output(self.results, "car_traffic", **options)

    def routing(self, **options):
        """Declare route geometry for the configured scenarios."""
        return network_output(self.results, "routing", **options)

    def public_transport_network(self, **options):
        """Declare public-transport network geometry."""
        return network_output(self.results, "public_transport_network", **options)

    def calibration_loss(self, **options):
        """Declare a calibration loss diagnostic."""
        return diagnostic(self.results, "calibration_loss", **options)

    def trip_pattern_entropy(self, **options):
        """Declare a trip-pattern entropy diagnostic."""
        return diagnostic(self.results, "trip_pattern_entropy", **options)

    def trip_count_distribution(self, **options):
        """Declare a trip-count distribution diagnostic."""
        return diagnostic(self.results, "trip_count_distribution", **options)

    def transition_waterfall(self, **options):
        """Declare a transition waterfall for the configured runs."""
        return transition_waterfall(self.results, **options)

    def trip_count_by_demand_group(
        self,
        *,
        steps: IterationSelector = "last",
        inner_zone_residents_only: bool = False,
        output: MetricOutput = "table",
        mask_outliers: bool = False,
        show_sensitivity: bool = False,
        width: int = 760,
        height: int = 460,
        labels: bool = True,
    ) -> Metric | RenderedRequest:
        """Declare trip count and trips per person by demand group."""
        validate_output(output)
        if output == "plot" and self.results.has_multiple_iterations(steps):
            raise ValueError("Demand-group maps require one selected step.")
        if type(mask_outliers) is not bool or type(inner_zone_residents_only) is not bool:
            raise TypeError("mask_outliers and inner_zone_residents_only must be booleans.")
        inner_transport_zones = self.results.transport_zones if inner_zone_residents_only else None
        plan_steps = self._tables_by_step("plan_steps", iterations=steps)
        demand_groups = self._tables_by_step("demand_groups", iterations=steps)
        calculation = TripCountByDemandGroup(
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            inner_transport_zones=inner_transport_zones,
        )

        def compute_iteration(iteration: int) -> pl.DataFrame:
            iteration_calculation = TripCountByDemandGroup(
                plan_steps=self._tables_by_step(
                    "plan_steps",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                demand_groups=self._tables_by_step(
                    "demand_groups",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                inner_transport_zones=inner_transport_zones,
            )
            return iteration_calculation._get()

        metric = self._metric_asset(
            name="trip_count_by_demand_group",
            dependencies=[calculation],
            planned_outputs=self._planned_outputs(plan_steps + demand_groups),
            query={"iterations": steps, "inner_zone_residents_only": inner_zone_residents_only},
            compute=calculation._get,
            compute_iteration=compute_iteration,
        )

        def compute_lane(iteration):
            selected_step = "last" if self.results.uses_last_iteration(steps) else iteration
            values = calculation.iteration_by_replication(
                self._table("plan_steps", iterations=selected_step),
                self._table("demand_groups", iterations=selected_step),
            )
            return MetricLaneResult(values)

        metric.compute_lane = compute_lane
        metric.finish_lanes = lambda parts: calculation.combine_replications(
            pl.concat([part.values for part in parts])
        )
        self._declare_lane_demand(metric, plan_steps + demand_groups)
        if output == "plot":
            def render(values):
                zones = values.group_by(["scenario", "sensitivity_case", "day_type", "step", "home_zone_id"]).agg(
                    pl.col("n_trips").sum(), pl.col("n_persons").sum(),
                ).with_columns(
                    (pl.col("n_trips") / pl.col("n_persons").clip(1e-12)).alias("n_trips_per_person")
                )
                if mask_outliers:
                    zones = _mask_zone_outliers(
                        zones, transport_zones=self.results.transport_zones, zone_column="home_zone_id",
                        metric="n_trips_per_person", groups=["scenario", "sensitivity_case", "day_type", "step"],
                    )
                return self._render_scoped_plot(
                    zones, show_sensitivity,
                    lambda scoped, titles: plot_metric_by_zone(
                        self._maps(), scoped, metric="n_trips_per_person", zone_column="home_zone_id",
                        title="Trips per person", scenario_titles=titles, width=width, height=height, labels=labels,
                    ),
                )
            return RenderedRequest(metric, render)
        return metric

    def activity_duration_distribution(
        self,
        *,
        reference: MetricReference = None,
        compare_with=None,
        steps: IterationSelector = "last",
        bin_width_minutes: int = 15,
        inner_zone_residents_only: bool = False,
        output: MetricOutput = "table",
        show_sensitivity: bool = False,
        width: int = 900,
        height: int = 520,
        destination: str | Path | None = None,
        overwrite: bool = False,
    ) -> Metric | RenderedRequest:
        """Declare activity duration distributions as a table or plot."""
        if compare_with is not None and compare_with != "survey":
            raise ValueError("Activity duration compare_with only supports 'survey'.")
        if compare_with is not None and reference is not None:
            raise ValueError("Use either reference or compare_with, not both.")
        if compare_with is not None and output != "table":
            raise ValueError("Activity duration survey comparisons currently support summary tables only.")
        validate_output(output)
        if destination is not None and (output != "plot" or not isinstance(destination, (str, Path))):
            raise ValueError("destination requires a plot and must be a path.")
        if type(overwrite) is not bool:
            raise TypeError("overwrite must be a boolean.")
        reference_kind = "external" if compare_with == "survey" else self._reference_kind(reference)
        if reference_kind == "scenario":
            raise ValueError("Scenario references are not available for activity duration distributions yet.")
        if output == "plot" and self.results.has_multiple_iterations(steps):
            raise ValueError(
                'output="plot" currently supports only one step. '
                'Use steps="last" or one step number, or use output="table".'
            )
        plan_steps = self._tables_by_step("plan_steps", iterations=steps)
        demand_groups = self._tables_by_step("demand_groups", iterations=steps) if inner_zone_residents_only else []
        inner_transport_zones = self.results.transport_zones if inner_zone_residents_only else None
        survey_steps = self.results.survey_reference_plan_steps if reference_kind == "external" else None
        if compare_with == "survey":
            survey_steps = survey_steps.full_population_reference()
        calculation = ActivityDurationDistribution(
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            inner_transport_zones=inner_transport_zones,
            reference_plan_steps=survey_steps if reference_kind == "external" else None,
            scenario_cases=[(item.name, item.sensitivity_case_id) for item in self.results.expanded_scenarios],
            day_type=self.results.day_type,
            iterations=self.results.selected_iterations(steps),
            replications=self.results.replications,
            bin_width_minutes=bin_width_minutes,
            comparison=compare_with == "survey",
        )

        def compute_iteration(iteration: int) -> pl.DataFrame:
            iteration_calculation = ActivityDurationDistribution(
                plan_steps=self._tables_by_step(
                    "plan_steps",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                demand_groups=self._tables_by_step(
                    "demand_groups", iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ) if inner_zone_residents_only else [],
                inner_transport_zones=inner_transport_zones,
                reference_plan_steps=(
                    survey_steps
                    if reference_kind == "external"
                    else None
                ),
                scenario_cases=[(item.name, item.sensitivity_case_id) for item in self.results.expanded_scenarios],
                day_type=self.results.day_type,
                iterations=[iteration],
                replications=self.results.replications,
                bin_width_minutes=bin_width_minutes,
                comparison=compare_with == "survey",
            )
            return iteration_calculation._get()

        metric = self._metric_asset(
            name="activity_duration_distribution",
            dependencies=[calculation],
            planned_outputs=self._planned_outputs(plan_steps + demand_groups),
            query={
                "reference": reference,
                "compare_with": compare_with,
                "iterations": steps,
                "bin_width_minutes": bin_width_minutes,
                "inner_zone_residents_only": inner_zone_residents_only,
            },
            compute=calculation._get,
            compute_iteration=compute_iteration,
        )

        def compute_lane(iteration):
            coordinator = get_current_asset_resolver().result_coordinator
            contexts = [context for context in self.results.run_contexts
                        if context.run.pooled_run is coordinator]
            selected_step = "last" if self.results.uses_last_iteration(steps) else iteration
            lane_calculation = ActivityDurationDistribution(
                plan_steps=[], reference_plan_steps=calculation.reference_plan_steps,
                scenario_cases=list(dict.fromkeys((context.scenario, context.sensitivity_case_id) for context in contexts)),
                day_type=self.results.day_type, iterations=[iteration],
                replications=list(dict.fromkeys(context.replication for context in contexts)),
                bin_width_minutes=bin_width_minutes,
                inner_transport_zones=inner_transport_zones,
                comparison=compare_with == "survey",
            )
            values = lane_calculation.iteration_by_replication(
                iteration, self._table("plan_steps", iterations=selected_step),
                self._table("demand_groups", iterations=selected_step) if inner_zone_residents_only else None,
            )
            return MetricLaneResult(values)

        metric.compute_lane = compute_lane
        metric.finish_lanes = lambda parts: (
            calculation.comparison_table(pl.concat([part.values for part in parts], how="vertical_relaxed"))
            if compare_with == "survey" else
            calculation.combine_replications(pl.concat([part.values for part in parts], how="vertical_relaxed"))
        )
        self._declare_lane_demand(metric, plan_steps + demand_groups)
        if output == "plot":
            def render(values):
                figure = self._render_scoped_plot(
                    values, show_sensitivity,
                    lambda scoped, titles: plot_activity_duration_distribution(
                        scoped, scenario_titles=titles, width=width, height=height,
                    ),
                )
                if destination is None:
                    return figure
                return ArtifactExport(Path(destination), lambda path: figure.write_image(path), overwrite=overwrite)
            return RenderedRequest(metric, render, result_type="plot" if destination is None else "artifact",
                                   explain_metadata={"exports": [] if destination is None else [str(destination)]})
        return metric

    def activity_time_series(
        self,
        *,
        reference: MetricReference = None,
        steps: IterationSelector = "last",
        interval_minutes: int = 15,
        inner_zone_residents_only: bool = False,
        output: MetricOutput = "table",
        plot_mode: str = "stacked",
        show_sensitivity: bool = False,
        width: int = 980,
        height: int = 560,
        destination: str | Path | None = None,
        overwrite: bool = False,
    ) -> Metric | RenderedRequest:
        """Declare average activity occupancy as a table or plot."""
        validate_output(output)
        if destination is not None and (output != "plot" or not isinstance(destination, (str, Path))):
            raise ValueError("destination requires a plot and must be a path.")
        if type(overwrite) is not bool:
            raise TypeError("overwrite must be a boolean.")
        if plot_mode not in {"stacked", "activity_panels"}:
            raise ValueError("plot_mode must be 'stacked' or 'activity_panels'.")
        reference_kind = self._reference_kind(reference)
        if reference_kind == "scenario":
            raise ValueError("Scenario references are not available for activity time series yet.")
        if output == "plot" and self.results.has_multiple_iterations(steps):
            raise ValueError(
                'output="plot" currently supports only one step. '
                'Use steps="last" or one step number, or use output="table".'
            )
        plan_steps = self._tables_by_step("plan_steps", iterations=steps)
        demand_groups = self._tables_by_step("demand_groups", iterations=steps)
        inner_transport_zones = self.results.transport_zones if inner_zone_residents_only else None
        calculation = ActivityTimeSeries(
            plan_steps=plan_steps,
            demand_groups=demand_groups,
            inner_transport_zones=inner_transport_zones,
            reference_plan_steps=self.results.survey_reference_plan_steps if reference_kind == "external" else None,
            scenario_cases=[(item.name, item.sensitivity_case_id) for item in self.results.expanded_scenarios],
            day_type=self.results.day_type,
            iterations=self.results.selected_iterations(steps),
            replications=self.results.replications,
            interval_minutes=interval_minutes,
        )

        def compute_iteration(iteration: int) -> pl.DataFrame:
            iteration_calculation = ActivityTimeSeries(
                plan_steps=self._tables_by_step(
                    "plan_steps",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                demand_groups=self._tables_by_step(
                    "demand_groups",
                    iterations="last" if self.results.uses_last_iteration(steps) else iteration,
                ),
                inner_transport_zones=inner_transport_zones,
                reference_plan_steps=(
                    self.results.survey_reference_plan_steps
                    if reference_kind == "external"
                    else None
                ),
                scenario_cases=[(item.name, item.sensitivity_case_id) for item in self.results.expanded_scenarios],
                day_type=self.results.day_type,
                iterations=[iteration],
                replications=self.results.replications,
                interval_minutes=interval_minutes,
            )
            return iteration_calculation._get()

        metric = self._metric_asset(
            name="activity_time_series",
            dependencies=[calculation],
            planned_outputs=self._planned_outputs(plan_steps + demand_groups),
            query={
                "reference": reference,
                "iterations": steps,
                "interval_minutes": interval_minutes,
                "inner_zone_residents_only": inner_zone_residents_only,
            },
            compute=calculation._get,
            compute_iteration=compute_iteration,
        )

        def compute_lane(iteration):
            coordinator = get_current_asset_resolver().result_coordinator
            contexts = [context for context in self.results.run_contexts
                        if context.run.pooled_run is coordinator]
            selected_step = "last" if self.results.uses_last_iteration(steps) else iteration
            lane_calculation = ActivityTimeSeries(
                plan_steps=[], demand_groups=[], reference_plan_steps=calculation.reference_plan_steps,
                scenario_cases=list(dict.fromkeys((context.scenario, context.sensitivity_case_id) for context in contexts)),
                day_type=self.results.day_type, iterations=[iteration],
                replications=list(dict.fromkeys(context.replication for context in contexts)),
                interval_minutes=interval_minutes,
                inner_transport_zones=inner_transport_zones,
            )
            values = lane_calculation.series_by_replication(
                iteration=iteration,
                plan_steps_asset=self._table("plan_steps", iterations=selected_step),
                demand_groups_asset=self._table("demand_groups", iterations=selected_step),
            )
            return MetricLaneResult(values)

        metric.compute_lane = compute_lane
        metric.finish_lanes = lambda parts: calculation.combine_replications(
            pl.concat([part.values for part in parts], how="vertical_relaxed")
        )
        self._declare_lane_demand(metric, plan_steps + demand_groups)
        if output == "plot":
            def render(values):
                figure = self._render_scoped_plot(
                    values, show_sensitivity,
                    lambda scoped, titles: plot_activity_time_series(
                        scoped, scenario_titles=titles, width=width, height=height, plot_mode=plot_mode,
                    ),
                )
                if destination is None:
                    return figure
                return ArtifactExport(Path(destination), lambda path: figure.write_image(path), overwrite=overwrite)
            return RenderedRequest(metric, render, result_type="plot" if destination is None else "artifact",
                                   explain_metadata={"exports": [] if destination is None else [str(destination)]})
        return metric

    def opportunity_occupation(
        self,
        *,
        activity: str | None = None,
        inner_zone_residents_only: bool = True,
        mask_outliers: bool = False,
        steps: IterationSelector = "last",
        output: MetricOutput = "table",
        show_sensitivity: bool = False,
        scenarios: str | list[str] | tuple[str, ...] | None = None,
        width: int = 760,
        height: int = 460,
        labels: bool = True,
    ) -> Metric | RenderedRequest:
        """Declare opportunity occupation as a table or plot."""
        validate_output(output)
        if type(mask_outliers) is not bool:
            raise TypeError("mask_outliers must be a boolean.")
        opportunities = self._table("opportunities")
        plan_steps = self._tables_by_step("plan_steps", iterations=steps)
        demand_groups = self._tables_by_step("demand_groups", iterations=steps) if inner_zone_residents_only else []

        def compute() -> pl.DataFrame:
            values = self._opportunity_occupation(
                inner_zone_residents_only=inner_zone_residents_only,
                iterations=steps,
            )
            values = self._filter_scenarios(values, scenarios=scenarios)
            if activity is not None:
                values = values.filter(pl.col("activity") == activity)
            return values

        def compute_iteration(iteration: int) -> pl.DataFrame:
            values = self._opportunity_occupation(
                inner_zone_residents_only=inner_zone_residents_only,
                iterations="last" if self.results.uses_last_iteration(steps) else iteration,
            )
            values = self._filter_scenarios(values, scenarios=scenarios)
            if activity is not None:
                values = values.filter(pl.col("activity") == activity)
            return values

        metric = self._metric_asset(
            name="opportunity_occupation",
            dependencies=[opportunities, *plan_steps, *demand_groups, self.results.transport_zones],
            planned_outputs=self._planned_outputs([opportunities, *plan_steps, *demand_groups]),
            query={
                "activity": activity,
                "inner_zone_residents_only": inner_zone_residents_only,
                "iterations": steps,
                "scenarios": scenarios,
                "resident_scope_version": 2,
            },
            compute=compute,
            compute_iteration=compute_iteration,
        )

        def compute_lane(iteration):
            selected_step = "last" if self.results.uses_last_iteration(steps) else iteration
            values = self._opportunity_occupation_by_replication(
                opportunities=self._table("opportunities")._get(),
                plan_steps=self._table("plan_steps", iterations=selected_step)._get(),
                demand_groups=(self._table("demand_groups", iterations=selected_step)._get()
                               if inner_zone_residents_only else None),
                iteration=iteration, inner_zone_residents_only=inner_zone_residents_only,
            )
            return MetricLaneResult(values)

        def finish_lanes(parts):
            values = self._combine_opportunity_replications(pl.concat([part.values for part in parts]))
            values = self._filter_scenarios(values, scenarios=scenarios)
            return values.filter(pl.col("activity") == activity) if activity is not None else values

        metric.compute_lane = compute_lane
        metric.finish_lanes = finish_lanes
        self._declare_lane_demand(metric, [opportunities, *plan_steps, *demand_groups])
        if output == "plot":
            def plotted(values):
                if not mask_outliers:
                    return values
                return _mask_zone_outliers(
                    values, transport_zones=self.results.transport_zones, zone_column="transport_zone_id",
                    metric="opportunity_occupation",
                    groups=["scenario", "sensitivity_case", "day_type", "step", "activity"],
                )
            if activity is not None:
                return RenderedRequest(metric, lambda values: self._render_scoped_plot(
                    plotted(values), show_sensitivity,
                    lambda scoped, titles: plot_metric_by_zone(
                        self._maps(),
                        scoped,
                        metric="opportunity_occupation",
                        zone_column="transport_zone_id",
                        title=f"Opportunity occupation for {activity}",
                        scenario_titles=titles,
                        width=width,
                        height=height,
                        labels=labels,
                    ),
                ))
            return RenderedRequest(metric, lambda values: self._render_scoped_plot(
                plotted(values), show_sensitivity,
                lambda scoped, titles: plot_metric_grid_by_zone(
                    self._maps(),
                    scoped,
                    metric="opportunity_occupation",
                    zone_column="transport_zone_id",
                    variable_column="activity",
                    title="Opportunity occupation by destination zone and activity",
                    scenario_titles=titles,
                    width=width,
                    height=height,
                    labels=labels,
                ),
            ))
        return metric

    def _opportunity_occupation(
        self,
        *,
        inner_zone_residents_only: bool,
        iterations: IterationSelector,
    ) -> pl.DataFrame:
        """Return opportunity occupation by selected iteration and replication."""
        opportunities = self._table("opportunities")._get()
        plan_steps_assets = self._tables_by_step(
            "plan_steps",
            iterations=iterations,
        )
        values = []
        for iteration, plan_steps_asset in zip(
            self.results.selected_iterations(iterations),
            plan_steps_assets,
        ):
            try:
                values.append(
                    self._opportunity_occupation_iteration(
                        opportunities=opportunities,
                        plan_steps=plan_steps_asset._get(),
                        demand_groups=(self._table(
                            "demand_groups", iterations="last" if self.results.uses_last_iteration(iterations) else iteration,
                        )._get() if inner_zone_residents_only else None),
                        iteration=iteration,
                        inner_zone_residents_only=inner_zone_residents_only,
                    )
                )
            finally:
                release_scoped_run_tables(iteration)
        return pl.concat(values, how="vertical_relaxed")

    def _opportunity_occupation_iteration(
        self,
        *,
        opportunities: pl.LazyFrame,
        plan_steps: pl.LazyFrame,
        demand_groups: pl.LazyFrame | None,
        iteration: int,
        inner_zone_residents_only: bool,
    ) -> pl.DataFrame:
        """Aggregate one iteration before loading another run state."""
        return self._combine_opportunity_replications(
            self._opportunity_occupation_by_replication(
                opportunities=opportunities, plan_steps=plan_steps, demand_groups=demand_groups,
                iteration=iteration, inner_zone_residents_only=inner_zone_residents_only,
            )
        )

    def _opportunity_occupation_by_replication(
        self, *, opportunities: pl.LazyFrame, plan_steps: pl.LazyFrame, demand_groups: pl.LazyFrame | None,
        iteration: int, inner_zone_residents_only: bool,
    ) -> pl.DataFrame:
        """Keep occupied duration and capacity for each seed and destination."""
        if inner_zone_residents_only:
            plan_steps = add_demand_group_columns(plan_steps, demand_groups, ["home_zone_id"])
            if "home_zone_id" not in plan_steps.collect_schema().names():
                raise ValueError("Opportunity occupation needs home zones in plan steps or demand groups.")
            plan_steps = filter_plan_steps_to_inner_zone_residents(
                plan_steps,
                self.results.transport_zones,
            )

        plan_schema = set(plan_steps.collect_schema().names())
        duration_expr = self._activity_duration_expr(plan_schema)
        if "activity_seq_id" in plan_schema:
            plan_steps = plan_steps.filter(pl.col("activity_seq_id") != 0)

        transport_zones = pl.DataFrame(
            self.results.transport_zones._get().drop("geometry", axis=1, errors="ignore")
        ).with_columns(pl.col("transport_zone_id").cast(pl.String))
        destination_flags = transport_zones.select(
            pl.col("transport_zone_id").alias("to"),
            pl.col("is_inner_zone").alias("destination_is_inner_zone"),
        ).lazy()

        opportunity_schema = set(opportunities.collect_schema().names())
        missing_columns = {"to", "activity", "opportunity_capacity"}.difference(
            opportunity_schema
        )
        if missing_columns:
            raise ValueError(
                "Opportunity occupation needs these missing opportunity column(s): "
                + ", ".join(sorted(missing_columns))
                + "."
            )

        scoped_opportunities = (
            opportunities
            .select(SCOPE_COLUMNS + ["to", "activity", "opportunity_capacity"])
            .with_columns(
                pl.lit(iteration, dtype=pl.Int32).alias("step"),
                pl.col("to").cast(pl.String),
                pl.col("activity").cast(pl.String),
                pl.col("opportunity_capacity").cast(pl.Float64),
            )
            .group_by(SCOPE_COLUMNS + ["to", "activity"])
            .agg(opportunity_capacity=pl.col("opportunity_capacity").sum())
        )
        occupied_duration = (
            plan_steps
            .with_columns(
                pl.col("to").cast(pl.String),
                pl.col("activity").cast(pl.String),
                duration=duration_expr,
            )
            .group_by(SCOPE_COLUMNS + ["to", "activity"])
            .agg(duration=pl.col("duration").sum())
        )
        per_replication = (
            scoped_opportunities
            .join(destination_flags, on="to", how="left")
            .join(occupied_duration, on=SCOPE_COLUMNS + ["to", "activity"], how="left")
            .with_columns(
                duration=pl.col("duration").fill_null(0.0),
                opportunity_occupation=(
                    pl.col("duration").fill_null(0.0)
                    / pl.col("opportunity_capacity").clip(1e-12)
                ),
            )
        )
        return per_replication.rename({"to": "transport_zone_id"}).collect(engine="streaming")

    @staticmethod
    def _combine_opportunity_replications(per_replication: pl.DataFrame) -> pl.DataFrame:
        """Average destination occupancy across seeds."""
        output_columns = RESULT_COLUMNS + [
            "transport_zone_id",
            "activity",
            "destination_is_inner_zone",
        ]
        return (
            per_replication.lazy()
            .group_by(output_columns)
            .agg(
                opportunity_capacity=pl.col("opportunity_capacity").mean(),
                duration=pl.col("duration").mean(),
                opportunity_occupation=pl.col("opportunity_occupation").mean(),
                opportunity_occupation_std=pl.col("opportunity_occupation").std(),
                n_replications=pl.col("replication").n_unique().cast(pl.UInt32),
            )
            .sort(output_columns)
            .collect(engine="streaming")
        )

    def _maps(self) -> TransportZoneMaps:
        """Return cached transport-zone map helpers for this result set."""
        if self._transport_zone_maps is None:
            population = getattr(self.results.first_run, "population", None)
            if not callable(getattr(population, "_get", None)):
                population = None
            self._transport_zone_maps = TransportZoneMaps(
                self.results.transport_zones,
                population=population,
            )
        return self._transport_zone_maps

    def _with_external_reference(
        self,
        values: pl.DataFrame,
        *,
        by_variable: VariableDimension | None,
        indicator: str,
        metric_column: str,
        normalize_by: NormalizeBy | None,
        normalize_scope: NormalizeScope | None,
        iterations: IterationSelector,
        reference_values: pl.DataFrame | None = None,
    ) -> pl.DataFrame:
        """Add the natural external reference to a normal metric table."""
        if reference_values is None:
            reference_values = self._external_reference_values(
                by_variable=by_variable,
                indicator=indicator,
                metric_column=metric_column,
                normalize_by=normalize_by,
                normalize_scope=normalize_scope,
                iterations=iterations,
            )
        reference_column = f"{metric_column}_reference"
        join_columns = list(RESULT_COLUMNS)
        if by_variable is not None:
            join_columns.append(self._variable_column(by_variable))
        std_column = f"{metric_column}_std"
        joined = (
            values
            .join(reference_values, on=join_columns, how="left")
            .with_columns(
                gap=pl.col(metric_column) - pl.col(reference_column),
                relative_gap=(
                    pl.when(pl.col(reference_column) != 0)
                    .then((pl.col(metric_column) - pl.col(reference_column)) / pl.col(reference_column))
                    .otherwise(None)
                ),
            )
        )
        if std_column in joined.columns:
            joined = joined.with_columns(gap_std=pl.col(std_column))
        else:
            joined = joined.with_columns(gap_std=pl.lit(None, dtype=pl.Float64))

        output_columns = list(values.columns)
        return (
            joined
            .select(
                output_columns
                + [
                    "reference_source",
                    reference_column,
                    "gap",
                    "gap_std",
                    "relative_gap",
                ]
            )
            .sort([column for column in output_columns if column != "n_replications"])
        )

    def _with_external_reference_values(
        self,
        values: pl.DataFrame,
        *,
        by_variable: VariableDimension | None,
        indicator: str,
        metric_column: str,
        normalize_by: NormalizeBy | None,
        normalize_scope: NormalizeScope | None,
        iterations: IterationSelector,
        scenarios: str | list[str] | tuple[str, ...] | None,
        reference_values: pl.DataFrame | None = None,
    ) -> pl.DataFrame:
        """Return model rows and external reference rows in one value table."""
        model_rows = self._filter_scenarios(values, scenarios=scenarios)
        output_columns = list(model_rows.columns)
        reference_column = f"{metric_column}_reference"
        reference_rows = reference_values
        if reference_rows is None:
            reference_rows = self._external_reference_values(
                by_variable=by_variable,
                indicator=indicator,
                metric_column=metric_column,
                normalize_by=normalize_by,
                normalize_scope=normalize_scope,
                iterations=iterations,
            )
        reference_rows = self._filter_scenarios(reference_rows, scenarios=scenarios)
        reference_rows = reference_rows.rename({reference_column: metric_column})

        missing_expressions = []
        if f"{metric_column}_std" in output_columns and f"{metric_column}_std" not in reference_rows.columns:
            missing_expressions.append(pl.lit(None, dtype=pl.Float64).alias(f"{metric_column}_std"))
        if "n_replications" in output_columns and "n_replications" not in reference_rows.columns:
            missing_expressions.append(pl.lit(None, dtype=pl.UInt32).alias("n_replications"))
        if missing_expressions:
            reference_rows = reference_rows.with_columns(missing_expressions)

        model_rows = (
            model_rows
            .with_columns(
                series=pl.lit("model"),
                reference_source=pl.lit(None, dtype=pl.String),
            )
            .select(output_columns + ["series", "reference_source"])
        )
        reference_rows = (
            reference_rows
            .with_columns(series=pl.lit("reference"))
            .select(output_columns + ["series", "reference_source"])
        )
        return (
            pl.concat([model_rows, reference_rows], how="vertical_relaxed")
            .sort([column for column in output_columns if column != "n_replications"] + ["series"])
        )

    def _external_reference_values(
        self,
        *,
        by_variable: VariableDimension | None,
        indicator: str,
        metric_column: str,
        normalize_by: NormalizeBy | None,
        normalize_scope: NormalizeScope | None,
        iterations: IterationSelector,
    ) -> pl.DataFrame:
        """Return external reference values with the same dimensions as metric values."""
        if by_variable is None:
            comparison = (
                self._survey_reference_marginal([], iterations=iterations)
                ._get()
                .filter(pl.col("indicator") == indicator)
                .group_by(RESULT_COLUMNS + ["reference_source"])
                .agg(reference_value=pl.col("reference_value").sum())
            )
            join_columns = RESULT_COLUMNS
            group_columns = RESULT_COLUMNS + ["reference_source"]
        else:
            group_column = self._variable_column(by_variable)
            comparison = (
                self._survey_reference_marginal([group_column], iterations=iterations)
                ._get()
                .filter(pl.col("indicator") == indicator)
                .group_by(RESULT_COLUMNS + ["reference_source", group_column])
                .agg(reference_value=pl.col("reference_value").sum())
            )
            join_columns = RESULT_COLUMNS
            group_columns = RESULT_COLUMNS + ["reference_source", group_column]

        if normalize_by == "person_count":
            if normalize_scope != "study_area":
                raise ValueError('External references only support normalize_scope="study_area".')
            population = self._external_reference_population(iterations=iterations)
            comparison = (
                comparison
                .join(population, on=join_columns, how="left")
                .with_columns(
                    reference_value=pl.col("reference_value") / pl.col("n_persons_reference").clip(1e-12),
                )
                .drop("n_persons_reference")
            )
        elif normalize_by == "metric_total":
            if by_variable is None:
                raise ValueError('normalize_by="metric_total" needs `by_variable` for references.')
            comparison = comparison.with_columns(
                reference_total=pl.col("reference_value").sum().over(RESULT_COLUMNS),
            ).with_columns(
                reference_value=pl.col("reference_value") / pl.col("reference_total").clip(1e-12),
            )

        reference_column = f"{metric_column}_reference"
        return (
            comparison
            .with_columns(pl.col("reference_value").alias(reference_column))
            .select(group_columns + [reference_column])
            .sort(group_columns)
        )

    def _external_reference_population(
        self,
        *,
        iterations: IterationSelector,
    ) -> pl.DataFrame:
        """Return the population represented by the natural external reference."""
        reference_plan_steps = self.results.survey_reference_plan_steps._get()
        reference_schema = reference_plan_steps.collect_schema().names()
        if "home_zone_id" not in reference_schema or "n_persons" not in reference_schema:
            raise ValueError(
                "External references need reference plan steps with home_zone_id and n_persons."
            )

        zones = self.results.transport_zones._get()
        if "geometry" in zones.columns:
            zones = zones.drop(columns="geometry")
        inner_zones = (
            pl.from_pandas(zones)
            .filter(pl.col("is_inner_zone"))
            .select(pl.col("transport_zone_id").cast(pl.String).alias("home_zone_id"))
            .lazy()
        )
        plan_columns = [
            column
            for column in [
                "country",
                "home_zone_id",
                "city_category",
                "csp",
                "n_cars",
                "activity_seq_id",
                "time_seq_id",
                "survey_name",
                "individual_id",
                "day_id",
            ]
            if column in reference_schema
        ]
        if not plan_columns:
            raise ValueError("External reference population could not identify reference plans.")

        reference_population = (
            reference_plan_steps
            .with_columns(pl.col("home_zone_id").cast(pl.String))
            .join(inner_zones, on="home_zone_id", how="inner")
            .select(plan_columns + ["n_persons"])
            .unique()
            .select(n_persons_reference=pl.col("n_persons").cast(pl.Float64).sum())
            .collect(engine="streaming")
        )
        scope = (
            self._table("plan_steps", iterations=iterations)
            ._get()
            .select(RESULT_COLUMNS)
            .unique()
            .collect(engine="streaming")
        )
        return scope.join(reference_population, how="cross")

    def _metric_by_replication(
        self,
        *,
        quantity: str,
        quantity_column: str | None,
        group_columns: list[str],
        inner_zone_residents_only: bool,
        iterations: IterationSelector,
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
        modes: DemandGroupSelector = None,
    ) -> pl.DataFrame:
        """Sum model trips or trip quantities before completing and normalizing the groups."""
        scope = dict(
            group_columns=group_columns,
            inner_zone_residents_only=inner_zone_residents_only,
            iterations=iterations,
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        if quantity == "trip_count":
            values = self._trip_count_by_replication(value_column=quantity, **scope)
        else:
            values = self._weighted_quantity_by_replication(
                quantity_column=quantity_column, output_column=quantity, **scope,
            )
        return values.select(SCOPE_COLUMNS + group_columns + [quantity])

    def _trip_count_by_replication(
        self,
        *,
        group_columns: list[str],
        inner_zone_residents_only: bool,
        iterations: IterationSelector,
        value_column: str,
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
        modes: DemandGroupSelector = None,
    ) -> pl.DataFrame:
        """Return weighted trip counts by replication."""
        plan_steps = self._metric_plan_steps(
            group_columns=group_columns,
            inner_zone_residents_only=inner_zone_residents_only,
            iterations=iterations,
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        return (
            plan_steps
            .filter(pl.col("activity_seq_id") != 0)
            .group_by(SCOPE_COLUMNS + list(group_columns))
            .agg(pl.col("n_persons").cast(pl.Float64).sum().alias(value_column))
            .collect(engine="streaming")
        )

    def _weighted_quantity_by_replication(
        self,
        *,
        quantity_column: str,
        output_column: str,
        group_columns: list[str],
        inner_zone_residents_only: bool,
        iterations: IterationSelector,
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
        modes: DemandGroupSelector = None,
    ) -> pl.DataFrame:
        """Return one weighted quantity by replication."""
        plan_steps = self._metric_plan_steps(
            quantity_column=quantity_column,
            group_columns=group_columns,
            inner_zone_residents_only=inner_zone_residents_only,
            iterations=iterations,
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        if quantity_column not in plan_steps.collect_schema().names():
            return self._weighted_quantity_from_costs_by_replication(
                plan_steps,
                quantity_column=quantity_column,
                output_column=output_column,
                group_columns=group_columns,
                iterations=iterations,
            )

        return (
            plan_steps
            .filter(pl.col("activity_seq_id") != 0)
            .group_by(SCOPE_COLUMNS + list(group_columns))
            .agg(
                (
                    pl.col(quantity_column).cast(pl.Float64)
                    * pl.col("n_persons").cast(pl.Float64)
                ).sum().alias(output_column)
            )
            .collect(engine="streaming")
        )

    def _metric_plan_steps(
        self,
        *,
        quantity_column: str | None = None,
        group_columns: list[str],
        inner_zone_residents_only: bool,
        iterations: IterationSelector,
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
        modes: DemandGroupSelector = None,
    ) -> pl.LazyFrame:
        """Return plan steps with the columns needed by metric queries."""
        plan_columns = self._metric_plan_step_columns(
            quantity_column=quantity_column,
            group_columns=group_columns,
            inner_zone_residents_only=inner_zone_residents_only,
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        plan_steps = self._table(
            "plan_steps", iterations=iterations, columns=plan_columns,
        )._get()
        needed_demand_columns = [
            column
            for column in group_columns
            if column in DEMAND_GROUP_COLUMNS
        ]
        if home_zone_ids is not None and "home_zone_id" not in needed_demand_columns:
            needed_demand_columns.append("home_zone_id")
        if csp is not None and "csp" not in needed_demand_columns:
            needed_demand_columns.append("csp")
        if inner_zone_residents_only and "home_zone_id" not in needed_demand_columns:
            needed_demand_columns.append("home_zone_id")
        if needed_demand_columns:
            plan_steps = add_demand_group_columns(
                plan_steps,
                self._table(
                    "demand_groups",
                    iterations=iterations,
                    columns=self._demand_group_columns(needed_demand_columns),
                )._get(),
                needed_demand_columns,
            )
        plan_steps = self._filter_demand_group_rows(
            plan_steps,
            home_zone_ids=home_zone_ids,
            csp=csp,
            modes=modes,
        )
        if inner_zone_residents_only:
            plan_steps = filter_plan_steps_to_inner_zone_residents(
                plan_steps,
                self.results.transport_zones,
            )
        return with_analysis_dimensions(plan_steps, group_columns)

    def _weighted_quantity_from_costs_by_replication(
        self,
        plan_steps: pl.LazyFrame,
        *,
        quantity_column: str,
        output_column: str,
        group_columns: list[str],
        iterations: IterationSelector,
    ) -> pl.DataFrame:
        """Return a per-replication weighted quantity using route-level costs."""
        values = self._route_flows_with_cost_quantity(
            plan_steps,
            quantity_column=quantity_column,
            group_columns=group_columns,
            iterations=iterations,
        )
        return (
            values
            .group_by(SCOPE_COLUMNS + group_columns)
            .agg(
                (
                    pl.col(quantity_column).cast(pl.Float64)
                    * pl.col("n_persons").cast(pl.Float64)
                ).sum().alias(output_column)
            )
            .collect(engine="streaming")
        )

    def _route_flows_with_cost_quantity(
        self,
        plan_steps: pl.LazyFrame,
        *,
        quantity_column: str,
        group_columns: list[str],
        iterations: IterationSelector,
    ) -> pl.LazyFrame:
        """Aggregate plan steps to OD-mode flows before joining transport costs."""
        route_columns = ["from", "to", "mode"]
        join_columns = SCOPE_COLUMNS + route_columns
        flow_columns = list(dict.fromkeys(SCOPE_COLUMNS + group_columns + route_columns))
        flows = (
            plan_steps
            .filter(pl.col("activity_seq_id") != 0)
            .with_columns(pl.col(column).cast(pl.String) for column in route_columns)
            .group_by(flow_columns)
            .agg(pl.col("n_persons").cast(pl.Float64).sum().alias("n_persons"))
        )
        costs = (
            self._table(
                "costs",
                iterations=iterations,
                columns=join_columns + [quantity_column],
            )
            ._get()
            .with_columns(pl.col(column).cast(pl.String) for column in route_columns)
            .select(join_columns + [quantity_column])
        )
        return flows.join(costs, on=join_columns, how="left")

    @staticmethod
    def _metric_plan_step_columns(
        *,
        quantity_column: str | None,
        group_columns: list[str],
        inner_zone_residents_only: bool,
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
        modes: DemandGroupSelector = None,
    ) -> list[str]:
        """Return raw plan-step columns needed for one metric query."""
        columns = list(SCOPE_COLUMNS) + ["activity_seq_id", "n_persons"]
        if quantity_column is not None:
            columns.append(quantity_column)
        if quantity_column not in {None, "distance", "time"}:
            columns.extend(["from", "to", "mode"])
        if modes is not None:
            columns.append("mode")
        needed_demand_columns = [
            column
            for column in group_columns
            if column in DEMAND_GROUP_COLUMNS
        ]
        if home_zone_ids is not None and "home_zone_id" not in needed_demand_columns:
            needed_demand_columns.append("home_zone_id")
        if csp is not None and "csp" not in needed_demand_columns:
            needed_demand_columns.append("csp")
        if inner_zone_residents_only and "home_zone_id" not in needed_demand_columns:
            needed_demand_columns.append("home_zone_id")
        if home_zone_ids is not None and "home_zone_id" not in needed_demand_columns:
            needed_demand_columns.append("home_zone_id")
        if csp is not None and "csp" not in needed_demand_columns:
            needed_demand_columns.append("csp")
        if needed_demand_columns:
            columns.extend(needed_demand_columns)
            columns.append("demand_group_id")
            columns.append("demand_subgroup_id")
        raw_group_columns = {
            "origin_zone_id": "from",
            "destination_zone_id": "to",
            "mode": "mode",
            "activity": "activity",
            "distance_bin": "distance",
            "time_bin": "time",
        }
        for group_column in group_columns:
            raw_column = raw_group_columns.get(group_column)
            if raw_column is not None:
                columns.append(raw_column)
        return list(dict.fromkeys(columns))

    @staticmethod
    def _demand_group_columns(extra_columns: list[str]) -> list[str]:
        """Return scoped demand-group columns needed for joins or population."""
        return list(dict.fromkeys(SCOPE_COLUMNS + ["demand_group_id", "demand_subgroup_id", "n_persons"] + list(extra_columns)))

    @staticmethod
    def _with_metric_total_share_by_replication(
        values: pl.DataFrame,
        *,
        denominator_columns: list[str],
        group_columns: list[str],
        value_column: str,
        output_column: str,
    ) -> pl.DataFrame:
        """Normalize one per-replication metric by its total."""
        total_scope_columns = SCOPE_COLUMNS + list(denominator_columns)
        return (
            values
            .with_columns(total=pl.col(value_column).sum().over(total_scope_columns))
            .with_columns(
                pl.when(pl.col("total") != 0)
                .then(pl.col(value_column) / pl.col("total"))
                .otherwise(None).alias(output_column)
            )
            .select(SCOPE_COLUMNS + list(group_columns) + [output_column])
        )

    def _filter_scenarios(
        self,
        values: pl.DataFrame,
        *,
        scenarios: str | list[str] | tuple[str, ...] | None,
    ) -> pl.DataFrame:
        """Filter a result table to selected scenarios."""
        if scenarios is None:
            return values
        selected_scenarios = select_scenarios(self.results, scenarios)
        return values.filter(pl.col("scenario").is_in(selected_scenarios))

    @staticmethod
    def _selector_values(
        selector: DemandGroupSelector,
        *,
        name: str,
        allow_int: bool = False,
    ) -> list[str]:
        """Return a demand-group selector as a non-empty string list."""
        if selector is None:
            return []
        if isinstance(selector, (str, int)):
            values = [selector]
        elif isinstance(selector, (list, tuple)):
            values = list(selector)
        else:
            raise TypeError(f"{name} should be one value or a list of values.")
        if not values:
            raise ValueError(f"{name} should not be an empty list.")
        allowed_types = (str, int) if allow_int else (str,)
        if not all(isinstance(value, allowed_types) for value in values):
            expected = "strings or integers" if allow_int else "strings"
            raise TypeError(f"{name} should only contain {expected}.")
        return [str(value) for value in values]

    @classmethod
    def _validate_demand_group_filters(
        cls,
        *,
        home_zone_ids: DemandGroupSelector,
        csp: DemandGroupSelector,
        modes: DemandGroupSelector = None,
    ) -> None:
        """Check metric filter selectors."""
        cls._selector_values(home_zone_ids, name="home_zone_ids", allow_int=True)
        cls._selector_values(csp, name="csp")
        cls._selector_values(modes, name="modes")

    @staticmethod
    def _has_metric_filter(
        *,
        home_zone_ids: DemandGroupSelector,
        csp: DemandGroupSelector,
        modes: DemandGroupSelector = None,
    ) -> bool:
        """Return whether one metric row filter is active."""
        return home_zone_ids is not None or csp is not None or modes is not None

    @classmethod
    def _filter_demand_group_rows(
        cls,
        frame: pl.LazyFrame,
        *,
        home_zone_ids: DemandGroupSelector,
        csp: DemandGroupSelector,
        modes: DemandGroupSelector = None,
    ) -> pl.LazyFrame:
        """Filter rows to selected resident groups and modes."""
        home_zone_values = cls._selector_values(home_zone_ids, name="home_zone_ids", allow_int=True)
        csp_values = cls._selector_values(csp, name="csp")
        mode_values = cls._selector_values(modes, name="modes")
        if not home_zone_values and not csp_values and not mode_values:
            return frame
        schema = frame.collect_schema().names()
        filters = []
        if home_zone_values:
            if "home_zone_id" not in schema:
                raise ValueError("Filtering by home_zone_ids needs `home_zone_id`.")
            filters.append(pl.col("home_zone_id").cast(pl.String).is_in(home_zone_values))
        if csp_values:
            if "csp" not in schema:
                raise ValueError("Filtering by csp needs `csp`.")
            filters.append(pl.col("csp").cast(pl.String).is_in(csp_values))
        if mode_values:
            if "mode" not in schema:
                raise ValueError("Filtering by modes needs `mode`.")
            filters.append(pl.col("mode").cast(pl.String).is_in(mode_values))
        predicate = filters[0]
        for extra_filter in filters[1:]:
            predicate = predicate & extra_filter
        return frame.filter(predicate)

    def _survey_reference_marginal(
        self, marginal_columns: list[str], *, iterations: IterationSelector = "last"
    ) -> SurveyReferenceMarginal:
        """Build one cached survey-reference marginal."""
        return SurveyReferenceMarginal(
            comparison=SurveyReferenceComparison(
                plan_steps=self._table("plan_steps", iterations=iterations),
                reference_plan_steps=self.results.survey_reference_plan_steps,
                transport_zones=self.results.transport_zones,
                demand_groups=(
                    None if self.results.uses_last_iteration(iterations)
                    else self._table("demand_groups", iterations=iterations)
                ),
            ),
            marginal_columns=marginal_columns,
        )

    def _population(
        self,
        *,
        zone_column: str | None = None,
        by_replication: bool = False,
        inner_zone_residents_only: bool = False,
        iterations: IterationSelector,
        home_zone_ids: DemandGroupSelector = None,
        csp: DemandGroupSelector = None,
    ) -> pl.DataFrame:
        """Return resident population for the requested result scope."""
        demand_groups = self._table("demand_groups", iterations=iterations)._get()
        demand_groups = self._filter_demand_group_rows(
            demand_groups,
            home_zone_ids=home_zone_ids,
            csp=csp,
        )
        if inner_zone_residents_only:
            demand_groups = filter_demand_groups_to_inner_zone_residents(
                demand_groups,
                self.results.transport_zones,
            )
        extra_columns = []
        if zone_column is not None:
            extra_columns.append(zone_column)
            demand_groups = demand_groups.with_columns(
                pl.col("home_zone_id").cast(pl.String).alias(zone_column)
            )

        per_replication = (
            demand_groups
            .group_by(SCOPE_COLUMNS + extra_columns)
            .agg(n_persons=pl.col("n_persons").cast(pl.Float64).sum())
        )
        if by_replication:
            return per_replication.collect(engine="streaming")

        return (
            per_replication
            .group_by(RESULT_COLUMNS + extra_columns)
            .agg(n_persons=pl.col("n_persons").mean())
            .collect(engine="streaming")
        )

    @staticmethod
    def _zone_column(by_zone: ZoneDimension) -> str:
        """Return the plan-step/demand-group column for one zone dimension."""
        if by_zone == "home_zone":
            return "home_zone_id"
        if by_zone == "origin_zone":
            return "origin_zone_id"
        if by_zone == "destination_zone":
            return "destination_zone_id"
        raise ValueError(
            "by_zone should be one of: 'home_zone', 'origin_zone', "
            f"'destination_zone'. Received {by_zone!r}."
        )

    @staticmethod
    def _zone_columns(by_zone: ZoneDimensions | None) -> list[str]:
        """Return public zone-id columns for requested zone dimensions."""
        if by_zone is None:
            return []
        if isinstance(by_zone, str):
            zone_dimensions = [by_zone]
        elif isinstance(by_zone, (list, tuple)):
            zone_dimensions = list(by_zone)
        else:
            raise TypeError("by_zone should be None, one zone dimension, or a list of zone dimensions.")
        if not zone_dimensions:
            raise ValueError("by_zone should not be an empty list.")
        duplicate_zones = sorted(
            zone
            for zone in set(zone_dimensions)
            if zone_dimensions.count(zone) > 1
        )
        if duplicate_zones:
            raise ValueError(
                "by_zone should not contain duplicate dimensions. "
                f"Received duplicates: {duplicate_zones}."
            )
        return [
            GroupDayTripsResultMetrics._zone_column(zone)
            for zone in zone_dimensions
        ]

    @staticmethod
    def _variable_column(by_variable: VariableDimension) -> str:
        """Return the plan-step column for one non-spatial dimension."""
        if by_variable in {"mode", "activity", "distance_bin", "time_bin", "csp"}:
            return by_variable
        raise ValueError(
            "by_variable should be one of: 'activity', 'csp', 'distance_bin', "
            f"'mode', 'time_bin'. Received {by_variable!r}."
        )

    @staticmethod
    def _denominator_columns(
        *,
        normalize_scope: NormalizeScope | None,
        zone_column: str | None,
    ) -> list[str]:
        """Return extra denominator grouping columns for metric-total shares."""
        if normalize_scope == "zone":
            if zone_column is None:
                raise ValueError('normalize_scope="zone" needs `by_zone`.')
            return [zone_column]
        return []

    @staticmethod
    def _reference_kind(reference: MetricReference) -> Literal["none", "external", "scenario"]:
        """Return the kind of reference requested by a metric call."""
        if reference is None:
            return "none"
        if reference == "external":
            return "external"
        if (
            isinstance(reference, tuple)
            and len(reference) == 2
            and reference[0] == "scenario"
            and isinstance(reference[1], str)
        ):
            return "scenario"
        raise ValueError('reference should be None, "external", or ("scenario", scenario_name).')

    @staticmethod
    def _metric_column(quantity: str, normalize_by: NormalizeBy | None) -> str:
        """Return the public value column name."""
        if normalize_by is None:
            return quantity
        if normalize_by == "person_count":
            return f"{quantity}_per_person"
        return f"{quantity}_share"

    @staticmethod
    def _activity_duration_expr(schema: set[str]) -> pl.Expr:
        """Return total person-hours for one activity step."""
        if "duration" in schema:
            return pl.col("duration").cast(pl.Float64)
        if {"duration_per_pers", "n_persons"} <= schema:
            return (
                pl.col("duration_per_pers").cast(pl.Float64)
                * pl.col("n_persons").cast(pl.Float64)
            )
        raise ValueError(
            "Opportunity occupation needs plan steps with `duration` or "
            "`duration_per_pers` and `n_persons`."
        )

    @staticmethod
    def _title(
        quantity: str,
        by_zone: ZoneDimensions | None,
        by_variable: VariableDimension | None,
        normalize_by: NormalizeBy | None,
    ) -> str:
        """Return a simple plot title."""
        label = GroupDayTripsResultMetrics._metric_column(quantity, normalize_by).replace("_", " ")
        zone_dimensions = []
        if isinstance(by_zone, str):
            zone_dimensions = [by_zone]
        elif isinstance(by_zone, (list, tuple)):
            zone_dimensions = list(by_zone)
        dimensions = [
            value.replace("_", " ")
            for value in zone_dimensions + ([by_variable] if by_variable is not None else [])
            if value is not None
        ]
        if not dimensions:
            return label.capitalize()
        return f"{label.capitalize()} by {' and '.join(dimensions)}"

    @staticmethod
    def _plot_title(
        quantity: str,
        *,
        by_zone: ZoneDimensions | None,
        by_variable: VariableDimension | None,
        normalize_by: NormalizeBy | None,
        reference_kind: Literal["none", "external", "scenario"],
        reference_view: ReferenceView,
    ) -> str:
        """Return the plot title for direct metrics or reference gaps."""
        title = GroupDayTripsResultMetrics._title(
            quantity,
            by_zone=by_zone,
            by_variable=by_variable,
            normalize_by=normalize_by,
        )
        if reference_kind == "none":
            return title
        if reference_view == "values":
            return f"Metric and reference: {title}"
        return f"Gap to reference: {title}"

    @staticmethod
    def _validate_reference_view(
        reference_view: ReferenceView,
        *,
        reference_kind: Literal["none", "external", "scenario"],
    ) -> None:
        """Check how reference values should be returned."""
        if reference_view not in {"gap", "values"}:
            raise ValueError('reference_view should be either "gap" or "values".')
        if reference_kind == "none" and reference_view != "gap":
            raise ValueError('reference_view="values" needs a reference.')

    @staticmethod
    def _validate_grouping(
        *,
        by_zone: ZoneDimensions | None,
        by_variable: VariableDimension | None,
    ) -> None:
        """Check that requested grouping dimensions are supported."""
        GroupDayTripsResultMetrics._zone_columns(by_zone)
        if by_variable is not None:
            GroupDayTripsResultMetrics._variable_column(by_variable)

    @staticmethod
    def _validate_normalization(
        *,
        normalize_by: NormalizeBy | None,
        normalize_scope: NormalizeScope | None,
        by_zone: ZoneDimensions | None,
        by_variable: VariableDimension | None,
    ) -> None:
        """Check that the requested normalization is supported."""
        zone_columns = GroupDayTripsResultMetrics._zone_columns(by_zone)
        if normalize_by is None:
            if normalize_scope is not None:
                raise ValueError("normalize_scope should be None when normalize_by is None.")
            return
        if len(zone_columns) > 1:
            raise ValueError("Normalization is not supported when grouping by multiple zone dimensions.")
        if normalize_by not in {"person_count", "metric_total"}:
            raise ValueError('normalize_by should be None, "person_count", or "metric_total".')
        if normalize_scope not in {"zone", "study_area"}:
            raise ValueError('normalize_scope should be "zone" or "study_area" when normalize_by is set.')
        if normalize_scope == "zone" and by_zone is None:
            raise ValueError('normalize_scope="zone" needs `by_zone`.')
        if normalize_by == "metric_total" and by_zone is None and by_variable is None:
            raise ValueError('normalize_by="metric_total" needs `by_zone` or `by_variable`.')
