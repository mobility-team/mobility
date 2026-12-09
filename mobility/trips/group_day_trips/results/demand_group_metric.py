"""Weighted travel metrics by residential demand group."""

import polars as pl

from mobility.runtime.assets.resolver import get_current_asset_resolver

from .assets.metric import Metric
from .assets.person_metrics import RESULT_COLUMNS, SCOPE_COLUMNS, add_demand_group_columns, filter_demand_groups_to_inner_zone_residents
from .assets.scoped_tables import ScopedRunTable
from .selection import comparison_selection


_QUANTITIES = {
    "trip_count": None,
    "travel_distance": "distance",
    "travel_time": "time",
    "cost": "cost",
    "ghg_emissions": "ghg_emissions_per_trip",
}
_GROUPS = ["home_zone_id", "csp", "n_cars"]


def demand_group_metric(results, *, metric="travel_distance", steps="last", reference=None,
                        scenarios=None, per_replication=False,
                        inner_zone_residents_only=True):
    """Plan one metric per home zone, CSP and car-ownership group."""
    if metric not in _QUANTITIES:
        raise ValueError(f"metric must be one of {sorted(_QUANTITIES)}.")
    if type(per_replication) is not bool or type(inner_zone_residents_only) is not bool:
        raise TypeError("per_replication and inner_zone_residents_only must be booleans.")
    selected_steps, selected_scenarios, reference_scenario, reference_case = comparison_selection(
        results, reference=reference, steps=steps, scenarios=scenarios,
    )

    def source(model):
        source_steps = selected_steps if reference_scenario is not None else steps
        plans = ScopedRunTable(results=model, table_name="plan_steps", iterations=source_steps)
        groups = ScopedRunTable(results=model, table_name="demand_groups", iterations=source_steps)
        costs = None if metric == "trip_count" else ScopedRunTable(results=model, table_name="costs", iterations=source_steps)
        dependencies = [plans, groups] + ([costs] if costs is not None else [])
        dependencies.append(model.transport_zones)

        def calculate_source():
            demand = groups.get()
            plan_steps = add_demand_group_columns(plans.get(), demand, _GROUPS)
            for column in _GROUPS:
                demand = demand.with_columns(pl.col(column).cast(pl.String))
                plan_steps = plan_steps.with_columns(pl.col(column).cast(pl.String))
            if inner_zone_residents_only:
                demand = filter_demand_groups_to_inner_zone_residents(demand, model.transport_zones)
                plan_steps = filter_demand_groups_to_inner_zone_residents(plan_steps, model.transport_zones)
            quantity = _QUANTITIES[metric]
            if quantity is not None:
                join_keys = SCOPE_COLUMNS + ["from", "to", "mode"]
                columns = join_keys + ([quantity] if quantity not in plan_steps.collect_schema().names() else [])
                plan_steps = plan_steps.join(costs.get().select(columns), on=join_keys, how="inner")
            weighted = pl.col("n_persons").cast(pl.Float64)
            if quantity is not None:
                weighted = weighted * pl.col(quantity).cast(pl.Float64)
            keys = SCOPE_COLUMNS + _GROUPS
            totals = (plan_steps.filter(pl.col("activity_seq_id") != 0).group_by(keys)
                      .agg(weighted.sum().alias(metric)))
            population = demand.group_by(keys).agg(pl.col("n_persons").cast(pl.Float64).sum())
            return (population.join(totals, on=keys, how="left")
                    .with_columns(pl.col(metric).fill_null(0.0))
                    .with_columns(pl.when(pl.col("n_persons") > 0)
                                  .then(pl.col(metric) / pl.col("n_persons"))
                                  .otherwise(0.0).alias(f"{metric}_per_person"))
                    .collect(engine="streaming"))

        return Metric(
            name=f"{metric}_demand_groups_per_replication", results=model, dependencies=dependencies,
            planned_outputs=tuple(output for item in (plans, groups, costs) if item is not None
                                  for output in item.planned_outputs),
            query={"steps": tuple(selected_steps), "inner_zone_residents_only": inner_zone_residents_only},
            compute=calculate_source, selected_iterations=selected_steps,
            require_completed_steps=reference is not None,
        )

    current_metric = source(results)
    reference_metric = current_metric if reference_scenario is not None else None
    value_column = f"{metric}_per_person"

    def calculate():
        resolver = get_current_asset_resolver()
        current = resolver.get(current_metric)
        current = current.filter(pl.col("scenario").is_in(selected_scenarios))
        if reference_metric is None:
            paired = current
        else:
            other = resolver.get(reference_metric)
            rows = []
            scopes = {(item.name, item.sensitivity_case_id) for item in results.expanded_scenarios
                      if item.name in selected_scenarios}
            for scenario, case in sorted(scopes):
                for step in selected_steps:
                    source_groups = current.filter(
                        (pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                        & (pl.col("step") == step) & pl.col("replication").is_in(results.replications)
                    ).select(_GROUPS)
                    reference_groups = other.filter(
                        (pl.col("scenario") == reference_scenario)
                        & (pl.col("sensitivity_case") == (reference_case or case))
                        & (pl.col("step") == step) & pl.col("replication").is_in(results.replications)
                    ).select(_GROUPS)
                    group_domain = pl.concat([source_groups, reference_groups]).unique()
                    for replication in results.replications:
                        actual = current.filter((pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                                                & (pl.col("step") == step) & (pl.col("replication") == replication))
                        baseline = other.filter((pl.col("scenario") == reference_scenario)
                                                & (pl.col("sensitivity_case") == (reference_case or case))
                                                & (pl.col("step") == step) & (pl.col("replication") == replication))
                        actual = actual.select(_GROUPS + ["n_persons", metric, value_column])
                        baseline = baseline.select(_GROUPS + [pl.col("n_persons").alias("n_persons_reference"),
                                                              pl.col(metric).alias(f"{metric}_reference"),
                                                              pl.col(value_column).alias("reference_value")])
                        joined = actual.join(baseline, on=_GROUPS, how="full", coalesce=True)
                        joined = group_domain.join(joined, on=_GROUPS, how="left").with_columns(
                            pl.col("n_persons", metric, value_column, "n_persons_reference",
                                   f"{metric}_reference", "reference_value").fill_null(0.0),
                        ).with_columns(
                            scenario=pl.lit(scenario), sensitivity_case=pl.lit(case), day_type=pl.lit(results.day_type),
                            step=pl.lit(step), replication=pl.lit(replication),
                            gap=pl.col(value_column) - pl.col("reference_value"),
                            relative_gap=pl.when(pl.col("reference_value") != 0)
                                .then((pl.col(value_column) - pl.col("reference_value")) / pl.col("reference_value"))
                                .otherwise(None),
                            seed=pl.lit(results.parameters.run.seed_for_replication(replication)),
                        )
                        rows.append(joined)
            paired = pl.concat(rows, how="diagonal_relaxed")
        zones = results.transport_zones.get().drop(columns="geometry", errors="ignore")
        zone_lookup = pl.from_pandas(zones).select(
            pl.col("transport_zone_id").cast(pl.String).alias("home_zone_id"),
            pl.col("local_admin_unit_id").cast(pl.String),
        ).unique()
        if per_replication:
            return paired.join(zone_lookup, on="home_zone_id", how="left").sort(SCOPE_COLUMNS + _GROUPS)
        keys = RESULT_COLUMNS + _GROUPS
        columns = ["n_persons", metric, value_column]
        if reference_metric is not None:
            columns += ["n_persons_reference", f"{metric}_reference", "reference_value", "gap", "relative_gap"]
        return (paired.group_by(keys).agg(
            *(expression for column in columns for expression in
              (pl.col(column).mean(), (pl.col(column).std() if column in {"gap", "relative_gap"} else pl.col(column).std().fill_null(0.0)).alias(f"{column}_std"))),
            *([pl.col("relative_gap").count().cast(pl.UInt32).alias("n_relative_pairs")] if reference_metric is not None else []),
            pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
        ).with_columns(pl.col("n_replications").alias("n_pairs") if reference_metric is not None
                       else pl.col("n_replications")).join(zone_lookup, on="home_zone_id", how="left").sort(keys))

    combined = Metric(
        name=f"{metric}_by_demand_group", results=results, dependencies=[current_metric],
        planned_outputs=current_metric.planned_outputs,
        query={"steps": tuple(selected_steps), "scenarios": selected_scenarios,
               "reference_scenario": reference_scenario, "reference_case": reference_case,
               "replications": list(results.replications), "per_replication": per_replication, "comparison_steps_version": 2},
        compute=calculate, selected_iterations=selected_steps,
    )
    combined.require_completed_steps = reference is not None
    return combined
