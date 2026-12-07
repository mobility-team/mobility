"""Weighted travel metrics by residential demand group."""

import polars as pl

from mobility.runtime.assets.resolver import get_current_asset_resolver

from .assets.metric import Metric
from .assets.person_metrics import RESULT_COLUMNS, SCOPE_COLUMNS, add_demand_group_columns, filter_demand_groups_to_inner_zone_residents
from .assets.scoped_tables import ScopedRunTable
from .plots import select_scenarios
from .selection import validate_comparison_steps


_QUANTITIES = {
    "trip_count": None,
    "travel_distance": "distance",
    "travel_time": "time",
    "cost": "cost",
    "ghg_emissions": "ghg_emissions_per_trip",
}
_GROUPS = ["home_zone_id", "csp", "n_cars"]


def demand_group_metric(results, *, metric="travel_distance", steps="last", reference=None,
                        scenarios=None, replication_pairs=None, per_replication=False,
                        inner_zone_residents_only=True):
    """Plan one metric per home zone, CSP and car-ownership group."""
    if metric not in _QUANTITIES:
        raise ValueError(f"metric must be one of {sorted(_QUANTITIES)}.")
    if type(per_replication) is not bool or type(inner_zone_residents_only) is not bool:
        raise TypeError("per_replication and inner_zone_residents_only must be booleans.")
    selected_steps = results.selected_iterations(steps)
    selected_scenarios = select_scenarios(results, scenarios)
    reference_model = None
    reference_scenario = reference_case = None
    if reference is not None:
        if isinstance(reference, tuple) and len(reference) == 2 and reference[0] == "scenario":
            reference_model, reference_scenario = results, reference[1]
        elif isinstance(reference, tuple) and len(reference) == 3 and reference[0] == "scenario":
            reference_model, reference_scenario, reference_case = results, reference[1], reference[2]
        elif isinstance(reference, tuple) and len(reference) == 4 and reference[0] == "model":
            _, reference_model, reference_scenario, reference_case = reference
        else:
            raise ValueError("reference must select a scenario or an independent model.")
        if not hasattr(reference_model, "_metric_builder"):
            raise TypeError("A model reference needs a configured PopulationGroupDayTrips.")
        reference_model._validate_model_scope()
        if reference_model.day_type != results.day_type:
            raise ValueError("Compared models must use the same day type.")
        if not isinstance(reference_scenario, str) or (reference_case is not None and not isinstance(reference_case, str)):
            raise TypeError("The reference scenario and case must be names.")
        if any(step > reference_model.last_iteration for step in selected_steps):
            raise ValueError("The reference model does not contain every selected step.")
        needed_cases = ({reference_case} if reference_case is not None else
                        {item.sensitivity_case_id for item in results.expanded_scenarios if item.name in selected_scenarios})
        available_cases = {item.sensitivity_case_id for item in reference_model.expanded_scenarios
                           if item.name == reference_scenario}
        if not needed_cases <= available_cases:
            raise ValueError("The reference scenario is missing a selected sensitivity case.")
        if reference_model is results and reference_case is None:
            selected_scenarios = [name for name in selected_scenarios if name != reference_scenario]
            if not selected_scenarios:
                raise ValueError("A comparison needs at least one non-reference scenario.")
    elif replication_pairs is not None:
        raise ValueError("replication_pairs requires a reference.")

    if replication_pairs is None:
        pairs = [(replication, replication) for replication in results.replications]
    else:
        if not isinstance(replication_pairs, (list, tuple)) or not replication_pairs:
            raise ValueError("replication_pairs must be a non-empty list of pairs.")
        if any(not isinstance(pair, (list, tuple)) or len(pair) != 2 or
               any(type(value) is not int for value in pair) for pair in replication_pairs):
            raise TypeError("Each replication pair must contain two integer indices.")
        pairs = [tuple(pair) for pair in replication_pairs]
    if len({left for left, _ in pairs}) != len(pairs) or len({right for _, right in pairs}) != len(pairs):
        raise ValueError("Replication pairs must be one-to-one.")
    if any(left not in results.replications or (reference_model is not None and right not in reference_model.replications)
           for left, right in pairs):
        raise ValueError("A selected replication is absent from one of the compared models.")

    def source(model):
        # Comparisons must read the same numbered step, even when the two
        # models have different configured lengths.
        source_steps = selected_steps if reference_model is not None else steps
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
        )

    current_metric = source(results)
    reference_metric = (current_metric if reference_model is results else source(reference_model)
                        if reference_model is not None else None)
    value_column = f"{metric}_per_person"

    def calculate():
        resolver = get_current_asset_resolver()
        current = resolver.get(current_metric)
        current = current.filter(pl.col("scenario").is_in(selected_scenarios))
        if reference_metric is None:
            paired = current
        else:
            reference_model._validate_model_scope()
            current_zones = {str(value) for value in results.transport_zones.get()["transport_zone_id"]}
            other_zones = {str(value) for value in reference_model.transport_zones.get()["transport_zone_id"]}
            if current_zones != other_zones:
                raise ValueError("Compared models must use the same transport-zone identifiers.")
            other = resolver.get(reference_metric)
            validate_comparison_steps(results, reference_model, scenarios=selected_scenarios,
                                      reference_scenario=reference_scenario, reference_case=reference_case,
                                      steps=selected_steps, pairs=pairs)
            rows = []
            scopes = {(item.name, item.sensitivity_case_id) for item in results.expanded_scenarios
                      if item.name in selected_scenarios}
            for scenario, case in sorted(scopes):
                for step in selected_steps:
                    source_groups = current.filter(
                        (pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                        & (pl.col("step") == step) & pl.col("replication").is_in([left for left, _ in pairs])
                    ).select(_GROUPS)
                    reference_groups = other.filter(
                        (pl.col("scenario") == reference_scenario)
                        & (pl.col("sensitivity_case") == (reference_case or case))
                        & (pl.col("step") == step) & pl.col("replication").is_in([right for _, right in pairs])
                    ).select(_GROUPS)
                    group_domain = pl.concat([source_groups, reference_groups]).unique()
                    for left, right in pairs:
                        actual = current.filter((pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                                                & (pl.col("step") == step) & (pl.col("replication") == left))
                        baseline = other.filter((pl.col("scenario") == reference_scenario)
                                                & (pl.col("sensitivity_case") == (reference_case or case))
                                                & (pl.col("step") == step) & (pl.col("replication") == right))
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
                            step=pl.lit(step), replication=pl.lit(left), reference_replication=pl.lit(right),
                            gap=pl.col(value_column) - pl.col("reference_value"),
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
            columns += ["n_persons_reference", f"{metric}_reference", "reference_value", "gap"]
        return (paired.group_by(keys).agg(
            *(expression for column in columns for expression in
              (pl.col(column).mean(), pl.col(column).std().fill_null(0.0).alias(f"{column}_std"))),
            pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
        ).with_columns(pl.col("n_replications").alias("n_pairs") if reference_metric is not None
                       else pl.col("n_replications")).join(zone_lookup, on="home_zone_id", how="left").sort(keys))

    dependencies = [current_metric]
    if reference_metric is not None and reference_metric is not current_metric:
        dependencies.extend([reference_metric, results.transport_zones, reference_model.transport_zones])
    combined = Metric(
        name=f"{metric}_by_demand_group", results=results, dependencies=dependencies,
        planned_outputs=tuple(output for item in (current_metric, reference_metric) if item is not None
                              for output in item.planned_outputs),
        query={"steps": tuple(selected_steps), "scenarios": selected_scenarios,
               "reference_scenario": reference_scenario, "reference_case": reference_case,
               "pairs": pairs, "per_replication": per_replication, "comparison_steps_version": 2},
        compute=calculate, selected_iterations=selected_steps,
    )
    if reference_model is not None:
        combined.reference_models = [reference_model]
    return combined
