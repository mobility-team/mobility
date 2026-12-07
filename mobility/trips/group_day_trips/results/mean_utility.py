"""Population-weighted plan utility as a configured result."""

import polars as pl

from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable
from .plots import validate_output
from .rendered_request import RenderedRequest


def mean_utility(
    builder, *, by_zone, by_variable, normalize_by, normalize_scope, reference, reference_view,
    inner_zone_residents_only, steps, home_zone_ids, csp, modes, output, show_sensitivity,
    per_replication, scenarios, width, height, labels, n_largest, min_value, min_share,
    max_line_width, min_line_width,
):
    """Plan one weighted utility result from the selected saved plans."""
    validate_output(output)
    if by_zone not in (None, "home_zone") or by_variable is not None:
        raise ValueError("Mean utility can be grouped only by home zone.")
    if normalize_by is not None or normalize_scope is not None or modes is not None:
        raise ValueError("Mean utility does not accept normalization or mode filters.")
    reference_kind = builder._reference_kind(reference)
    if reference_kind == "external":
        raise ValueError("Mean utility has no external survey reference.")
    builder._validate_reference_view(reference_view, reference_kind=reference_kind)
    if per_replication and (reference is not None or output != "table"):
        raise ValueError("Per-replication metrics require a table without a reference.")
    if output == "plot" and by_zone is None and not builder.results.has_multiple_iterations(steps):
        raise ValueError('output="plot" needs a zone or multiple steps.')
    selected_steps = builder.results.selected_iterations(steps)
    plans = ScopedRunTable(results=builder.results, table_name="plans", iterations=selected_steps)
    groups = ScopedRunTable(results=builder.results, table_name="demand_groups", iterations="last")
    dependencies = [plans, groups]
    if inner_zone_residents_only:
        dependencies.append(builder.results.transport_zones)
    home_filter = builder._selector_values(home_zone_ids, name="home_zone_ids", allow_int=True)
    csp_filter = builder._selector_values(csp, name="csp")
    group_columns = ["home_zone_id"] if by_zone == "home_zone" else []
    scope_columns = ["scenario", "sensitivity_case", "day_type", "step", "replication"]

    def calculate():
        plan_rows = plans.get().collect(engine="streaming")
        demand_rows = groups.get().collect(engine="streaming")
        plan_columns = set(plan_rows.columns)
        wanted = [column for column in ("home_zone_id", "csp") if column not in plan_columns]
        if wanted:
            join_columns = ["scenario", "sensitivity_case", "day_type", "replication", "demand_group_id"]
            if "demand_subgroup_id" in plan_columns and "demand_subgroup_id" in demand_rows.columns:
                join_columns.append("demand_subgroup_id")
            lookup = demand_rows.select(join_columns + wanted).unique()
            plan_rows = plan_rows.join(lookup, on=join_columns, how="left")
        if home_filter:
            plan_rows = plan_rows.filter(pl.col("home_zone_id").cast(pl.String).is_in(home_filter))
        if csp_filter:
            plan_rows = plan_rows.filter(pl.col("csp").cast(pl.String).is_in(csp_filter))
        if inner_zone_residents_only:
            zones = builder.results.transport_zones.get()
            inside = zones.loc[zones["is_inner_zone"], "transport_zone_id"].astype(str).tolist()
            plan_rows = plan_rows.filter(pl.col("home_zone_id").cast(pl.String).is_in(inside))
        per_run = (
            plan_rows.group_by(scope_columns + group_columns)
            .agg(weighted_utility=(pl.col("utility") * pl.col("n_persons")).sum(),
                 n_persons=pl.col("n_persons").sum())
            .with_columns(pl.when(pl.col("n_persons") > 0)
                          .then(pl.col("weighted_utility") / pl.col("n_persons"))
                          .otherwise(0.0).alias("mean_utility"))
            .select(scope_columns + group_columns + ["mean_utility"])
        )
        if per_replication:
            return builder._filter_scenarios(per_run, scenarios=scenarios)
        output_columns = ["scenario", "sensitivity_case", "day_type", "step", *group_columns]
        averaged = per_run.group_by(output_columns).agg(
            pl.col("mean_utility").mean(), pl.col("mean_utility").std().alias("mean_utility_std"),
            pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
        ).sort(output_columns)
        if reference_kind == "scenario":
            reference_scenario = builder._reference_scenario(reference)
            if reference_view == "values":
                return builder._with_scenario_reference_values(
                    averaged, reference_scenario=reference_scenario, scenarios=scenarios,
                )
            return builder._with_scenario_reference(
                averaged, per_replication_values=per_run, reference_scenario=reference_scenario,
                metric_column="mean_utility", scenarios=scenarios,
            )
        return builder._filter_scenarios(averaged, scenarios=scenarios)

    metric = Metric(
        name="mean_utility", results=builder.results, dependencies=dependencies,
        planned_outputs=plans.planned_outputs + groups.planned_outputs,
        query={"steps": tuple(selected_steps), "by_zone": by_zone, "reference": reference,
               "reference_view": reference_view, "inner_zones": inner_zone_residents_only,
               "home_zone_ids": home_filter, "csp": csp_filter, "scenarios": scenarios,
               "per_replication": per_replication},
        compute=calculate, selected_iterations=selected_steps,
    )
    if output == "table":
        return metric
    return RenderedRequest(metric, lambda values: builder._plot_metric_table(
        values, name="mean_utility", by_zone=by_zone, by_variable=None, normalize_by=None,
        normalize_scope=None, reference=reference, reference_view=reference_view,
        scenarios=scenarios, show_sensitivity=show_sensitivity, width=width, height=height,
        labels=labels, n_largest=n_largest, min_value=min_value, min_share=min_share,
        max_line_width=max_line_width, min_line_width=min_line_width,
    ))
