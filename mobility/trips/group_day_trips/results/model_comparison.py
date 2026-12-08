"""Paired metric comparisons against an independent configured model."""

import polars as pl

from mobility.runtime.assets.resolver import get_current_asset_resolver

from .assets.metric import Metric
from .rendered_request import RenderedRequest
from .selection import comparison_selection


def model_comparison(
    builder, name, *, reference, replication_pairs, relative_delta, by_zone, by_variable, normalize_by,
    normalize_scope, reference_view, inner_zone_residents_only, steps, home_zone_ids, csp,
    modes, output, show_sensitivity, per_replication, scenarios, width, height, labels,
    n_largest, min_value, min_share, max_line_width, min_line_width,
):
    """Plan matching-step, paired comparisons without merging pooled runs."""
    from .metrics import METRIC_SPECS
    from .plots import validate_output

    model = builder.results
    selected_steps, selected_scenarios, reference_model, reference_scenario, reference_case, pairs = comparison_selection(
        model, reference=reference, steps=steps, scenarios=scenarios, replication_pairs=replication_pairs,
    )
    reference_source = (
        f"scenario:{reference_scenario}" if reference_model is model and reference_case is None
        else f"{'scenario' if reference_model is model else 'model'}:{reference_scenario}:{reference_case}"
    )
    validate_output(output)
    if reference_view not in {"gap", "values"}:
        raise ValueError("reference_view must be 'gap' or 'values'.")
    if per_replication and (output != "table" or reference_view != "gap"):
        raise ValueError("Per-replication comparisons require a gap table.")
    if name not in METRIC_SPECS:
        raise ValueError(f"Unknown metric {name!r}.")
    comparison_steps = (selected_steps if steps == "last" and model.last_iteration != reference_model.last_iteration
                        else steps if steps == "last" else selected_steps)
    common = dict(
        by_zone=by_zone, by_variable=by_variable, normalize_by=normalize_by,
        normalize_scope=normalize_scope, inner_zone_residents_only=inner_zone_residents_only,
        steps=comparison_steps, home_zone_ids=home_zone_ids, csp=csp, modes=modes,
        output="table", per_replication=True,
    )
    current_scope = model._select_replications(left for left, _ in pairs)
    reference_scope = reference_model._select_replications(right for _, right in pairs)
    current_metric = current_scope._metric_builder.metric(name, scenarios=selected_scenarios, **common)
    reference_metric = reference_scope._metric_builder.metric(name, scenarios=[reference_scenario], **common)
    metric_column = builder._metric_column(METRIC_SPECS[name].quantity, normalize_by)
    group_columns = builder._zone_columns(by_zone)
    if by_variable is not None:
        group_columns.append(builder._variable_column(by_variable))
    model_zones = model.transport_zones
    reference_zones = reference_model.transport_zones

    def compare():
        model._validate_model_scope()
        reference_model._validate_model_scope()
        resolver = get_current_asset_resolver()
        current = resolver.get(current_metric)
        other = resolver.get(reference_metric)
        if isinstance(current, pl.LazyFrame):
            current = current.collect(engine="streaming")
        if isinstance(other, pl.LazyFrame):
            other = other.collect(engine="streaming")
        current_zone_ids = {str(value) for value in model_zones.get()["transport_zone_id"]}
        other_zone_ids = {str(value) for value in reference_zones.get()["transport_zone_id"]}
        if current_zone_ids != other_zone_ids:
            raise ValueError("Compared models must use the same transport-zone identifiers.")
        rows = []
        scenarios_and_cases = sorted({
            (item.name, item.sensitivity_case_id)
            for item in model.expanded_scenarios if item.name in selected_scenarios
        })
        for scenario, case in scenarios_and_cases:
            for step in selected_steps:
                zone_columns = builder._zone_columns(by_zone)
                other_columns = [column for column in group_columns if column not in zone_columns]
                group_domain = None
                if group_columns:
                    source_groups = current.filter(
                        (pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                        & (pl.col("step") == step) & pl.col("replication").is_in([left for left, _ in pairs])
                    ).select(group_columns)
                    reference_groups = other.filter(
                        (pl.col("scenario") == reference_scenario)
                        & (pl.col("sensitivity_case") == (case if reference_case is None else reference_case))
                        & (pl.col("step") == step) & pl.col("replication").is_in([right for _, right in pairs])
                    ).select(group_columns)
                    group_domain = pl.concat([source_groups, reference_groups]).unique()
                if len(zone_columns) == 1:
                    zone_column = zone_columns[0]
                    zones = pl.DataFrame({zone_column: sorted(current_zone_ids)}).with_columns(
                        pl.col(zone_column).cast(current.schema[zone_column])
                    )
                    dimensions = group_domain.select(other_columns).unique() if other_columns else None
                    if other_columns == ["mode"] and modes:
                        selected_modes = [modes] if isinstance(modes, str) else list(modes)
                        dimensions = pl.concat([dimensions, pl.DataFrame({"mode": selected_modes})]).unique()
                    group_domain = zones if not other_columns else zones.join(dimensions, how="cross")
                elif group_columns == ["mode"] and modes:
                    selected_modes = [modes] if isinstance(modes, str) else list(modes)
                    group_domain = pl.concat([group_domain, pl.DataFrame({"mode": selected_modes})]).unique()
                for left, right in pairs:
                    source = current.filter(
                        (pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                        & (pl.col("replication") == left) & (pl.col("step") == step)
                    ).select([*group_columns, metric_column])
                    baseline = other.filter(
                        (pl.col("scenario") == reference_scenario)
                        & (pl.col("sensitivity_case") == (case if reference_case is None else reference_case))
                        & (pl.col("replication") == right) & (pl.col("step") == step)
                    ).select([*group_columns, pl.col(metric_column).alias("reference_value")])
                    join_columns = list(group_columns)
                    if not join_columns:
                        source = source.with_columns(pl.lit(0).alias("_group"))
                        baseline = baseline.with_columns(pl.lit(0).alias("_group"))
                        join_columns = ["_group"]
                    joined = source.join(baseline, on=join_columns, how="full", coalesce=True)
                    if group_columns:
                        joined = group_domain.join(joined, on=group_columns, how="left")
                    else:
                        joined = pl.DataFrame({"_group": [0]}).join(joined, on="_group", how="left")
                    joined = joined.with_columns(
                        pl.col(metric_column).fill_null(0.0), pl.col("reference_value").fill_null(0.0),
                    ).with_columns(
                        gap=(pl.when(pl.col("reference_value") != 0)
                             .then((pl.col(metric_column) - pl.col("reference_value")) / pl.col("reference_value"))
                             .otherwise(0.0) if relative_delta
                             else pl.col(metric_column) - pl.col("reference_value")),
                        scenario=pl.lit(scenario), sensitivity_case=pl.lit(case), day_type=pl.lit(model.day_type),
                        step=pl.lit(step), replication=pl.lit(left), reference_replication=pl.lit(right),
                    ).drop("_group", strict=False)
                    rows.append(joined)
        paired = pl.concat(rows, how="diagonal_relaxed")
        key_columns = ["scenario", "sensitivity_case", "day_type", "step", *group_columns]
        if per_replication:
            return paired.with_columns(
                relative_gap=(pl.col("gap") if relative_delta else
                              pl.when(pl.col("reference_value") != 0)
                              .then(pl.col("gap") / pl.col("reference_value")).otherwise(0.0)),
                reference_source=pl.lit(reference_source),
            ).sort(key_columns + ["replication"])
        summary = paired.group_by(key_columns).agg(
            pl.col(metric_column).mean(),
            pl.col(metric_column).std().fill_null(0.0).alias(f"{metric_column}_std"),
            pl.col("reference_value").mean().alias(f"{metric_column}_reference"),
            pl.col("reference_value").std().fill_null(0.0).alias(f"{metric_column}_reference_std"),
            pl.col("gap").mean(), pl.col("gap").std().fill_null(0.0).alias("gap_std"),
            pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
        ).with_columns(
            pl.col("n_replications").alias("n_pairs"),
            (pl.col("gap") if relative_delta else
             pl.when(pl.col(f"{metric_column}_reference") != 0)
             .then(pl.col("gap") / pl.col(f"{metric_column}_reference"))
             .otherwise(0.0)).alias("relative_gap"),
            reference_source=pl.lit(reference_source),
        ).sort(key_columns)
        if reference_view == "values":
            model_values = summary.with_columns(series=pl.lit("model"))
            reference_values = summary.with_columns(
                pl.col(f"{metric_column}_reference").alias(metric_column),
                pl.col(f"{metric_column}_reference_std").alias(f"{metric_column}_std"),
                pl.lit("reference").alias("series"),
            )
            if reference_model is model and reference_case is None:
                model_values = model_values.with_columns(pl.lit(None, dtype=pl.String).alias("reference_source"))
                reference_values = reference_values.with_columns(pl.lit(reference_scenario).alias("scenario"))
                reference_values = reference_values.unique(subset=key_columns, maintain_order=True)
            return pl.concat([model_values, reference_values], how="vertical_relaxed")
        return summary

    metric = Metric(
        name=f"{name}_model_comparison", results=model,
        dependencies=[current_metric, reference_metric, model_zones, reference_zones],
        planned_outputs=(*current_metric.planned_outputs, *reference_metric.planned_outputs),
        query={"reference_scenario": reference_scenario, "reference_case": reference_case,
               "replication_pairs": pairs, "steps": selected_steps, "view": reference_view,
               "per_replication": per_replication, "relative_delta": relative_delta,
               "pair_domain_version": 5},
        compute=compare, selected_iterations=selected_steps,
    )
    if output == "table":
        return metric
    return RenderedRequest(metric, lambda values: builder._plot_metric_table(
        values, name=name, by_zone=by_zone, by_variable=by_variable,
        normalize_by=normalize_by, normalize_scope=normalize_scope,
        reference=("scenario", reference_scenario), reference_view=reference_view,
        scenarios=scenarios, show_sensitivity=show_sensitivity, width=width, height=height,
        labels=labels, n_largest=n_largest, min_value=min_value, min_share=min_share,
        max_line_width=max_line_width, min_line_width=min_line_width,
    ))
