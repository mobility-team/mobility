"""Paired metric comparisons between scenarios of one model."""

import polars as pl

from mobility.runtime.assets.resolver import get_current_asset_resolver

from .assets.metric import Metric
from .rendered_request import RenderedRequest
from .selection import comparison_selection
from .paired import paired_values


def model_comparison(
    builder, name, *, reference, change, by_zone, by_variable, normalize_by,
    normalize_scope, reference_view, inner_zone_residents_only, steps, home_zone_ids, csp,
    modes, output, show_sensitivity, per_replication, scenarios, width, height, labels,
    n_largest, min_value, min_share, max_line_width, min_line_width, side_by_side=False,
):
    """Plan matching-step, paired comparisons within one model."""
    from .metrics import METRIC_SPECS
    from .plots import validate_output

    model = builder.results
    selected_steps, selected_scenarios, reference_scenario, reference_case = comparison_selection(
        model, reference=reference, steps=steps, scenarios=scenarios, include_reference=side_by_side,
    )
    reference_source = f"scenario:{reference_scenario}" + (f":{reference_case}" if reference_case is not None else "")
    validate_output(output)
    if reference_view not in {"gap", "values"}:
        raise ValueError("reference_view must be 'gap' or 'values'.")
    if per_replication and (output != "table" or reference_view != "gap"):
        raise ValueError("Per-replication comparisons require a gap table.")
    if name not in METRIC_SPECS:
        raise ValueError(f"Unknown metric {name!r}.")
    comparison_steps = steps if steps == "last" else selected_steps
    common = dict(
        by_zone=by_zone, by_variable=by_variable, normalize_by=normalize_by,
        normalize_scope=normalize_scope, inner_zone_residents_only=inner_zone_residents_only,
        steps=comparison_steps, home_zone_ids=home_zone_ids, csp=csp, modes=modes,
        output="table", per_replication=True, _require_completed_steps=True,
    )
    current_metric = model._metric_builder.metric(name, scenarios=None, **common)
    metric_column = builder._metric_column(METRIC_SPECS[name].quantity, normalize_by)
    group_columns = builder._zone_columns(by_zone)
    if by_variable is not None:
        group_columns.append(builder._variable_column(by_variable))
    model_zones = model.transport_zones

    def compare():
        model._validate_model_scope()
        resolver = get_current_asset_resolver()
        current = resolver.get(current_metric)
        if isinstance(current, pl.LazyFrame):
            current = current.collect(engine="streaming")
        other = current
        current_zone_ids = {str(value) for value in model_zones._get()["transport_zone_id"]}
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
                        & (pl.col("step") == step) & pl.col("replication").is_in(model.replications)
                    ).select(group_columns)
                    reference_groups = other.filter(
                        (pl.col("scenario") == reference_scenario)
                        & (pl.col("sensitivity_case") == (case if reference_case is None else reference_case))
                        & (pl.col("step") == step) & pl.col("replication").is_in(model.replications)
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
                replications = pl.DataFrame({"replication": model.replications}).with_columns(
                    pl.col("replication").cast(current.schema["replication"])
                )
                domain = replications.join(group_domain, how="cross") if group_columns else replications
                join_columns = ["replication", *group_columns]
                source = current.filter(
                    (pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                    & (pl.col("step") == step)
                ).select([*join_columns, metric_column])
                baseline = other.filter(
                    (pl.col("scenario") == reference_scenario)
                    & (pl.col("sensitivity_case") == (case if reference_case is None else reference_case))
                    & (pl.col("step") == step)
                ).select([*join_columns, pl.col(metric_column).alias("reference_value")])
                if side_by_side:
                    # Preserve nulls in present rows: an undefined denominator is not zero.
                    source = source.with_columns(pl.lit(True).alias("source_present"))
                    baseline = baseline.with_columns(pl.lit(True).alias("reference_present"))
                    joined = domain.join(source, on=join_columns, how="left").join(
                        baseline, on=join_columns, how="left"
                    )
                    for column, marker, table in ((metric_column, "source_present", source),
                                                   ("reference_value", "reference_present", baseline)):
                        if normalize_by == "metric_total":
                            defined = table.group_by("replication").agg(
                                pl.col(column).is_not_null().any().alias("denominator_known")
                            )
                            joined = joined.join(defined, on="replication", how="left")
                            can_fill = pl.col("denominator_known").fill_null(False)
                        else:
                            can_fill = pl.lit(True)
                        joined = joined.with_columns(
                            pl.when(pl.col(marker).is_null() & can_fill).then(0.0)
                            .otherwise(pl.col(column)).alias(column)
                        )
                        if normalize_by == "metric_total":
                            joined = joined.drop("denominator_known")
                    valid = pl.col(metric_column).is_not_null() & pl.col("reference_value").is_not_null()
                    joined = joined.with_columns(
                        pl.when(valid).then(pl.col(metric_column)).otherwise(None).alias(metric_column),
                        pl.when(valid).then(pl.col("reference_value")).otherwise(None).alias("reference_value"),
                    )
                    joined = joined.with_columns(gap=pl.col(metric_column) - pl.col("reference_value"))
                else:
                    joined = paired_values(
                        domain, source, baseline, keys=join_columns,
                        value=metric_column, reference_value="reference_value",
                    )
                joined = joined.with_columns(
                    seed=pl.col("replication").replace_strict({
                        item: model.parameters.run.seed_for_replication(item) for item in model.replications
                    }),
                    scenario=pl.lit(scenario), sensitivity_case=pl.lit(case), day_type=pl.lit(model.day_type),
                    step=pl.lit(step),
                )
                rows.append(joined)
        paired = pl.concat(rows, how="diagonal_relaxed")
        key_columns = ["scenario", "sensitivity_case", "day_type", "step", *group_columns]
        if side_by_side:
            summary = paired.group_by(key_columns).agg(
                pl.col(metric_column).mean(),
                pl.col("reference_value").mean().alias(f"{metric_column}_reference"),
                pl.col("gap").mean(), pl.col("gap").std().alias("gap_std"),
                pl.col("gap").count().cast(pl.UInt32).alias("n_pairs"),
            )
            if normalize_by == "metric_total":
                return summary.rename({"gap": "gap_pp", "gap_std": "gap_std_pp"}).with_columns(
                    (pl.col("gap_pp") * 100).alias("gap_pp"),
                    (pl.col("gap_std_pp") * 100).alias("gap_std_pp"),
                    reference_source=pl.lit(reference_source),
                ).sort(key_columns)
            return summary.with_columns(
                pl.when(pl.col(f"{metric_column}_reference") != 0)
                .then(pl.col("gap") / pl.col(f"{metric_column}_reference"))
                .otherwise(None).alias("relative_gap"),
                reference_source=pl.lit(reference_source),
            ).sort(key_columns)
        if per_replication:
            return paired.with_columns(
                reference_source=pl.lit(reference_source),
            ).sort(key_columns + ["replication"])
        summary = paired.group_by(key_columns).agg(
            pl.col(metric_column).mean(),
            pl.col(metric_column).std().fill_null(0.0).alias(f"{metric_column}_std"),
            pl.col("reference_value").mean().alias(f"{metric_column}_reference"),
            pl.col("reference_value").std().fill_null(0.0).alias(f"{metric_column}_reference_std"),
            pl.col("gap").mean(), pl.col("gap").std().alias("gap_std"),
            pl.col("relative_gap").mean(), pl.col("relative_gap").std().alias("relative_gap_std"),
            pl.col("relative_gap").count().cast(pl.UInt32).alias("n_relative_pairs"),
            pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
        ).with_columns(
            pl.col("n_replications").alias("n_pairs"),
            reference_source=pl.lit(reference_source),
        ).sort(key_columns)
        if reference_view == "values":
            model_values = summary.with_columns(series=pl.lit("model"))
            reference_values = summary.with_columns(
                pl.col(f"{metric_column}_reference").alias(metric_column),
                pl.col(f"{metric_column}_reference_std").alias(f"{metric_column}_std"),
                pl.lit("reference").alias("series"),
            )
            if reference_case is None:
                model_values = model_values.with_columns(pl.lit(None, dtype=pl.String).alias("reference_source"))
                reference_values = reference_values.with_columns(pl.lit(reference_scenario).alias("scenario"))
                reference_values = reference_values.unique(subset=key_columns, maintain_order=True)
            return pl.concat([model_values, reference_values], how="vertical_relaxed")
        return summary

    metric = Metric(
        name=f"{name}_model_comparison", results=model,
        dependencies=[current_metric, model_zones],
        planned_outputs=current_metric.planned_outputs,
        query={"reference_scenario": reference_scenario, "reference_case": reference_case,
               "scenarios": tuple(selected_scenarios),
               "replications": list(model.replications), "steps": selected_steps, "view": reference_view,
               "per_replication": per_replication,
               "pair_domain_version": 6, "side_by_side": side_by_side,
               **({"share_comparison_version": 2} if side_by_side and normalize_by == "metric_total" else {})},
        compute=compare, selected_iterations=selected_steps,
    )
    metric.require_completed_steps = True
    if output == "table":
        return metric
    def render(values):
        if change == "relative":
            values = values.with_columns(pl.col("relative_gap").alias("gap"),
                                         pl.col("relative_gap_std").alias("gap_std"))
        modal_share = name == "trip_count" and normalize_by == "metric_total" and reference_view == "gap"
        if modal_share:
            values = values.with_columns((pl.col("gap") * 100).alias("gap"),
                                         (pl.col("gap_std") * 100).alias("gap_std"))
        figure = builder._plot_metric_table(
            values, name=name, by_zone=by_zone, by_variable=by_variable,
            normalize_by=normalize_by, normalize_scope=normalize_scope,
            reference=("scenario", reference_scenario), reference_view=reference_view,
            scenarios=scenarios, show_sensitivity=show_sensitivity, width=width, height=height,
            labels=labels, n_largest=n_largest, min_value=min_value, min_share=min_share,
            max_line_width=max_line_width, min_line_width=min_line_width,
        )
        if change == "relative" and callable(getattr(figure, "update_coloraxes", None)):
            figure.update_coloraxes(colorbar_tickformat=".0%")
        if callable(getattr(figure, "update_yaxes", None)):
            if change == "relative":
                figure.update_yaxes(tickformat=".0%")
            elif modal_share:
                figure.update_yaxes(tickformat=".1f", ticksuffix=" pp")
        return figure

    return RenderedRequest(metric, render)
