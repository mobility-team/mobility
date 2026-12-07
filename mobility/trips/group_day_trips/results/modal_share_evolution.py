"""Mode-share evolution calculated from per-replication trip counts."""

from pathlib import Path

import plotly.express as px
import polars as pl

from mobility.reports.theme import MOBILITY_COLORS, apply_report_layout
from mobility.runtime.assets.resolver import get_current_asset_resolver

from .artifacts import ArtifactExport
from .assets.metric import Metric
from .mode_style import _mode_label, _mode_label_color_map, _ordered_modes
from .plots import select_scenarios
from .rendered_request import RenderedRequest
from .selection import validate_comparison_steps


def modal_share_evolution(
    builder, *, reference=None, steps="all", modes=None, aggregate_public_transport=True,
    inner_zones_only=False, chart_type=None, output="table", destination=None,
    overwrite=False, width=980, height=560, scenarios=None, show_sensitivity=False,
    replication_pairs=None,
):
    """Plan mobile-trip shares and optional paired changes over steps."""
    if chart_type is None:
        chart_type = "line" if reference is not None else "stacked_bar"
    if output not in {"table", "plot"} or chart_type not in {"stacked_bar", "line"}:
        raise ValueError("Invalid modal-share output or chart type.")
    if destination is not None and output != "plot":
        raise ValueError("A destination requires output='plot'.")
    if type(overwrite) is not bool or type(aggregate_public_transport) is not bool:
        raise TypeError("overwrite and aggregate_public_transport must be booleans.")
    if modes is not None and (not isinstance(modes, (list, tuple)) or not modes
                              or not all(isinstance(mode, str) and mode for mode in modes)):
        raise ValueError("modes must be a non-empty list of mode names.")
    selected_steps = builder.results.selected_iterations(steps)
    model = builder.results
    chosen_scenarios = select_scenarios(model, scenarios)
    reference_model = None
    reference_scenario = None
    reference_case = None
    if reference is not None:
        if isinstance(reference, tuple) and len(reference) == 2 and reference[0] == "scenario":
            reference_model, reference_scenario = model, reference[1]
        elif isinstance(reference, tuple) and len(reference) == 3 and reference[0] == "scenario":
            reference_model, reference_scenario, reference_case = model, reference[1], reference[2]
        elif isinstance(reference, tuple) and len(reference) == 4 and reference[0] == "model":
            _, reference_model, reference_scenario, reference_case = reference
        else:
            raise ValueError("reference must select a scenario (optionally with a sensitivity case) or an independent model.")
        if not hasattr(reference_model, "_metric_builder"):
            raise TypeError("A model reference needs a configured PopulationGroupDayTrips.")
        reference_model._validate_model_scope()
        if reference_model.day_type != model.day_type:
            raise ValueError("Compared models must use the same day type.")
        cases = {item.sensitivity_case_id for item in reference_model.expanded_scenarios
                 if item.name == reference_scenario}
        needed = {item.sensitivity_case_id for item in model.expanded_scenarios
                  if item.name in chosen_scenarios} if reference_case is None else {reference_case}
        if not needed <= cases:
            raise ValueError("The referenced expanded scenarios are absent from the reference model.")
        if any(step > reference_model.last_iteration for step in selected_steps):
            raise ValueError("The reference model does not contain every selected step.")
        if reference_model is model and reference_case is None:
            chosen_scenarios = [name for name in chosen_scenarios if name != reference_scenario]
        if not chosen_scenarios:
            raise ValueError("A comparison needs at least one non-reference scenario.")
    if replication_pairs is None:
        pairs = [(replication, replication) for replication in model.replications]
    else:
        if reference_model is None or not isinstance(replication_pairs, (list, tuple)) or not replication_pairs:
            raise ValueError("replication_pairs requires a reference and a non-empty list of pairs.")
        if any(not isinstance(pair, (list, tuple)) or len(pair) != 2
               or any(type(value) is not int for value in pair) for pair in replication_pairs):
            raise TypeError("Each replication pair must contain two integer indices.")
        pairs = [tuple(pair) for pair in replication_pairs]
    if len({left for left, _ in pairs}) != len(pairs) or len({right for _, right in pairs}) != len(pairs):
        raise ValueError("Replication pairs must be one-to-one.")
    if any(left not in model.replications or (reference_model is not None and right not in reference_model.replications)
           for left, right in pairs):
        raise ValueError("A selected replication is absent from one of the compared models.")

    options = dict(by_variable="mode", steps=selected_steps, per_replication=True,
                   inner_zone_residents_only=inner_zones_only)
    current_metric = builder.metric("trip_count", **options)
    reference_metric = (current_metric if reference_model is model else
                        reference_model._metric_builder.metric("trip_count", **options)
                        if reference_model is not None else None)
    dependencies = [current_metric]
    if reference_metric is not None and reference_metric is not current_metric:
        dependencies.extend([reference_metric, model.transport_zones, reference_model.transport_zones])
    planned = list(current_metric.planned_outputs)
    if reference_metric is not None and reference_metric is not current_metric:
        planned.extend(reference_metric.planned_outputs)

    def mode_counts(frame):
        if isinstance(frame, pl.LazyFrame):
            frame = frame.collect(engine="streaming")
        if aggregate_public_transport:
            frame = frame.with_columns(
                pl.when(pl.col("mode").str.contains("public_transport"))
                .then(pl.lit("public_transport")).otherwise(pl.col("mode")).alias("mode")
            )
        scope = ["scenario", "sensitivity_case", "day_type", "step", "replication"]
        return (
            frame.group_by(scope + ["mode"]).agg(pl.col("trip_count").sum().alias("n_trips"))
            .with_columns(pl.col("n_trips").sum().over(scope).alias("total_trips"))
            .with_columns(pl.when(pl.col("total_trips") > 0)
                          .then(pl.col("n_trips") / pl.col("total_trips"))
                          .otherwise(0.0).alias("modal_share"))
        )

    def calculate():
        model._validate_model_scope()
        resolver = get_current_asset_resolver()
        current = mode_counts(resolver.get(current_metric))
        other = current if reference_metric is current_metric else (
            mode_counts(resolver.get(reference_metric)) if reference_metric is not None else None
        )
        if reference_model is not None:
            validate_comparison_steps(model, reference_model, scenarios=chosen_scenarios,
                                      reference_scenario=reference_scenario, reference_case=reference_case,
                                      steps=selected_steps, pairs=pairs)
        if reference_model is not None and reference_model is not model:
            reference_model._validate_model_scope()
            source_zones = {str(item) for item in model.transport_zones.get()["transport_zone_id"]}
            target_zones = {str(item) for item in reference_model.transport_zones.get()["transport_zone_id"]}
            if source_zones != target_zones:
                raise ValueError("Compared models must use the same transport-zone identifiers.")
        if modes is None:
            available_modes = set(current["mode"].to_list())
            if other is not None:
                available_modes.update(other["mode"].to_list())
            requested_modes = _ordered_modes(list(available_modes))
        else:
            requested_modes = _ordered_modes(list(dict.fromkeys(
                "public_transport" if aggregate_public_transport and "public_transport" in mode else mode
                for mode in modes
            )))
        if not requested_modes:
            raise ValueError("No mode data is available for this result.")
        rows = []
        for scenario, case in sorted({(item.name, item.sensitivity_case_id) for item in model.expanded_scenarios
                                      if item.name in chosen_scenarios}):
            for step in selected_steps:
                for left, right in pairs:
                    selected = current.filter(
                        (pl.col("scenario") == scenario) & (pl.col("sensitivity_case") == case)
                        & (pl.col("step") == step) & (pl.col("replication") == left)
                    )
                    baseline = None if other is None else other.filter(
                        (pl.col("scenario") == reference_scenario)
                        & (pl.col("sensitivity_case") == (case if reference_case is None else reference_case))
                        & (pl.col("step") == step) & (pl.col("replication") == right)
                    )
                    values = {row["mode"]: row for row in selected.iter_rows(named=True)}
                    references = {} if baseline is None else {row["mode"]: row for row in baseline.iter_rows(named=True)}
                    for mode in requested_modes:
                        value = values.get(mode, {"n_trips": 0.0, "modal_share": 0.0})
                        row = {"scenario": scenario, "sensitivity_case": case, "day_type": model.day_type,
                               "step": step, "replication": left, "mode": mode,
                               "n_trips": value["n_trips"], "modal_share": value["modal_share"]}
                        if baseline is not None:
                            ref = references.get(mode, {"n_trips": 0.0, "modal_share": 0.0})
                            row.update(n_trips_reference=ref["n_trips"], modal_share_reference=ref["modal_share"],
                                       n_trips_delta=value["n_trips"] - ref["n_trips"],
                                       modal_share_delta=value["modal_share"] - ref["modal_share"])
                        rows.append(row)
        paired = pl.DataFrame(rows)
        keys = ["scenario", "sensitivity_case", "day_type", "step", "mode"]
        columns = ["n_trips", "modal_share"]
        if other is not None:
            columns += ["n_trips_reference", "modal_share_reference", "n_trips_delta", "modal_share_delta"]
        expressions = [expression for column in columns for expression in (
            pl.col(column).mean(), pl.col(column).std().fill_null(0.0).alias(f"{column}_std"),
        )]
        return (
            paired.group_by(keys).agg(*expressions, pl.col("replication").n_unique().alias("n_pairs"))
            .with_columns(
                pl.col("mode").replace_strict({mode: _mode_label(mode) for mode in requested_modes}).alias("mode_label"),
                pl.col("mode").replace_strict({mode: index for index, mode in enumerate(requested_modes)}).alias("_mode_order"),
            )
            .sort(keys[:-1] + ["_mode_order"])
            .drop("_mode_order")
        )

    metric = Metric(
        name="modal_share_evolution", results=model, dependencies=dependencies, planned_outputs=planned,
        query={"steps": tuple(selected_steps), "modes": modes, "aggregate_public_transport": aggregate_public_transport,
               "scenarios": chosen_scenarios, "reference_scenario": reference_scenario,
               "reference_case": reference_case, "pairs": pairs, "comparison_steps_version": 2},
        compute=calculate, selected_iterations=selected_steps,
    )
    if output == "table":
        return metric

    def render(values):
        if not show_sensitivity:
            values = values.filter(pl.col("sensitivity_case") == "base")
        value_column = "modal_share_delta" if reference is not None else "modal_share"
        data = values.to_pandas()
        mode_labels = values["mode_label"].unique(maintain_order=True).to_list()
        if show_sensitivity and data["sensitivity_case"].nunique() > 1:
            data["panel"] = data["scenario"] + " · " + data["sensitivity_case"]
            facet_col = "panel"
        else:
            facet_col = "scenario" if data["scenario"].nunique() > 1 else None
        kwargs = dict(data_frame=data, x="step", y=value_column, color="mode_label", width=width, height=height,
                      color_discrete_map=_mode_label_color_map(mode_labels),
                      category_orders={"mode_label": mode_labels},
                      facet_col=facet_col)
        figure = px.bar(**kwargs, barmode="relative" if reference is not None else "stack") if chart_type == "stacked_bar" else px.line(**kwargs, markers=True)
        apply_report_layout(figure)
        figure.update_layout(xaxis_title="Iteration", yaxis_title="Modal share difference" if reference is not None else "Modal share",
                             legend_title_text=None, margin={"l": 65, "r": 20, "t": 35, "b": 95})
        figure.update_xaxes(dtick=1, showgrid=False, zeroline=False)
        figure.update_yaxes(tickformat=".1%" if reference is not None else ".0%", showgrid=True,
                            gridcolor=MOBILITY_COLORS["grid"], zeroline=reference is not None)
        if reference is None:
            figure.update_yaxes(range=[0.0, 1.0])
        else:
            figure.add_hline(y=0.0, line_color=MOBILITY_COLORS["label"], line_width=1)
        if destination is None:
            return figure
        return ArtifactExport(Path(destination), lambda path: figure.write_image(path), overwrite=overwrite)

    return RenderedRequest(
        metric, render, result_type="plot" if destination is None else "artifact",
        explain_metadata={"exports": [] if destination is None else [str(destination)]},
    )
