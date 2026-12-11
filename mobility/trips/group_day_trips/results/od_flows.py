"""Configured origin–destination flow tables and maps."""

from pathlib import Path

import polars as pl

from mobility.runtime.assets.resolver import get_current_asset_resolver

from .artifacts import ArtifactExport
from .assets.metric import Metric
from .assets.person_metrics import complete_missing_replication_groups
from .plots import plot_metric_flows_by_zone, validate_output
from .rendered_request import RenderedRequest


def od_flows(builder, *, mode=None, steps="last", scenarios=None, output="table",
             include_intrazonal=False, n_largest=2000, color="blue", opacity=0.2,
             zones_color="lightgrey", labels=True, width=1200, height=850,
             label_data=None, label_sizes=(10, 6, 4), label_color="black",
             max_line_width=8.0, min_line_width=0.1, show_sensitivity=False,
             destination=None, overwrite=False):
    """Plan an OD flow table or explicitly rendered map from shared trip counts."""
    validate_output(output)
    if mode is not None and (not isinstance(mode, str) or not mode):
        raise ValueError("mode must be a non-empty mode name or None.")
    if type(include_intrazonal) is not bool or type(overwrite) is not bool:
        raise TypeError("include_intrazonal and overwrite must be booleans.")
    if n_largest is not None and (type(n_largest) is not int or n_largest <= 0):
        raise ValueError("n_largest must be a positive integer or None.")
    if not isinstance(opacity, (int, float)) or isinstance(opacity, bool) or not 0 <= opacity <= 1:
        raise ValueError("opacity must be between zero and one.")
    if destination is not None and (output != "plot" or not isinstance(destination, (str, Path))):
        raise ValueError("destination requires a plot and must be a path.")
    if not isinstance(label_sizes, (list, tuple)) or len(label_sizes) != 3 or any(
        not isinstance(size, (int, float)) or isinstance(size, bool) or size <= 0 for size in label_sizes
    ):
        raise ValueError("label_sizes must contain three positive sizes.")
    if output == "plot" and builder.results.has_multiple_iterations(steps):
        raise ValueError("OD flow maps require one selected step.")

    if mode == "count":
        if output != "table":
            raise ValueError("mode='count' returns a table of plan-step row counts.")
        steps_table = builder._table("plan_steps", iterations=steps)
        scope = ["scenario", "sensitivity_case", "day_type", "step"]

        def count_modes():
            values = steps_table._get().collect(engine="streaming")
            replication_scope = builder._replication_scope(steps).collect()
            if scenarios is not None:
                values = builder._filter_scenarios(values, scenarios=scenarios)
                replication_scope = builder._filter_scenarios(replication_scope, scenarios=scenarios)
            per_replication = (values.with_columns(pl.col("mode").cast(pl.String).fill_null("unknown_mode"))
                               .group_by(scope + ["replication", "mode"]).len(name="count")
                               .with_columns(pl.col("count").cast(pl.Float64)))
            return (complete_missing_replication_groups(per_replication.lazy(), group_columns=["mode"],
                                                        value_column="count", scope=replication_scope.lazy())
                    .group_by(scope + ["mode"]).agg(pl.col("count").mean(),
                                                    pl.col("replication").n_unique().alias("n_replications"))
                    .collect())

        return Metric(name="od_flow_mode_counts", results=builder.results, dependencies=[steps_table],
                      planned_outputs=builder._planned_outputs([steps_table]),
                      query={"steps": tuple(builder.results.selected_iterations(steps)), "scenarios": scenarios},
                      compute=count_modes, selected_iterations=builder.results.selected_iterations(steps))

    source = builder.metric("trip_count", by_zone=["origin_zone", "destination_zone"],
                            by_variable="mode", steps=steps, scenarios=scenarios)
    scope = ["scenario", "sensitivity_case", "day_type", "step"]
    zones = ["origin_zone_id", "destination_zone_id"]

    def calculate():
        values = get_current_asset_resolver().get(source)
        if isinstance(values, pl.LazyFrame):
            values = values.collect(engine="streaming")
        if mode == "public_transport":
            values = values.filter(pl.col("mode").str.contains("public_transport"))
        elif mode is not None:
            values = values.filter(pl.col("mode") == mode)
        if not include_intrazonal:
            values = values.filter(pl.col(zones[0]) != pl.col(zones[1]))
        values = (values.group_by(scope + zones).agg(pl.col("trip_count").sum())
                  .sort(scope + ["trip_count"] + zones,
                        descending=[False] * len(scope) + [True, False, False]))
        return values if n_largest is None else values.group_by(scope, maintain_order=True).head(n_largest)

    metric = Metric(name="od_flows", results=builder.results, dependencies=[source],
                    planned_outputs=source.planned_outputs,
                    query={"mode": mode, "steps": tuple(builder.results.selected_iterations(steps)),
                           "scenarios": scenarios, "include_intrazonal": include_intrazonal,
                           "n_largest": n_largest},
                    compute=calculate, selected_iterations=builder.results.selected_iterations(steps))
    if output == "table":
        return metric

    def render(values):
        figure = builder._render_scoped_plot(
            values, show_sensitivity,
            lambda scoped, titles: plot_metric_flows_by_zone(
                builder._maps(), scoped, metric="trip_count", origin_column=zones[0],
                destination_column=zones[1], title="Origin–destination flows", scenario_titles=titles,
                width=width, height=height, labels=labels, n_largest=None,
                max_line_width=max_line_width, min_line_width=min_line_width,
                flow_color=color, flow_opacity=float(opacity), zones_color=zones_color,
                label_data=label_data, label_sizes=tuple(label_sizes), label_color=label_color,
            ),
        )
        if destination is None:
            return figure
        return ArtifactExport(Path(destination), lambda path: figure.write_image(path), overwrite=overwrite)

    return RenderedRequest(metric, render, result_type="plot" if destination is None else "artifact",
                           explain_metadata={"exports": [] if destination is None else [str(destination)]})
