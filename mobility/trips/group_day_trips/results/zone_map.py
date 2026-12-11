"""Render configured metric results as individual step maps."""

import math
from pathlib import Path

import polars as pl

from mobility.reports import TransportZoneMaps
from mobility.runtime.assets.resolver import get_current_asset_resolver

from .artifacts import ArtifactExport
from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable
from .rendered_request import RenderedRequest


def zone_map(builder, *, metric="trip_count", by_zone="home_zone", mode=None,
             normalize_by=None, normalize_scope=None, reference=None, change="absolute",
             steps="last", scenarios=None, show_sensitivity=False,
             inner_zones_only=False, color_range=None, clamp_outliers=False, mask_outliers=False, outlier_quantile=0.98,
             labels=True, width=1200, height=850, max_labels=30, simplify_tolerance=50.0,
             destination=None, overwrite=False):
    """Plan a metric once and render a map for each requested step and scope."""
    from .metrics import METRIC_SPECS

    if by_zone not in {"home_zone", "origin_zone", "destination_zone"}:
        raise ValueError("by_zone must be home_zone, origin_zone or destination_zone.")
    if change not in {"absolute", "relative"}:
        raise ValueError("change must be 'absolute' or 'relative'.")
    relative_delta = change == "relative"
    if relative_delta and reference is None:
        raise ValueError("Relative change requires a scenario reference.")
    modal_share = metric == "modal_share"
    global_from_zones = inner_zones_only and by_zone != "home_zone" and normalize_by in {None, "person_count"}
    if modal_share:
        if not isinstance(mode, str) or not mode:
            raise ValueError("A modal share map requires a mode.")
        if normalize_by is not None or normalize_scope is not None or relative_delta:
            raise ValueError("Modal share maps use zone normalization and do not support relative deltas.")
        metric = "trip_count"
        normalize_by, normalize_scope = "metric_total", "zone"
    elif metric not in METRIC_SPECS:
        raise ValueError(f"Unknown map metric {metric!r}.")
    if not 0 < outlier_quantile <= 1:
        raise ValueError("outlier_quantile must be greater than zero and at most one.")
    if any(type(value) is not bool for value in (overwrite, clamp_outliers, mask_outliers)):
        raise TypeError("overwrite, clamp_outliers and mask_outliers must be booleans.")
    if destination is not None and not isinstance(destination, (str, Path)):
        raise TypeError("destination must be a path template.")
    if color_range is not None:
        if isinstance(color_range, (int, float)) and not isinstance(color_range, bool):
            if not math.isfinite(color_range) or color_range <= 0:
                raise ValueError("color_range must be positive and finite.")
        elif not (isinstance(color_range, (list, tuple)) and len(color_range) == 2
                  and all(isinstance(value, (int, float)) and math.isfinite(value) for value in color_range)
                  and color_range[0] < color_range[1]):
            raise ValueError("color_range must be a positive number or an increasing pair.")

    paired_reference = reference
    local_metric = builder.metric(
        metric, by_zone=by_zone, by_variable="mode" if modal_share else None,
        modes=None if modal_share else ([mode] if mode is not None else None),
        normalize_by=normalize_by, normalize_scope=normalize_scope, reference=paired_reference,
        steps=steps, scenarios=scenarios, output="table",
    )
    metric_column = builder._metric_column(METRIC_SPECS[metric].quantity, normalize_by)
    raw_column = builder._metric_column(METRIC_SPECS[metric].quantity, None)
    value_column = ("relative_gap" if relative_delta else "gap") if reference is not None else metric_column
    zone_column = builder._zone_columns(by_zone)[0]
    selected_steps = builder.results.selected_iterations(steps)
    # A study-wide global is computed from each replication before averaging.
    # For modal shares, retain zone and mode counts so the inner-zone option
    # filters trip endpoints rather than the residents making those trips.
    if modal_share:
        global_metric = builder.metric(
            "trip_count", by_zone=by_zone, by_variable="mode", steps=steps,
            reference=paired_reference,
            scenarios=scenarios, per_replication=True,
        )
    elif global_from_zones:
        global_metric = builder.metric(
            metric, by_zone=by_zone, modes=[mode] if mode is not None else None,
            steps=steps, reference=paired_reference,
            scenarios=scenarios, per_replication=True,
        )
    elif normalize_by == "metric_total":
        # These need a denominator tied to the displayed zone domain, which a
        # study-area scalar does not describe.
        global_metric = None
    else:
        global_metric = builder.metric(
            metric, by_zone=None, modes=[mode] if mode is not None else None,
            normalize_by=normalize_by,
            normalize_scope="study_area" if normalize_by is not None else None,
            reference=paired_reference,
            scenarios=scenarios, steps=steps,
            inner_zone_residents_only=inner_zones_only, per_replication=True,
        )

    population_metrics = []
    if global_from_zones and not modal_share and normalize_by == "person_count":
        def inner_population(model):
            groups = ScopedRunTable(results=model, table_name="demand_groups", iterations="last")

            def calculate_population():
                zones = model.transport_zones._get()
                inner = zones.loc[zones["is_inner_zone"], "transport_zone_id"].astype(str).tolist()
                return (groups._get().filter(pl.col("home_zone_id").cast(pl.String).is_in(inner))
                        .group_by(["scenario", "sensitivity_case", "day_type", "replication"])
                        .agg(pl.col("n_persons").sum().alias("population"))
                        .collect(engine="streaming"))

            return Metric(
                name="zone_map_inner_population", results=model,
                dependencies=[groups, model.transport_zones], planned_outputs=groups.planned_outputs,
                query={"inner_zones_only": True}, compute=calculate_population,
                selected_iterations=groups.selected_iterations, requires_simulation=False,
            )

        population_metrics.append(inner_population(builder.results))

    if global_metric is not None:
        def calculate():
            resolver = get_current_asset_resolver()
            local = resolver.get(local_metric)
            global_rows = resolver.get(global_metric)
            if isinstance(local, pl.LazyFrame):
                local = local.collect(engine="streaming")
            if isinstance(global_rows, pl.LazyFrame):
                global_rows = global_rows.collect(engine="streaming")
            scope = ["scenario", "sensitivity_case", "day_type", "step"]
            if modal_share:
                selected_mode = (pl.col("mode").str.contains("public_transport")
                                 if mode == "public_transport" else pl.col("mode") == mode)
                if mode == "public_transport":
                    # Several route-mode labels make up public transport. Combine
                    # their counts within each replication before computing shares.
                    pair_keys = scope + ["replication"]
                    expressions = [pl.col("trip_count").sum().alias("_total"),
                                   pl.when(selected_mode).then(pl.col("trip_count")).otherwise(0.0).sum().alias("_selected")]
                    if reference is not None:
                        expressions += [pl.col("reference_value").sum().alias("_reference_total"),
                                        pl.when(selected_mode).then(pl.col("reference_value")).otherwise(0.0).sum().alias("_reference_selected")]
                    pairs = global_rows.group_by(pair_keys + [zone_column]).agg(*expressions).with_columns(
                        pl.when(pl.col("_total") > 0).then(pl.col("_selected") / pl.col("_total"))
                        .otherwise(0.0).alias(metric_column)
                    )
                    if reference is not None:
                        pairs = pairs.with_columns(
                            pl.when(pl.col("_reference_total") > 0)
                            .then(pl.col("_reference_selected") / pl.col("_reference_total"))
                            .otherwise(0.0).alias(f"{metric_column}_reference")
                        ).with_columns((pl.col(metric_column) - pl.col(f"{metric_column}_reference")).alias("gap"))
                    aggregations = [pl.col(metric_column).mean()]
                    if reference is not None:
                        aggregations += [pl.col(f"{metric_column}_reference").mean(), pl.col("gap").mean(),
                                         pl.col("gap").std().alias("gap_std"),
                                         pl.col("replication").n_unique().alias("n_pairs")]
                    else:
                        aggregations.append(pl.col("replication").n_unique().alias("n_replications"))
                    local = pairs.group_by(scope + [zone_column]).agg(*aggregations).with_columns(
                        pl.lit(mode).alias("mode")
                    )
                if inner_zones_only:
                    zones = builder.results.transport_zones._get()
                    inner = zones.loc[zones["is_inner_zone"], "transport_zone_id"].astype(str).tolist()
                    global_rows = global_rows.filter(pl.col(zone_column).cast(pl.String).is_in(inner))
                pair_keys = scope + ["replication"]
                sums = [pl.col("trip_count").sum().alias("_total"),
                        pl.when(selected_mode).then(pl.col("trip_count")).otherwise(0.0).sum().alias("_selected")]
                if reference is not None:
                    sums += [pl.col("reference_value").sum().alias("_reference_total"),
                             pl.when(selected_mode).then(pl.col("reference_value")).otherwise(0.0).sum().alias("_reference_selected")]
                global_rows = global_rows.group_by(pair_keys).agg(*sums).with_columns(
                    pl.when(pl.col("_total") > 0).then(pl.col("_selected") / pl.col("_total"))
                    .otherwise(0.0).alias("_global")
                )
                if reference is not None:
                    global_rows = global_rows.with_columns(
                        (pl.col("_global") - pl.when(pl.col("_reference_total") > 0)
                         .then(pl.col("_reference_selected") / pl.col("_reference_total"))
                         .otherwise(0.0)).alias("_global")
                    )
            elif global_from_zones:
                zones = builder.results.transport_zones._get()
                inner = zones.loc[zones["is_inner_zone"], "transport_zone_id"].astype(str).tolist()
                global_rows = global_rows.filter(pl.col(zone_column).cast(pl.String).is_in(inner))
                pair_keys = scope + ["replication"]
                expressions = [pl.col(raw_column).sum()]
                if reference is not None:
                    expressions.append(pl.col("reference_value").sum())
                global_rows = global_rows.group_by(pair_keys).agg(*expressions)
                if population_metrics:
                    population = resolver.get(population_metrics[0])
                    global_rows = global_rows.join(
                        population, on=["scenario", "sensitivity_case", "day_type", "replication"], how="left"
                    ).with_columns(
                        pl.when(pl.col("population") > 0).then(pl.col(raw_column) / pl.col("population"))
                        .otherwise(0.0).alias(raw_column)
                    )
                    if reference is not None:
                        reference_population = population.rename({
                            "scenario": "_reference_scenario", "sensitivity_case": "_reference_case",
                            "population": "_reference_population",
                        })
                        reference_case = paired_reference[2] if len(paired_reference) == 3 else None
                        global_rows = global_rows.with_columns(
                            pl.lit(paired_reference[1]).alias("_reference_scenario"),
                            (pl.lit(reference_case) if reference_case is not None else pl.col("sensitivity_case"))
                            .alias("_reference_case"),
                        ).join(
                            reference_population,
                            on=["_reference_scenario", "_reference_case", "day_type", "replication"],
                            how="left",
                        ).with_columns(
                            pl.when(pl.col("_reference_population") > 0)
                            .then(pl.col("reference_value") / pl.col("_reference_population"))
                            .otherwise(0.0).alias("reference_value")
                        )
                if reference is None:
                    global_rows = global_rows.rename({raw_column: "_global"})
                else:
                    global_rows = global_rows.with_columns(
                        (pl.col(raw_column) - pl.col("reference_value")).alias("_global"),
                        pl.when(pl.col("reference_value") != 0)
                        .then((pl.col(raw_column) - pl.col("reference_value")) / pl.col("reference_value"))
                        .otherwise(None).alias("_global_relative"),
                    )
            else:
                global_rows = global_rows.rename({"gap" if reference is not None else metric_column: "_global"})
                if reference is not None:
                    global_rows = global_rows.rename({"relative_gap": "_global_relative"})
            expressions = [pl.col("_global").mean().alias("global_value")]
            if reference is not None and not modal_share:
                expressions.append(pl.col("_global_relative").mean().alias("global_relative_value"))
            summary = global_rows.group_by(scope).agg(*expressions)
            return local.join(summary, on=scope, how="left")

        table = Metric(
            name="zone_map", results=builder.results,
            dependencies=[local_metric, global_metric, *population_metrics] + ([builder.results.transport_zones] if inner_zones_only else []),
            planned_outputs=(*local_metric.planned_outputs, *global_metric.planned_outputs,
                             *(output for item in population_metrics for output in item.planned_outputs)),
            query={"metric": metric, "mode": mode, "inner_zones_only": inner_zones_only,
                   "modal_share": modal_share, "global_values_version": 2},
            compute=calculate, selected_iterations=selected_steps,
        )
    else:
        table = local_metric

    def render(values):
        if relative_delta and "global_relative_value" in values.columns:
            values = values.with_columns(pl.col("global_relative_value").alias("global_value"))
        if not show_sensitivity:
            values = values.filter(pl.col("sensitivity_case") == "base")
        scopes = values.partition_by(["scenario", "sensitivity_case", "day_type", "step"], as_dict=True)
        if not scopes:
            raise ValueError("No values are available for the selected map scope and mode.")
        population = getattr(builder.results.first_run, "population", None)
        if not callable(getattr(population, "_get", None)):
            population = None
        maps = TransportZoneMaps(builder.results.transport_zones, population=population,
                                 max_labels=max_labels, simplify_tolerance=simplify_tolerance)
        inner_ids = None
        if inner_zones_only:
            zones = builder.results.transport_zones._get()
            inner_ids = zones.loc[zones["is_inner_zone"], "transport_zone_id"].astype(str).tolist()
        rendered = {}
        paths = set()
        for key, frame in scopes.items():
            scenario, case, day_type, step = key
            if modal_share:
                # A zone with trips but none by the selected mode has a zero
                # share; retaining its other-mode rows also handles a mode
                # absent from an entire step.
                counts = [column for column in ("n_pairs", "n_replications", "global_value") if column in frame.columns]
                zones = frame.group_by(zone_column).agg(
                    *(pl.col(column).max().alias(f"_scope_{column}") for column in counts)
                )
                selected = frame.filter(pl.col("mode") == mode)
                frame = zones.join(selected, on=zone_column, how="left")
                zero_columns = [column for column in (metric_column, value_column,
                                f"{metric_column}_reference") if column in frame.columns]
                frame = frame.with_columns(pl.col(list(dict.fromkeys(zero_columns))).fill_null(0.0))
                if counts:
                    frame = frame.with_columns(
                        *(pl.coalesce(column, f"_scope_{column}").alias(column) for column in counts)
                    ).drop(*(f"_scope_{column}" for column in counts))
            # Maps cover the entire modeled zone domain, including zones with
            # no trips in any replication. Preserve scope-level annotations and
            # pair counts on those zero-valued rows.
            zone_ids = builder.results.transport_zones._get()["transport_zone_id"].astype(str).tolist()
            domain = pl.DataFrame({zone_column: zone_ids})
            frame = frame.with_columns(pl.col(zone_column).cast(pl.String))
            scope_values = {column: frame[column].drop_nulls().first()
                            for column in ("global_value", "n_pairs", "n_replications")
                            if column in frame.columns and frame[column].drop_nulls().len()}
            frame = domain.join(frame, on=zone_column, how="left").with_columns(
                pl.lit(scenario).alias("scenario"), pl.lit(case).alias("sensitivity_case"),
                pl.lit(day_type).alias("day_type"), pl.lit(step).alias("step"),
                *(pl.col(column).fill_null(0.0) for column in dict.fromkeys(
                    name for name in (metric_column, value_column, f"{metric_column}_reference")
                    if name in frame.columns and not (relative_delta and name == value_column))),
                *(pl.col(column).fill_null(value) for column, value in scope_values.items()),
            )
            data = frame.rename({zone_column: "transport_zone_id"})
            visible = data if inner_ids is None else data.filter(pl.col("transport_zone_id").cast(pl.String).is_in(inner_ids))
            if mask_outliers and visible.height:
                lower, upper = visible.select(
                    pl.col(value_column).quantile(0.25, interpolation="linear"),
                    pl.col(value_column).quantile(0.75, interpolation="linear").alias("upper"),
                ).row(0)
                if lower is not None and upper is not None:
                    spread = upper - lower
                    data = data.with_columns(
                        pl.when(pl.col(value_column).is_between(lower - 1.5 * spread, upper + 1.5 * spread))
                        .then(pl.col(value_column)).otherwise(None).alias(value_column)
                    )
                    visible = data if inner_ids is None else data.filter(pl.col("transport_zone_id").cast(pl.String).is_in(inner_ids))
            if isinstance(color_range, (int, float)):
                limits = (-float(color_range), float(color_range)) if reference is not None else (0.0, float(color_range))
            elif color_range is not None:
                limits = tuple(color_range)
            elif reference is not None:
                expression = pl.col(value_column).abs()
                bound = visible.select(
                    expression.quantile(outlier_quantile) if clamp_outliers else expression.max()
                ).item() if visible.height else None
                bound = max(float(bound or 0.0), 0.01)
                limits = (-bound, bound)
            elif modal_share:
                limits = (0.0, 1.0)
            elif visible.height:
                column = pl.col(value_column)
                lower, upper = visible.select(
                    (column.quantile(1.0 - outlier_quantile) if clamp_outliers else column.min()).alias("lower"),
                    (column.quantile(outlier_quantile) if clamp_outliers else column.max()).alias("upper"),
                ).row(0)
                lower, upper = float(lower or 0.0), float(upper or 0.0)
                if lower < upper:
                    limits = (lower, upper)
                elif upper == 0.0:
                    limits = (0.0, 0.01)
                else:
                    margin = max(abs(upper) * 0.05, 0.01)
                    limits = (upper - margin, upper + margin)
            else:
                limits = None
            uncertainty = "relative_gap_std" if relative_delta else "gap_std"
            pair_count = "n_relative_pairs" if relative_delta else "n_pairs"
            hover = [column for column in (metric_column, f"{metric_column}_reference", uncertainty, pair_count)
                     if column in data.columns and column != value_column]
            title = f"{scenario} · {case} · step {step}"
            behavior_change = getattr(getattr(builder.results, "parameters", None), "behavior_change", None)
            if callable(getattr(behavior_change, "scope_at", None)):
                scope = behavior_change.scope_at(step)
                title += f" | {getattr(scope, 'value', str(scope)).replace('_', ' ').capitalize()}"
            if "global_value" in frame.columns and frame["global_value"].drop_nulls().len():
                global_value = frame["global_value"].drop_nulls()[0]
                formatted = f"{global_value * 100:+.2f} pp" if reference is not None and modal_share else f"{global_value:+.2%}" if reference is not None and relative_delta else (
                    f"{global_value:.2%}" if modal_share else f"{global_value:+.2f}" if reference is not None else f"{global_value:.2f}"
                )
                title += f" | global {'change' if reference is not None else 'value'} {formatted}"
            if modal_share and reference is not None:
                data = data.with_columns((pl.col(value_column) * 100).alias(value_column))
                limits = tuple(value * 100 for value in limits) if limits is not None else None
            figure = maps.metric(
                data, value_column=value_column, save_name=f"{metric}-step-{step}",
                inner_zones_only=inner_zones_only, labels=labels, width=width, height=height,
                hover_columns=hover, legend_label="Modal share difference (pp)" if modal_share and reference is not None else value_column.replace("_", " "),
                frame_title=title, classify=False,
                color_continuous_scale=([[0.0, "#44546A"], [0.5, "#FFFFFF"], [1.0, "#D71A1C"]]
                                        if reference is not None else "YlOrRd"),
                color_continuous_midpoint=0.0 if reference is not None else None,
                range_color=limits, colorbar_tickformat=".0f" if modal_share and reference is not None else ".0%" if modal_share or relative_delta else None,
            )
            if destination is None:
                rendered[key] = figure
            else:
                try:
                    path = Path(str(destination).format_map({"scenario": scenario, "sensitivity_case": case,
                                                             "day_type": day_type, "step": step}))
                except (KeyError, ValueError) as exc:
                    raise ValueError("Invalid map destination template.") from exc
                if path in paths:
                    raise ValueError("Map destinations must distinguish each selected scope and step.")
                paths.add(path)
                rendered[key] = ArtifactExport(path, lambda staged, fig=figure: fig.write_image(staged), overwrite=overwrite)
        return next(iter(rendered.values())) if len(rendered) == 1 else rendered

    return RenderedRequest(table, render, result_type="plot" if destination is None else "artifact",
                           explain_metadata={"export_template": None if destination is None else str(destination)})
