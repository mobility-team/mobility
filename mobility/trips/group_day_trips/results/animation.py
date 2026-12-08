"""Animated maps built from shared scoped comparison metrics."""

import io
from pathlib import Path

import polars as pl
from PIL import Image

from mobility.reports import TransportZoneMaps
from mobility.runtime.assets.resolver import get_current_asset_resolver

from .artifacts import ArtifactExport
from .assets.metric import Metric
from .mode_style import _mode_label
from .rendered_request import RenderedRequest


def _animation_bytes(results, values, *, zone_column, mode, value_type, duration_ms,
                     inner_zones_only, color_range, labels, width, height,
                     max_labels, simplify_tolerance):
    """Render one mode and scenario into an in-memory GIF."""
    maps = TransportZoneMaps(
        results.transport_zones, population=results.population,
        max_labels=max_labels, simplify_tolerance=simplify_tolerance,
    )
    images = []
    try:
        for step in sorted(values["step"].unique().to_list()):
            frame = values.filter(pl.col("step") == step).rename({zone_column: "transport_zone_id"})
            if isinstance(color_range, (int, float)):
                limits = (-abs(float(color_range)), abs(float(color_range)))
            elif color_range is None:
                maximum = frame["gap"].abs().max() or 0.0
                limits = (-maximum, maximum) if maximum else None
            else:
                limits = tuple(color_range)
            global_gap = frame["global_gap"][0] if frame.height else 0.0
            behavior_change = getattr(getattr(results, "parameters", None), "behavior_change", None)
            if callable(getattr(behavior_change, "scope_at", None)):
                scope = behavior_change.scope_at(step)
                scope_label = getattr(scope, "value", str(scope)).replace("_", " ").capitalize()
            else:
                scope_label = "Full replanning"
            change_label = (f"Global delta: {global_gap:+.2%}" if value_type == "modal_share_delta"
                            else f"Global delta: {global_gap:+,.0f} trips")
            legend = (f"{_mode_label(mode)} modal share difference" if value_type == "modal_share_delta"
                      else f"{_mode_label(mode)} trip count difference")
            figure = maps.metric(
                frame, value_column="gap", save_name="modal-share-delta",
                inner_zones_only=inner_zones_only, labels=labels, width=width, height=height,
                frame_title=f"Iteration {step}\n{scope_label}\n{change_label}",
                legend_label=legend,
                classify=False, color_continuous_scale=[[0.0, "#44546A"], [0.5, "#FFFFFF"], [1.0, "#D71A1C"]],
                color_continuous_midpoint=0.0, range_color=limits,
                colorbar_tickformat=".0%" if value_type == "modal_share_delta" else None,
            )
            with Image.open(io.BytesIO(figure.to_image(format="png", width=width, height=height))) as image:
                images.append(image.convert("P", palette=Image.ADAPTIVE))
        if not images:
            raise ValueError(f"No comparison data is available for mode {mode!r}.")
        output = io.BytesIO()
        images[0].save(output, format="GIF", save_all=True, append_images=images[1:], duration=duration_ms, loop=0)
        return output.getvalue()
    finally:
        for image in images:
            image.close()


def modal_share_delta_animation(
    builder, *, reference, modes, steps="all", by_zone="home_zone", duration_ms=500,
    value_type="modal_share_delta", inner_zones_only=False, color_range=None,
    labels=True, width=1200, height=850, max_labels=30, simplify_tolerance=50.0,
    destination=None, overwrite=False, scenarios=None, show_sensitivity=False,
    replication_pairs=None,
):
    """Declare a batched comparison and render one GIF per scenario and mode."""
    if not isinstance(modes, (list, tuple)) or not modes or not all(isinstance(mode, str) and mode for mode in modes):
        raise ValueError("modes must contain at least one mode name.")
    if len(set(modes)) != len(modes):
        raise ValueError("modes must not contain duplicates.")
    if type(duration_ms) is not int or duration_ms <= 0:
        raise ValueError("duration_ms must be a positive integer.")
    if value_type not in {"modal_share_delta", "n_trips_delta"}:
        raise ValueError("value_type must be 'modal_share_delta' or 'n_trips_delta'.")
    if by_zone not in {"home_zone", "origin_zone", "destination_zone"}:
        raise ValueError("by_zone must select home, origin or destination zones.")
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a boolean.")
    if destination is not None and not isinstance(destination, (str, Path)):
        raise TypeError("destination must be a path or path template.")
    selected_steps = builder.results.selected_iterations(steps)
    common = {
        "by_variable": "mode", "steps": selected_steps, "reference": reference,
        "scenarios": scenarios, "inner_zone_residents_only": False,
        "replication_pairs": replication_pairs,
    }
    if value_type == "modal_share_delta":
        zone_options = {"normalize_by": "metric_total", "normalize_scope": "zone"}
    else:
        zone_options = {}
    if isinstance(reference, tuple) and len(reference) == 2 and reference[0] == "scenario":
        common["reference"] = ("model", builder.results, reference[1], None)
    elif isinstance(reference, tuple) and len(reference) == 3 and reference[0] == "scenario":
        common["reference"] = ("model", builder.results, reference[1], reference[2])
    zone_metric = builder.metric("trip_count", by_zone=by_zone, **zone_options, **common)
    global_common = dict(common)
    global_metric = builder.metric(
        "trip_count", by_zone=by_zone, per_replication=True, **global_common
    )
    zone_column = builder._zone_columns(by_zone)[0]

    def calculate():
        resolver = get_current_asset_resolver()
        zone_values = resolver.get(zone_metric)
        global_values = resolver.get(global_metric)
        if isinstance(zone_values, pl.LazyFrame):
            zone_values = zone_values.collect(engine="streaming")
        if isinstance(global_values, pl.LazyFrame):
            global_values = global_values.collect(engine="streaming")
        zone_keys = ["scenario", "sensitivity_case", "day_type", "step", zone_column]
        requested_index = global_values.select(zone_keys).unique().join(
            pl.DataFrame({"mode": list(modes)}), how="cross"
        )
        pair_keys = ["scenario", "sensitivity_case", "day_type", "step", "replication", "reference_replication"]
        if "public_transport" in modes:
            is_transit = pl.col("mode").str.contains("public_transport")
            by_zone = global_values.group_by(pair_keys + [zone_column]).agg(
                pl.col("trip_count").sum().alias("_total"),
                pl.col("reference_value").sum().alias("_reference_total"),
                pl.when(is_transit).then(pl.col("trip_count")).otherwise(0.0).sum().alias("trip_count"),
                pl.when(is_transit).then(pl.col("reference_value")).otherwise(0.0).sum().alias("reference_value"),
            ).with_columns(pl.lit("public_transport").alias("mode"))
            if value_type == "modal_share_delta":
                gap = (pl.when(pl.col("_total") > 0).then(pl.col("trip_count") / pl.col("_total")).otherwise(0.0)
                       - pl.when(pl.col("_reference_total") > 0)
                       .then(pl.col("reference_value") / pl.col("_reference_total")).otherwise(0.0))
            else:
                gap = pl.col("trip_count") - pl.col("reference_value")
            transit = by_zone.with_columns(gap.alias("gap")).group_by(
                ["scenario", "sensitivity_case", "day_type", "step", zone_column, "mode"]
            ).agg(pl.col("gap").mean())
            zone_values = pl.concat([zone_values.filter(pl.col("mode") != "public_transport"), transit],
                                    how="diagonal_relaxed")
        if inner_zones_only:
            zones = builder.results.transport_zones.get()
            inner = zones.loc[zones["is_inner_zone"], "transport_zone_id"].astype(str).tolist()
            global_values = global_values.filter(pl.col(zone_column).cast(pl.String).is_in(inner))
        by_mode = global_values.group_by(pair_keys + ["mode"]).agg(
            pl.col("trip_count").sum(), pl.col("reference_value").sum()
        )
        if value_type == "modal_share_delta":
            by_mode = by_mode.with_columns(
                current_total=pl.col("trip_count").sum().over(pair_keys),
                reference_total=pl.col("reference_value").sum().over(pair_keys),
            )
            if "public_transport" in modes:
                transit = by_mode.group_by(pair_keys).agg(
                    pl.when(pl.col("mode").str.contains("public_transport")).then(pl.col("trip_count")).otherwise(0.0).sum().alias("trip_count"),
                    pl.when(pl.col("mode").str.contains("public_transport")).then(pl.col("reference_value")).otherwise(0.0).sum().alias("reference_value"),
                    pl.col("current_total").first(), pl.col("reference_total").first(),
                ).with_columns(pl.lit("public_transport").alias("mode"))
                by_mode = pl.concat([by_mode.filter(pl.col("mode") != "public_transport"), transit],
                                    how="diagonal_relaxed")
            by_mode = by_mode.with_columns(
                (pl.when(pl.col("current_total") > 0)
                 .then(pl.col("trip_count") / pl.col("current_total")).otherwise(0.0)
                 - pl.when(pl.col("reference_total") > 0)
                 .then(pl.col("reference_value") / pl.col("reference_total")).otherwise(0.0))
                .alias("global_gap")
            )
        else:
            if "public_transport" in modes:
                transit = by_mode.group_by(pair_keys).agg(
                    pl.when(pl.col("mode").str.contains("public_transport")).then(pl.col("trip_count")).otherwise(0.0).sum().alias("trip_count"),
                    pl.when(pl.col("mode").str.contains("public_transport")).then(pl.col("reference_value")).otherwise(0.0).sum().alias("reference_value"),
                ).with_columns(pl.lit("public_transport").alias("mode"))
                by_mode = pl.concat([by_mode.filter(pl.col("mode") != "public_transport"), transit],
                                    how="diagonal_relaxed")
            by_mode = by_mode.with_columns(
                (pl.col("trip_count") - pl.col("reference_value")).alias("global_gap")
            )
        keys = ["scenario", "sensitivity_case", "day_type", "step", "mode"]
        global_gaps = by_mode.group_by(keys).agg(pl.col("global_gap").mean())
        return (requested_index.join(zone_values, on=zone_keys + ["mode"], how="left")
                .with_columns(pl.col("gap").fill_null(0.0))
                .join(global_gaps, on=keys, how="left")
                .with_columns(pl.col("global_gap").fill_null(0.0)))

    metric = Metric(
        name="modal_share_delta_animation", results=builder.results,
        dependencies=[zone_metric, global_metric],
        planned_outputs=(*zone_metric.planned_outputs, *global_metric.planned_outputs),
        query={"steps": tuple(selected_steps), "modes": tuple(modes), "value_type": value_type,
               "inner_zones_only": inner_zones_only},
        compute=calculate, selected_iterations=selected_steps,
    )

    def render(values):
        if not show_sensitivity:
            values = values.filter(pl.col("sensitivity_case") == "base")
        grouped = values.partition_by(["scenario", "sensitivity_case", "day_type", "mode"], as_dict=True)
        if not grouped:
            raise ValueError("No comparison rows are available for the selected modes.")
        exports = {}
        used_paths = set()
        for key, frame in grouped.items():
            scenario, case, day_type, mode = key
            scope = {"scenario": scenario, "sensitivity_case": case, "day_type": day_type, "mode": mode}
            options = dict(
                zone_column=zone_column, mode=mode, value_type=value_type, duration_ms=duration_ms,
                inner_zones_only=inner_zones_only, color_range=color_range, labels=labels,
                width=width, height=height, max_labels=max_labels, simplify_tolerance=simplify_tolerance,
            )
            if destination is None:
                exports[key] = _animation_bytes(builder.results, frame, **options)
            else:
                try:
                    path = Path(str(destination).format_map(scope))
                except (KeyError, ValueError) as exc:
                    raise ValueError("Invalid animation destination template.") from exc
                if path in used_paths:
                    raise ValueError("Animation destinations must distinguish scenarios, sensitivity cases and modes.")
                used_paths.add(path)
                exports[key] = ArtifactExport(
                    path, lambda staged, data=frame, settings=options: staged.write_bytes(
                        _animation_bytes(builder.results, data, **settings)
                    ), overwrite=overwrite,
                )
        return exports

    return RenderedRequest(
        metric, render, result_type="artifact" if destination is not None else "animation",
        explain_metadata={"export_template": None if destination is None else str(destination), "scratch": "in memory"},
    )
