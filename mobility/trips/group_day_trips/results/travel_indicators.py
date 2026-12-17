"""Combined trip, time and distance comparisons with the survey."""

from pathlib import Path

import polars as pl

from .artifacts import ArtifactExport
from .assets.metric import Metric
from .assets.person_metrics import RESULT_COLUMNS, SCOPE_COLUMNS
from .assets.scoped_tables import ScopedRunTable
from .assets.survey_diagnostics import SurveyReferenceComparison
from .rendered_request import RenderedRequest
from .plots import plot_travel_indicators


def travel_indicators(results, *, by_variable=None, normalize=True, steps="last", output="table",
                      destination=None, overwrite=False, show_sensitivity=False, width=980, height=560):
    """Plan the direct-run combined comparison, using the modeled population."""
    if by_variable not in {None, "mode", "activity", "time_bin", "distance_bin"}:
        raise ValueError("by_variable must be mode, activity, time_bin or distance_bin.")
    if type(normalize) is not bool or type(overwrite) is not bool:
        raise TypeError("normalize and overwrite must be booleans.")
    if output not in {"table", "plot"}:
        raise ValueError("output must be 'table' or 'plot'.")
    if destination is not None and (output != "plot" or not isinstance(destination, (str, Path))):
        raise ValueError("destination requires a plot and must be a path.")
    selected_steps = results.selected_iterations(steps)
    if output == "plot" and len(selected_steps) != 1:
        raise ValueError("Travel indicator plots require one selected step.")
    plan_steps = ScopedRunTable(results=results, table_name="plan_steps", iterations=steps)
    groups = ScopedRunTable(results=results, table_name="demand_groups", iterations=steps)
    reference = results.survey_reference_plan_steps
    comparison = SurveyReferenceComparison(
        plan_steps=plan_steps, reference_plan_steps=reference,
        transport_zones=results.transport_zones, demand_groups=groups, fill_missing=False,
        time_bin_breaks=(0.0, 5.0, 10.0, 20.0, 30.0, 45.0, 60.0, 1e6),
    )
    dimension = "country" if by_variable is None else by_variable

    def calculate():
        values = comparison._get()
        # A legacy aggregate groups by country; a grouped indicator combines
        # countries before dividing by the modeled study-area population.
        keys = SCOPE_COLUMNS + [dimension, "indicator"]
        per_run = values.group_by(keys).agg(
            pl.when(pl.col("model_value").count() > 0).then(pl.col("model_value").sum())
            .otherwise(None).alias("value"),
            pl.when(pl.col("reference_value").count() > 0).then(pl.col("reference_value").sum())
            .otherwise(None).alias("value_ref"),
        )
        if by_variable is None:
            per_run = per_run.filter(pl.col("value").is_not_null() & pl.col("value_ref").is_not_null())
        result_keys = RESULT_COLUMNS + [dimension, "indicator"]
        scope = groups._get().select(SCOPE_COLUMNS).unique()
        index = per_run.select(result_keys).unique()
        per_run = scope.join(index, on=RESULT_COLUMNS, how="inner").join(
            per_run, on=SCOPE_COLUMNS + [dimension, "indicator"], how="left"
        )
        # A category observed in at least one replication contributes zero in
        # the others. If it is absent from every replication, preserve the
        # direct-run full-join null for that side of the comparison.
        per_run = per_run.with_columns(*(
            pl.when(pl.col(column).count().over(result_keys) > 0)
            .then(pl.col(column).fill_null(0.0)).otherwise(None).alias(column)
            for column in ("value", "value_ref")
        ))
        if normalize:
            zone_countries = comparison._transport_zone_countries()
            population = (
                groups._get().rename({"home_zone_id": "transport_zone_id"})
                .join(zone_countries, on="transport_zone_id", how="inner")
                .group_by(SCOPE_COLUMNS + (["country"] if by_variable is None else []))
                .agg(pl.col("n_persons").sum().alias("_population"))
            )
            population_keys = SCOPE_COLUMNS + (["country"] if by_variable is None else [])
            per_run = per_run.join(population, on=population_keys, how="left").with_columns(
                (pl.col("value") / pl.col("_population")).alias("value"),
                (pl.col("value_ref") / pl.col("_population")).alias("value_ref"),
            )
        per_run = per_run.with_columns(
            (pl.col("value") - pl.col("value_ref")).alias("delta")
        ).with_columns((pl.col("delta") / pl.col("value_ref")).alias("delta_relative"))
        return (per_run.group_by(result_keys).agg(
            pl.col("value").mean(), pl.col("value").std().alias("value_std"),
            pl.col("value_ref").mean(), pl.col("delta").mean(),
            pl.col("delta").std().alias("delta_std"), pl.col("delta_relative").mean(),
            pl.col("replication").n_unique().cast(pl.UInt32).alias("n_replications"),
        ).with_columns(
            pl.col("indicator").replace_strict({"trip_count": "n_trips", "travel_time": "time",
                                                 "travel_distance": "distance"}).alias("variable")
        ).drop("indicator").sort(RESULT_COLUMNS + [dimension, "variable"]).collect(engine="streaming"))

    metric = Metric(
        name="travel_indicators", results=results,
        dependencies=[plan_steps, groups, reference, results.transport_zones],
        planned_outputs=(*plan_steps.planned_outputs, *groups.planned_outputs),
        query={"version": 3, "steps": tuple(selected_steps), "by_variable": by_variable, "normalize": normalize},
        compute=calculate, selected_iterations=selected_steps,
    )
    if output == "table":
        return metric

    def render(values):
        if not show_sensitivity:
            values = values.filter(pl.col("sensitivity_case") == "base")
        if values.is_empty():
            raise ValueError("No travel indicators are available to plot.")
        figure = plot_travel_indicators(values, dimension=dimension, width=width, height=height,
                                        scope_columns=["scenario", "sensitivity_case"])
        if destination is None:
            return figure
        return ArtifactExport(Path(destination), lambda path: figure.write_image(path), overwrite=overwrite)

    return RenderedRequest(metric, render, result_type="plot" if destination is None else "artifact",
                           explain_metadata={"exports": [] if destination is None else [str(destination)]})
