"""Configured comparisons of model and observed travel costs."""

import copy
import hashlib
from pathlib import Path

import polars as pl

from .artifacts import ArtifactExport
from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable
from .rendered_request import RenderedRequest


def travel_cost_comparison(
    results, ref_costs, *, variable="time", steps="last", output="table",
    destination=None, overwrite=False, width=760, height=560,
):
    """Plan one scoped reference comparison and optional figure or export."""
    from mobility.trips.group_day_trips.evaluation.travel_costs_evaluation import (
        TravelCostsEvaluation, _save_travel_costs_svg,
    )

    if variable not in {"time", "distance"}:
        raise ValueError("variable must be 'time' or 'distance'.")
    if output not in {"table", "plot"}:
        raise ValueError("output must be 'table' or 'plot'.")
    if destination is not None and output != "plot":
        raise ValueError("A destination requires output='plot'.")
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a boolean.")
    reference = copy.deepcopy(ref_costs)
    evaluator = TravelCostsEvaluation()
    normalized = evaluator.convert_to_dataframe(reference)
    reference_hash = hashlib.sha256(normalized.serialize()).hexdigest()
    selected_steps = results.selected_iterations(steps)
    costs = ScopedRunTable(results=results, table_name="costs", iterations=selected_steps)
    contexts = results.run_contexts
    dependencies = [costs, *(context.run.population.transport_zones for context in contexts)]
    scopes = []
    destinations = []
    for context in contexts:
        for step in selected_steps:
            if step > context.run.parameters.run.n_steps:
                raise ValueError(f"Step {step} is unavailable for scenario {context.scenario!r}.")
            scope = {"scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id,
                     "day_type": context.day_type, "replication": context.replication, "step": step}
            scopes.append(scope)
            if destination is not None:
                try:
                    destinations.append(Path(str(destination).format_map(scope)))
                except (KeyError, ValueError) as exc:
                    raise ValueError("Invalid export destination template.") from exc
    if len(set(map(str, destinations))) != len(destinations):
        raise ValueError("Export destination templates must distinguish scenarios, replications and steps.")

    def calculate():
        cost_rows = costs._get().collect(engine="streaming")
        frames = []
        aligned_reference = {}
        for context in contexts:
            zones = context.run.population.transport_zones
            if zones.inputs_hash not in aligned_reference:
                aligned_reference[zones.inputs_hash] = evaluator.join_transport_zone_ids(normalized, zones._get())
            for step in selected_steps:
                scope = {"scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id,
                         "day_type": context.day_type, "replication": context.replication, "step": step}
                condition = pl.all_horizontal(*(pl.col(name) == value for name, value in scope.items()))
                selected = cost_rows.filter(condition).drop(list(scope))
                if selected.is_empty():
                    raise ValueError(f"No travel costs available for scope {scope!r}.")
                compared = aligned_reference[zones.inputs_hash].join(selected, on=["from", "to", "mode"], suffix="_model")
                frames.append(compared.with_columns(*(pl.lit(value).alias(name) for name, value in scope.items())))
        return pl.concat(frames, how="diagonal_relaxed")

    metric = Metric(
        name="travel_cost_comparison", results=results, dependencies=dependencies,
        planned_outputs=costs.planned_outputs, query={"reference": reference_hash, "steps": tuple(selected_steps)},
        compute=calculate, selected_iterations=selected_steps,
    )
    if output == "table":
        return metric

    def render(values):
        rendered = []
        for index, scope in enumerate(scopes):
            condition = pl.all_horizontal(*(pl.col(name) == value for name, value in scope.items()))
            frame = values.filter(condition)
            if destination is None:
                value = evaluator.build_plot(frame, variable=variable, width=width, height=height)
            else:
                value = ArtifactExport(
                    destinations[index],
                    lambda path, data=frame: _save_travel_costs_svg(
                        data, variable=variable, output_path=path, width=width, height=height,
                    ),
                    overwrite=overwrite,
                )
            rendered.append((tuple(scope.values()), value))
        return rendered[0][1] if len(rendered) == 1 else dict(rendered)

    return RenderedRequest(
        metric, render, result_type="plot" if destination is None else "artifact",
        explain_metadata={"exports": [str(path) for path in destinations]},
    )
