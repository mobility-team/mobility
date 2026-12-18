"""Configured graph geometry and export requests."""

import copy
import hashlib
import io
from pathlib import Path
from types import SimpleNamespace

import geopandas as gpd
import polars as pl

from .artifacts import ArtifactExport
from .assets.metric import Metric, MetricLaneResult
from .rendered_request import RenderedRequest
from mobility.runtime.assets.resolver import get_current_asset_resolver
from mobility.trips.group_day_trips.core.pooled_run_result import SimulationDemand, current_pooled_run_result


def network_output(results, kind, *, routes=None, steps="last", destination=None, overwrite=False):
    """Plan network geometry and optional GeoPackage exports."""
    from mobility.trips.group_day_trips.evaluation.car_traffic_evaluation import CarTrafficEvaluation
    from mobility.trips.group_day_trips.evaluation.public_transport_network_evaluation import (
        PublicTransportNetworkEvaluation,
    )
    from mobility.trips.group_day_trips.evaluation.routing_evaluation import RoutingEvaluation

    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a boolean.")
    if destination is not None and not isinstance(destination, (str, Path)):
        raise TypeError("destination must be a path or path template.")
    routes = copy.deepcopy(routes)
    route_hash = None
    if kind == "routing":
        if not isinstance(routes, list) or not routes:
            raise ValueError("routes must be a non-empty list of route declarations.")
        normalized = RoutingEvaluation(None).convert_to_dataframe(routes)
        route_hash = hashlib.sha256(normalized.serialize()).hexdigest()
    elif kind not in {"public_transport_network", "car_traffic"}:
        raise ValueError(f"Unknown network output {kind!r}.")

    if kind == "car_traffic":
        selected_steps = results.selected_iterations(steps)
    else:
        selected_steps = [None]
    dependencies = []
    planned_outputs = []
    entries = []
    destinations = []
    for context in results.run_contexts:
        run = context.run
        for step in selected_steps:
            if step is not None and step > run.parameters.run.n_steps:
                raise ValueError(f"Step {step} is unavailable for scenario {context.scenario!r}.")
            modes = run.iteration_transport_cost_assets[(step or 1) - 1].modes
            if kind == "routing":
                graph = RoutingEvaluation(SimpleNamespace(modes=modes)).get_mode_graph(modes, "car")
                dependencies.append(run.population.transport_zones)
            elif kind == "car_traffic":
                car_modes = [mode for mode in modes if mode.inputs["parameters"].name == "car"]
                if not car_modes:
                    raise ValueError("No car mode in the model.")
                graph = car_modes[0].inputs["travel_costs"].modified_path_graph
                flow = run.iteration_transport_cost_assets[step - 1].congestion_flows
                dependencies.append(flow)
                planned_outputs.append(flow)
            else:
                transit_modes = [mode for mode in modes if mode.inputs["parameters"].name == "walk/public_transport/walk"]
                if not transit_modes:
                    raise ValueError("No public transport mode in the model.")
                graph = transit_modes[0].inputs["travel_costs"].intermodal_graph.public_transport_graph
            dependencies.append(graph)
            scope = {
                "scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id,
                "day_type": context.day_type, "replication": context.replication,
            }
            if step is not None:
                scope["step"] = step
            entries.append((context, graph, scope, modes))
            if destination is not None:
                try:
                    destinations.append(Path(str(destination).format_map(scope)))
                except (KeyError, ValueError) as exc:
                    raise ValueError("Invalid export destination template.") from exc
    if len(set(map(str, destinations))) != len(destinations):
        raise ValueError("Use scenario, sensitivity_case, day_type, replication or step in the destination template to distinguish exports.")

    def calculate(iteration=None, coordinator=None):
        rows = []
        computed = {}
        for context, graph, scope, modes in entries:
            run = context.run
            if iteration is not None and scope.get("step") != iteration:
                continue
            if coordinator is not None and getattr(run, "pooled_run", None) is not coordinator:
                continue
            zones = run.population.transport_zones
            key = (graph.inputs_hash, zones.inputs_hash if kind == "routing" else None)
            if kind == "car_traffic":
                key += (run.inputs_hash, scope["step"])
            if key not in computed:
                data = SimpleNamespace(modes=modes, transport_zones=zones, run=run, parameters=run.parameters)
                if kind == "routing":
                    frame = RoutingEvaluation(data).calculate(routes)
                elif kind == "car_traffic":
                    active = current_pooled_run_result(getattr(run, "pooled_run", None))
                    flows = getattr(active, "congestion_flows_by_run_key", None)
                    if flows is not None:
                        data.road_flow_asset = flows[run.pooled_run_key]
                    frame = CarTrafficEvaluation(data).calculate(scope["step"])
                else:
                    frame = PublicTransportNetworkEvaluation(data).calculate()
                buffer = io.BytesIO()
                frame.to_parquet(buffer)
                computed[key] = buffer.getvalue()
            rows.append({**scope, "geometry_data": computed[key]})
        return pl.DataFrame(rows)

    metric = Metric(
        name=kind, results=results, dependencies=dependencies, planned_outputs=planned_outputs,
        query={
            "resolved_modes_version": 2,
            "route_hash": route_hash,
            "runs": tuple((context.scenario_context.computational_identity(), tuple(scope.items()))
                          for context, _, scope, _ in entries),
        },
        compute=calculate, selected_iterations=selected_steps if kind == "car_traffic" else (),
        compute_iteration=(lambda iteration: calculate(iteration)) if kind == "car_traffic" else None,
        requires_simulation=kind == "car_traffic",
    )
    if kind == "car_traffic":
        metric.step_scoped = True
        metric.traffic_graph_steps = tuple(selected_steps)
        metric.compute_lane = lambda iteration: MetricLaneResult(
            calculate(iteration, getattr(get_current_asset_resolver(), "result_coordinator", None))
        )
        metric.finish_lanes = lambda parts: pl.concat([part.values for part in parts], how="vertical_relaxed")
        metric.simulation_demand = SimulationDemand(
            steps=tuple(selected_steps), artifacts=("congestion_flows",),
            final_outputs=False, mnl_flows=False,
        )

    def render(values):
        output = []
        for index, row in enumerate(values.iter_rows(named=True)):
            names = ("scenario", "sensitivity_case", "day_type", "replication")
            scope = {name: row[name] for name in names}
            if kind == "car_traffic":
                scope["step"] = row["step"]
            frame = gpd.read_parquet(io.BytesIO(row["geometry_data"]))
            for name, value in scope.items():
                frame[name] = value
            if destination is None:
                value = frame
            else:
                value = ArtifactExport(
                    destinations[index], lambda staged, data=frame: data.to_file(staged, layer="graph", driver="GPKG"),
                    overwrite=overwrite,
                )
            output.append((tuple(scope.values()), value))
        return output[0][1] if len(output) == 1 else dict(output)

    return RenderedRequest(
        metric, render, result_type="artifact" if destination is not None else "geodataframe",
        explain_metadata={
            "inputs": sorted({getattr(asset, "table_name", asset.__class__.__name__) for asset in dependencies}),
            "exports": [str(path) for path in destinations],
            "scratch": "request-local managed routing files" if kind == "routing" else "none",
        },
    )
