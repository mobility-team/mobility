"""Plan and compute named outputs together."""

from dataclasses import dataclass

import networkx as nx

import polars as pl

from mobility.outputs import Output
from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.file_asset import asset_planning_context
from mobility.runtime.assets.graph import asset_graph_key, build_asset_graph_from_roots
from mobility.runtime.assets.resolver import asset_resolution_context
from mobility.transport.costs.transport_costs import TransportCosts
from mobility.trips.group_day_trips.results.artifacts import publish_artifacts
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.result_table import ResultTable
from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner


@dataclass
class ExecutionPlan:
    """Requests and dependencies resolved for one execution of a batch."""

    roots: dict
    nodes: list
    simulation_requests: dict
    transport_assets: dict
    graph: object
    descriptions: dict
    pooled_runs: tuple


@dataclass(frozen=True)
class PooledStep:
    """One logical step of a cohort, identified within this execution plan."""

    coordinator: object
    step: int


def build_execution_plan(roots):
    """Bind outputs and inspect the shared graph without computing assets."""
    nodes = []
    visited = set()

    def visit(node):
        if not isinstance(node, Output):
            raise TypeError("Batch values must be Mobility output declarations.")
        if id(node) in visited:
            return
        if node.source is not None:
            visit(node.source)
        visited.add(id(node))
        nodes.append(node)

    for node in roots.values():
        visit(node)

    simulation_requests = {}
    transport_assets = {}
    descriptions = {}
    output_requests = {}
    graph_roots = []
    for node in nodes:
        if node.kind == "derived":
            continue
        model = node.model
        model._validate_model_scope()
        scenario = node.options["scenario"]
        if scenario is not None and scenario not in model.scenarios:
            raise ValueError(f"Unknown configured scenario {scenario!r}.")
        if node.kind == "transport_costs":
            step = node.options["steps"]
            if not isinstance(step, int) or isinstance(step, bool) or step < 1:
                raise ValueError("Transport costs need a positive integer step.")
            variants = [item for item in model.expanded_scenarios
                        if scenario is None or item.name == scenario]
            costs = TransportCosts(model.modes)
            assets = [(variant, costs.for_iteration(step, scenario=variant)) for variant in variants]
            transport_assets[node] = assets
            graph_roots.extend(asset for _, asset in assets)
        else:
            options = dict(node.options)
            options.pop("scenario")
            if node.kind == "plan_steps":
                columns = options.get("columns")
                if scenario is not None and columns is not None and "scenario" not in columns:
                    options["columns"] = [*columns, "scenario"]
                request = model._planner._table_builder.plan_steps(**options)
            else:
                options["scenarios"] = scenario
                request = getattr(model._planner._metric_builder, node.kind)(**options)
            simulation_requests.setdefault(model._planner, {})[str(id(node))] = request
            output_requests[node] = request
            graph_roots.append(getattr(request, "metric", request))
    labels = {str(id(node)): name for name, node in reversed(list(roots.items()))}
    for index, node in enumerate(nodes):
        labels.setdefault(str(id(node)), f"dependency_{index + 1}")
    for planner, requests in simulation_requests.items():
        description = planner._explain_requests(requests)
        description["outputs"] = {labels[name]: info for name, info in description["outputs"].items()}
        for lane in description["lanes"]:
            lane["step_outputs"] = {
                step: [labels[name] for name in names]
                for step, names in lane["step_outputs"].items()
            }
        descriptions[planner] = description
    graph = build_asset_graph_from_roots(graph_roots, include_node_data=False)
    pooled_runs = []
    for planner, requests in simulation_requests.items():
        planned_requests = [getattr(request, "metric", request) for request in requests.values()]
        runner = SimulationRunner(requests=planned_requests, resolver=None)
        simulation_inputs = runner._simulation_inputs(planned_requests)
        # An unknown dependency cannot be pruned safely. Keep the existing
        # complete-execution fallback and make that decision visible in preview.
        fallback = [request for request in runner._unique_requests(planned_requests)
                    if isinstance(request, Metric) and request.requires_simulation
                    and request.compute_iteration is None
                    and runner._declared_result_inputs(request) is None
                    and not runner._metric_is_cached(request)]
        simulation_inputs = runner._unique_requests([*simulation_inputs, *fallback])
        if fallback:
            description = descriptions[planner]
            description["fallback_reason"] = (
                "Some dependencies do not declare step requirements; "
                "the affected cohort uses complete execution."
            )
            for lane in description["lanes"]:
                lane["simulation_steps"] = lane["configured_steps"]
                lane["computations"] = ["Use complete cohort execution because requirements are unknown"]
        coordinators = []
        for request in simulation_inputs:
            contexts = getattr(request, "run_contexts", None)
            if contexts is None:
                contexts = request.results.run_contexts
            for context in contexts:
                coordinator = getattr(context.run, "pooled_run", None)
                if coordinator is not None and not any(coordinator is item for item in coordinators):
                    coordinators.append(coordinator)
        for coordinator in coordinators:
            if not hasattr(coordinator, "_advance_pooled_run_step"):
                continue
            members = runner._requests_for_coordinator(simulation_inputs, coordinator)
            pool_plan = runner.plan_pooled_run(coordinator, members)
            pooled_runs.append(pool_plan)
            previous = None
            for step in range(1, pool_plan.stop_step + 1):
                current = PooledStep(coordinator, step)
                graph.add_node(current)
                if previous is not None:
                    graph.add_edge(previous, current)
                else:
                    initial_assets = [run.initial_iteration_state for run in coordinator.runs.values()]
                    graph = nx.compose(graph, build_asset_graph_from_roots(initial_assets, include_node_data=False))
                    for asset in initial_assets:
                        graph.add_edge(asset, current)
                for request in pool_plan.consumers_by_step.get(step, ()):
                    graph.add_edge(current, request)
                previous = current

    for node in nodes:
        graph.add_node(node)
        if node.source is not None:
            graph.add_edge(node.source, node)
        elif node in transport_assets:
            for _, asset in transport_assets[node]:
                graph.add_edge(asset, node)
        else:
            request = output_requests[node]
            graph.add_edge(getattr(request, "metric", request), node)
    # Several requests can construct distinct Python objects for the same
    # computational asset. Keep only one graph node for each asset identity.
    canonical = {}
    aliases = {}
    for item in graph:
        if isinstance(item, Asset):
            aliases[item] = canonical.setdefault(asset_graph_key(item), item)
    graph = nx.relabel_nodes(graph, aliases, copy=True)
    if not nx.is_directed_acyclic_graph(graph):
        raise ValueError("The requested outputs contain a dependency cycle.")
    return ExecutionPlan(dict(roots), nodes, simulation_requests, transport_assets, graph, descriptions,
                         tuple(pooled_runs))


def execute_plan(plan):
    """Execute a planned batch using one asset-resolution context."""
    values = {}
    opened_tables = []
    try:
        with asset_resolution_context() as resolver:
            shared_costs = [asset for assets in plan.transport_assets.values() for _, asset in assets]
            costs_by_model = {}
            for node, assets in plan.transport_assets.items():
                costs_by_model.setdefault(id(node.model), []).append((node, assets))
            tasks = []
            for planner, requests in plan.simulation_requests.items():
                tasks.append((planner, requests, costs_by_model.pop(id(planner.model), [])))
            tasks.extend((None, {}, costs) for costs in costs_by_model.values())

            # Count task-level uses so a shared transport table survives through
            # its final simulation or standalone-output consumer.
            shared_by_key = {asset_graph_key(asset): asset for asset in shared_costs}
            task_keys = []
            for planner, requests, cost_outputs in tasks:
                keys = {asset_graph_key(asset) for _, assets in cost_outputs for _, asset in assets}
                for request in requests.values():
                    root = getattr(request, "metric", request)
                    root_key = asset_graph_key(root)
                    canonical_root = next((item for item in plan.graph
                                           if isinstance(item, Asset) and asset_graph_key(item) == root_key), None)
                    if canonical_root is None:
                        continue
                    keys.update(asset_graph_key(item) for item in nx.ancestors(plan.graph, canonical_root)
                                if isinstance(item, Asset) and asset_graph_key(item) in shared_by_key)
                task_keys.append(keys)
            remaining = {key: sum(key in keys for keys in task_keys) for key in shared_by_key}
            with resolver.pin_in_memory_assets(shared_costs):
                for (planner, requests, cost_outputs), keys in zip(tasks, task_keys):
                    for node, assets in cost_outputs:
                        values[id(node)] = pl.concat([
                            asset.get().with_columns(
                                pl.lit(variant.name).alias("scenario"),
                                pl.lit(variant.sensitivity_case_id).alias("sensitivity_case"),
                            ) for variant, asset in assets
                        ], how="diagonal")
                    if planner is not None:
                        planner._validate_requests(requests)
                        planned = {name: getattr(request, "metric", request) for name, request in requests.items()}
                        computed = SimulationRunner(
                            requests=list(planned.values()), resolver=resolver,
                            pooled_plans=plan.pooled_runs,
                        ).execute()
                        # Track every owned table before rendering or transforming:
                        # either operation may fail before its sibling is visited.
                        opened_tables.extend(value for value in computed.values()
                                             if isinstance(value, ResultTable))
                        for name, request in requests.items():
                            value = computed[asset_graph_key(planned[name])]
                            if hasattr(request, "render"):
                                value = request.render(value)
                            if isinstance(value, ResultTable):
                                node = next(item for item in plan.nodes if str(id(item)) == name)
                                scenario = node.options.get("scenario")
                                if scenario is not None:
                                    value = value.filter(pl.col("scenario") == scenario)
                                    if node.options.get("columns") is not None:
                                        value = value.select(node.options["columns"])
                            values[int(name)] = value
                    for key in keys:
                        if key not in remaining:
                            continue
                        remaining[key] -= 1
                        if remaining[key] == 0:
                            resolver.pinned_asset_keys.discard(key)
                            resolver._discard_execution_cost_asset(key)
            for node in plan.nodes:
                if node.kind == "derived":
                    values[id(node)] = node.transform(values[id(node.source)])
            result = publish_artifacts({name: values[id(node)] for name, node in plan.roots.items()})
            returned_ids = {id(value._storage) for value in result.values() if isinstance(value, ResultTable)}
            for value in opened_tables:
                if id(value._storage) not in returned_ids:
                    value.close()
            return result
    except Exception:
        for value in opened_tables:
            value.close()
        raise


class Batch:
    """Named outputs to inspect and compute together."""

    def __init__(self, **outputs):
        if not outputs:
            raise ValueError("A batch needs at least one output.")
        self.outputs = dict(outputs)

    def explain(self):
        with asset_planning_context():
            plan = build_execution_plan(self.outputs)
        labels = {id(node): name for name, node in plan.roots.items()}
        outputs = {}
        for name, node in plan.roots.items():
            detail = {"type": node.kind}
            if node.kind == "derived":
                detail["source"] = labels.get(id(node.source), "unreturned dependency")
            elif node.kind == "transport_costs":
                detail.update({
                    "scenario": node.options["scenario"],
                    "step": node.options["steps"],
                    "cache": "execution-scoped; upstream files are checked when computed",
                    "simulation_steps": 0,
                })
            outputs[name] = detail
        pooled_runs = []
        for pool in plan.pooled_runs:
            runs = list(pool.coordinator.runs.values())
            pooled_runs.append({
                "replication": runs[0].replication,
                "seed": runs[0].parameters.run.seed,
                "cohort": [{"scenario": run.scenario, "sensitivity_case": run.sensitivity_case_id}
                           for run in runs],
                "required_steps": sorted(pool.consumers_by_step),
                "stop_step": pool.stop_step,
                "resume_step": pool.resume_step,
                "restore_or_replay_steps": [step for step in sorted(pool.consumers_by_step)
                                            if pool.resume_step is not None and step <= pool.resume_step],
                "final_outputs": pool.requirements.final_outputs,
                "inner_flows": pool.requirements.mnl_flows,
                "diagnostics": pool.requirements.record_diagnostics,
                "traffic_steps": sorted(pool.requirements.traffic_steps),
            })
        return {
            "outputs": outputs,
            "simulation_plans": list(plan.descriptions.values()),
            "pooled_runs": pooled_runs,
            "asset_count": len(plan.graph),
        }

    def compute(self):
        return execute_plan(build_execution_plan(self.outputs))


def batch(**outputs):
    """Declare named outputs for one shared execution."""
    return Batch(**outputs)
