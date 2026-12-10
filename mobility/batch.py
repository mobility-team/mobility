"""Plan and compute named outputs together."""

from dataclasses import dataclass

import networkx as nx

import polars as pl

from mobility.outputs import Output
from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.planning import PreviewRequiresExecution, asset_planning_context
from mobility.runtime.assets.in_memory_asset import InMemoryAsset
from mobility.runtime.assets.graph import (
    asset_graph_key, build_asset_graph, build_asset_graph_from_roots, is_file_asset, iter_asset_dependencies,
)
from mobility.runtime.assets.resolver import asset_resolution_context
from mobility.trips.group_day_trips.results.artifacts import publish_artifacts
from mobility.trips.group_day_trips.results.assets.metric import Metric
from mobility.trips.group_day_trips.results.assets.scoped_tables import ScopedRunTable
from mobility.trips.group_day_trips.results.result_table import ResultTable
from mobility.trips.group_day_trips.results.simulation_runner import SimulationRunner


@dataclass
class ExecutionPlan:
    """Requests and dependencies resolved for one execution of a batch."""

    roots: dict
    nodes: list
    simulation_requests: dict
    standalone_assets: dict
    graph: object
    descriptions: dict
    pooled_runs: tuple
    tasks: tuple
    shared_assets: dict
    consumer_counts: dict


@dataclass(frozen=True)
class ExecutionTask:
    """One group of ready standalone outputs and simulation requests."""

    planner: object | None
    requests: dict
    outputs: tuple
    asset_keys: frozenset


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
    standalone_assets = {}
    descriptions = {}
    output_requests = {}
    graph_roots = []
    for node in nodes:
        planner, request, assets = node.bind()
        if assets:
            standalone_assets[node] = assets
            graph_roots.extend(asset for _, asset in assets)
        elif request is not None:
            simulation_requests.setdefault(planner, {})[str(id(node))] = request
            output_requests[node] = request
            graph_roots.append(getattr(request, "metric", request))
    # A standalone asset can itself depend on a simulation result. Include
    # those hidden requests in the same batch before resolving the asset.
    if standalone_assets:
        direct_assets = [asset for assets in standalone_assets.values() for _, asset in assets]
        dependencies = build_asset_graph_from_roots(direct_assets, include_node_data=False)
        for dependency in dependencies:
            if isinstance(dependency, (Metric, ScopedRunTable)) and dependency.results is not None:
                requests = simulation_requests.setdefault(dependency.results, {})
                key = asset_graph_key(dependency)
                if not any(asset_graph_key(getattr(item, "metric", item)) == key for item in requests.values()):
                    requests[str(id(dependency))] = dependency
                    graph_roots.append(dependency)

    labels = {str(id(node)): name for name, node in reversed(list(roots.items()))}
    for requests in simulation_requests.values():
        for name in requests:
            labels.setdefault(name, "unreturned asset dependency")
    for index, node in enumerate(nodes):
        labels.setdefault(str(id(node)), f"dependency_{index + 1}")
    for planner, requests in simulation_requests.items():
        description = planner._explain_requests(requests)
        for info in description["outputs"].values():
            if "shared_with" in info:
                info["shared_with"] = [labels.get(name, name) for name in info["shared_with"]]
        description["outputs"] = {labels[name]: info for name, info in description["outputs"].items()}
        for lane in description["lanes"]:
            lane["step_outputs"] = {
                step: [labels[name] for name in names]
                for step, names in lane["step_outputs"].items()
            }
        descriptions[planner] = description
    graph_edges = []
    pooled_steps = []
    pooled_runs = []
    for planner, requests in simulation_requests.items():
        planned_requests = [getattr(request, "metric", request) for request in requests.values()]
        runner = SimulationRunner(requests=planned_requests, resolver=None)
        simulation_inputs = runner._simulation_inputs(planned_requests)
        # An unknown dependency cannot be pruned safely. Keep the existing
        # complete-execution fallback and make that decision visible in preview.
        fallback = [request for request in runner._unique_requests(planned_requests)
                    if isinstance(request, Metric) and request.requires_simulation
                    and getattr(request, "simulation_demand", None) is None
                    and request.compute_iteration is None and request.compute_lane is None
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
            if (not hasattr(coordinator, "_advance_pooled_run_step") or
                    not all(hasattr(run, "initial_iteration_state") and hasattr(run, "iteration_state_assets")
                            for run in coordinator.runs.values())):
                continue
            members = runner._requests_for_coordinator(simulation_inputs, coordinator)
            pool_plan = runner.plan_pooled_run(coordinator, members)
            pooled_runs.append(pool_plan)
            previous = None
            for step in range(1, pool_plan.stop_step + 1):
                current = PooledStep(coordinator, step)
                pooled_steps.append(current)
                if previous is not None:
                    graph_edges.append((previous, current))
                else:
                    initial_assets = [run.initial_iteration_state for run in coordinator.runs.values()]
                    graph_roots.extend(initial_assets)
                    graph_edges.extend((asset, current) for asset in initial_assets)
                # The pooled step uses every member's step-specific inputs,
                # including costs, search inputs and random seeds.
                step_inputs = []
                for run in coordinator.runs.values():
                    state = run.iteration_state_assets[step - 1]
                    for value in state.inputs.values():
                        step_inputs.extend(iter_asset_dependencies(value))
                graph_roots.extend(step_inputs)
                graph_edges.extend((asset, current) for asset in step_inputs)
                graph_edges.extend((current, request)
                                   for request in pool_plan.consumers_by_step.get(step, ()))
                previous = current

    unique_roots = {asset_graph_key(asset): asset for asset in graph_roots}
    graph = build_asset_graph_from_roots(list(unique_roots.values()), include_node_data=False)
    graph.add_nodes_from(pooled_steps)
    graph.add_edges_from(graph_edges)
    for node in nodes:
        graph.add_node(node)
        if node.source is not None:
            graph.add_edge(node.source, node)
        elif node in standalone_assets:
            for _, asset in standalone_assets[node]:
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
    standalone_by_model = {}
    for node, assets in standalone_assets.items():
        standalone_by_model.setdefault(id(node.model), []).append((node, assets))
    groups = []
    for planner, requests in simulation_requests.items():
        model = getattr(planner, "model", None)
        outputs = standalone_by_model.pop(id(model), []) if model is not None else []
        groups.append((planner, requests, outputs))
    groups.extend((None, {}, outputs) for outputs in standalone_by_model.values())

    # Count task-level uses while planning so execution can release shared
    # assets after their last standalone or simulation consumer.
    shared_assets = {asset_graph_key(asset): asset
                     for assets in standalone_assets.values() for _, asset in assets}
    canonical_by_key = {asset_graph_key(item): item for item in graph if isinstance(item, Asset)}
    tasks = []
    for planner, requests, outputs in groups:
        keys = {asset_graph_key(asset) for _, assets in outputs for _, asset in assets}
        task_roots = [getattr(request, "metric", request) for request in requests.values()]
        task_roots.extend(asset for _, assets in outputs for _, asset in assets)
        for item in task_roots:
            root = canonical_by_key.get(asset_graph_key(item))
            if root is not None:
                keys.update(asset_graph_key(parent) for parent in nx.ancestors(graph, root)
                            if isinstance(parent, Asset) and asset_graph_key(parent) in shared_assets)
        tasks.append(ExecutionTask(planner, requests, tuple(outputs), frozenset(keys)))
    consumer_counts = {key: sum(key in task.asset_keys for task in tasks) for key in shared_assets}
    return ExecutionPlan(dict(roots), nodes, simulation_requests, standalone_assets, graph, descriptions,
                         tuple(pooled_runs), tuple(tasks), shared_assets, consumer_counts)


def execute_plan(plan):
    """Execute a planned batch using one asset-resolution context."""
    values = {}
    opened_tables = []
    root_ids = {id(node) for node in plan.roots.values()}
    remaining_consumers = {id(node): 0 for node in plan.nodes}
    for node in plan.nodes:
        if node.source is not None:
            remaining_consumers[id(node.source)] += 1
    completed = set()

    def references_storage(value, storage):
        if isinstance(value, ResultTable):
            return value._storage is storage
        if isinstance(value, dict):
            return any(references_storage(item, storage) for item in value.values())
        if isinstance(value, (tuple, list)):
            return any(references_storage(item, storage) for item in value)
        return False

    def consume_ready_outputs():
        # Nodes are in dependency order. Reduce a derived result as soon as its
        # source is ready instead of retaining it behind unrelated tasks.
        for node in plan.nodes:
            key = id(node)
            if node.source is None or key in completed or id(node.source) not in values:
                continue
            source_key = id(node.source)
            source_value = values[source_key]
            values[key] = node.transform(source_value)
            completed.add(key)
            remaining_consumers[source_key] -= 1
            if remaining_consumers[source_key] == 0 and source_key not in root_ids:
                if isinstance(source_value, ResultTable):
                    # A returned view shares its owner's files. Keep those files
                    # until that view's last consumer or its caller closes it.
                    result_value = values[key]
                    shares_storage = references_storage(result_value, source_value._storage)
                    other_views = any(
                        other_key != source_key and references_storage(value, source_value._storage)
                        and (other_key in root_ids or remaining_consumers.get(other_key, 0))
                        for other_key, value in values.items()
                    )
                    if not shares_storage and not other_views and not isinstance(result_value, pl.LazyFrame):
                        source_value.close()
                values.pop(source_key)

    try:
        with asset_resolution_context() as resolver:
            shared_assets = plan.shared_assets
            remaining = dict(plan.consumer_counts)
            in_memory_assets = [asset for asset in shared_assets.values() if isinstance(asset, InMemoryAsset)]
            with resolver.pin_in_memory_assets(in_memory_assets):
                for task in plan.tasks:
                    planner, requests = task.planner, task.requests
                    for node, assets in task.outputs:
                        value = node.resolve(assets)
                        if isinstance(value, ResultTable):
                            opened_tables.append(value)
                        values[id(node)] = value
                        consume_ready_outputs()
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
                                # Retain the scan for a downstream asset that
                                # depends on this transient table.
                                resolver.in_memory_values[asset_graph_key(planned[name])] = value._scan()
                                resolver.in_memory_assets[asset_graph_key(planned[name])] = planned[name]
                                node = next((item for item in plan.nodes if str(id(item)) == name), None)
                                if node is not None:
                                    value = node.project(value)
                            values[int(name)] = value
                        consume_ready_outputs()
                    for key in task.asset_keys:
                        if key not in remaining:
                            continue
                        remaining[key] -= 1
                        if remaining[key] == 0:
                            asset = shared_assets[key]
                            if isinstance(asset, InMemoryAsset):
                                resolver.pinned_asset_keys.discard(key)
                                if getattr(asset, "is_execution_scoped_cost_asset", False):
                                    resolver._discard_execution_cost_asset(key)
                                else:
                                    resolver.release_in_memory_asset(asset)
            result = publish_artifacts({name: values[id(node)] for name, node in plan.roots.items()})
            returned_ids = set()

            def keep_returned_tables(value):
                if isinstance(value, ResultTable):
                    returned_ids.add(id(value._storage))
                elif isinstance(value, dict):
                    for item in value.values():
                        keep_returned_tables(item)
                elif isinstance(value, (tuple, list)):
                    for item in value:
                        keep_returned_tables(item)

            keep_returned_tables(result)
            for value in opened_tables:
                if id(value._storage) not in returned_ids:
                    value.close()
            return result
    except Exception:
        for value in opened_tables:
            value.close()
        raise


def _simulation_models(node):
    """Find models referenced directly or through an existing result asset."""
    if node.model is not None and node.kind not in {"transport_costs", "parameters"}:
        return [node.model]
    if node.kind != "asset":
        return []
    asset = node.options["asset"]
    graph = build_asset_graph(asset, include_node_data=False)
    models = []
    for dependency in graph:
        if not isinstance(dependency, (Metric, ScopedRunTable)):
            continue
        model = getattr(getattr(dependency, "results", None), "model", None)
        if model is not None and not any(model is item for item in models):
            models.append(model)
    return models


def _conservative_preview(outputs, reason):
    """Describe a safe full cohort when inputs cannot be resolved read-only."""
    nodes = []
    seen = set()

    def collect(node):
        if id(node) in seen:
            return
        if not isinstance(node, Output):
            raise TypeError("Batch values must be Mobility output declarations.")
        if node.source is not None:
            collect(node.source)
        seen.add(id(node))
        nodes.append(node)

    for node in outputs.values():
        collect(node)
    models = []
    for node in nodes:
        if node.model is not None:
            node._validate_model()
        for model in _simulation_models(node):
            if not any(model is item for item in models):
                models.append(model)
    lanes = []
    for model in models:
        last_step = model.parameters.run.n_steps
        required_steps = set()
        for node in nodes:
            if not any(model is item for item in _simulation_models(node)):
                continue
            selection = node.options.get("steps", "all")
            if selection == "all":
                required_steps.update(range(1, last_step + 1))
            elif selection == "last":
                required_steps.add(last_step)
            elif isinstance(selection, int):
                required_steps.add(selection)
            else:
                required_steps.update(selection)
        for replication in model.replications:
            lanes.append({
                "replication": replication,
                "seed": model.parameters.run.seed_for_replication(replication),
                "cohort": [{"scenario": item.name, "sensitivity_case": item.sensitivity_case_id}
                           for item in model.expanded_scenarios],
                "configured_steps": last_step,
                "required_steps": sorted(required_steps),
                "simulation_steps": last_step,
                "resume_step": None,
                "computations": ["Use complete cohort execution until the required input is resolved"],
            })
    return {
        "outputs": {name: {"type": node.kind, "cache": "unknown until input is resolved"}
                    for name, node in outputs.items()},
        "simulation_plans": [{"lanes": lanes, "fallback_reason": reason}] if lanes else [],
        "pooled_runs": [], "asset_count": None, "shared_work": [],
        "schedule": [], "fallback_reason": reason,
    }


class Batch:
    """Named outputs to inspect and compute together."""

    def __init__(self, /, **outputs):
        if not outputs:
            raise ValueError("A batch needs at least one output.")
        if any(not name for name in outputs):
            raise ValueError("Batch output names must be non-empty strings.")
        self.outputs = dict(outputs)

    def explain(self):
        # A failed preview must not leave a partially constructed cohort to
        # be reused later when its inputs can actually be resolved.
        coordinators = {}
        pending = list(self.outputs.values())
        seen = set()
        while pending:
            node = pending.pop()
            if not isinstance(node, Output):
                raise TypeError("Batch values must be Mobility output declarations.")
            if id(node) in seen:
                continue
            seen.add(id(node))
            if node.source is not None:
                pending.append(node.source)
            for model in _simulation_models(node):
                coordinator = getattr(model, "_coordinator", None)
                if coordinator is not None and id(coordinator) not in coordinators:
                    coordinators[id(coordinator)] = (
                        coordinator, dict(coordinator.pools), coordinator._run_contexts,
                    )
        try:
            with asset_planning_context():
                plan = build_execution_plan(self.outputs)
        except PreviewRequiresExecution as exc:
            for coordinator, pools, contexts in coordinators.values():
                coordinator.pools.clear()
                coordinator.pools.update(pools)
                coordinator._run_contexts = contexts
            return _conservative_preview(self.outputs, str(exc))
        labels = {id(node): name for name, node in plan.roots.items()}
        outputs = {}
        for name, node in plan.roots.items():
            detail = {"type": node.kind}
            if node.kind == "derived":
                detail["source"] = labels.get(id(node.source), "unreturned dependency")
                detail["when"] = "after the source becomes available"
            elif node.kind == "parameters":
                detail.update({"cache": "execution-scoped", "simulation_steps": 0})
            elif node.kind == "asset":
                asset = node.options["asset"]
                if is_file_asset(asset):
                    dependencies = build_asset_graph(asset, file_assets_only=True, include_node_data=False)
                    detail["cache"] = ("valid" if all(not item.is_update_needed() for item in dependencies)
                                       else "needs computation")
                else:
                    detail["cache"] = "execution-scoped"
            elif node.kind == "transport_costs":
                dependencies = {}
                for _, asset in plan.standalone_assets[node]:
                    graph = build_asset_graph(asset, file_assets_only=True, include_node_data=False)
                    dependencies.update({asset_graph_key(item): item for item in graph})
                detail.update({
                    "scenario": node.options["scenario"],
                    "step": node.options["steps"],
                    "cache": "execution-scoped",
                    "upstream_cache": (
                        "no file dependencies" if not dependencies else
                        "valid" if all(not item.is_update_needed() for item in dependencies.values())
                        else "needs computation"
                    ),
                    "simulation_steps": 0,
                })
            outputs[name] = detail
        for description in plan.descriptions.values():
            for name, metadata in description["outputs"].items():
                if name in outputs:
                    outputs[name].update(metadata)
        for name, node in plan.roots.items():
            if node.kind == "parameters":
                outputs[name].update({"type": "parameters", "cache": "not cached",
                                      "storage": "in memory", "recursive": node.options["recursive"]})
            elif node.kind == "transition_waterfall":
                outputs[name]["event_capture"] = {
                    "required": True, "enabled": node.model.parameters.outputs.cache_step_events,
                }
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
                "restore_steps": list(pool.restore_steps),
                "advance_steps": list(pool.advance_steps),
                "artifacts_by_step": pool.artifacts_by_step,
                "final_outputs": pool.requirements.final_outputs,
                "inner_flows": pool.requirements.mnl_flows,
                "diagnostics": pool.requirements.record_diagnostics,
                "traffic_steps": sorted(pool.requirements.traffic_steps),
            })
        descriptions = list(plan.descriptions.values())
        lanes = [lane for description in descriptions for lane in description["lanes"]]
        if any("Required" in description["simulation"] for description in descriptions):
            simulation = "Required; valid checkpoints may supply saved steps."
        else:
            simulation = "No simulation is required for these outputs."
        metadata = {}
        planners = {node.model._planner for node in plan.nodes
                    if node.model is not None and hasattr(node.model, "_planner")}
        if len(planners) == 1:
            planner = next(iter(planners))
            metadata = {
                "sensitivity_cases": [
                    {"id": "base", "parameter": None, "variation": None} if case is None else {
                        "id": case.case_id, "parameter": case.parameter_name,
                        "label": case.parameter_label, "variation": case.variation_value,
                        "variation_type": case.variation_type, "variation_label": case.variation_label,
                    } for case in planner.sensitivity_cases
                ],
                "replication_seeds": [
                    {"replication": replication, "seed": planner.parameters.run.seed_for_replication(replication)}
                    for replication in planner.replications
                ],
                "run_count": len(planner.expanded_scenarios) * len(planner.replications),
            }
        return {
            **metadata,
            "outputs": outputs,
            "lanes": lanes,
            "simulation": simulation,
            "simulation_plans": descriptions,
            "pooled_runs": pooled_runs,
            "asset_count": len(plan.graph),
            "shared_work": [
                {"asset": item.__class__.__name__, "consumers": plan.graph.out_degree(item)}
                for item in plan.graph
                if isinstance(item, Asset) and plan.graph.out_degree(item) > 1
            ],
            "schedule": [
                {"outputs": [labels.get(id(node), "unreturned dependency") for node, _ in task.outputs],
                 "simulation_outputs": [labels.get(int(name), "unreturned dependency")
                                        for name in task.requests]}
                for task in plan.tasks
            ],
        }

    def compute(self):
        plan = build_execution_plan(self.outputs)
        for node in plan.nodes:
            if (node.kind == "transition_waterfall" and
                    not node.model.parameters.outputs.cache_step_events):
                raise ValueError("Transition waterfalls require parameters.outputs.cache_step_events=True.")
        return execute_plan(plan)


def batch(**outputs):
    """Declare named outputs for one shared execution."""
    return Batch(**outputs)
