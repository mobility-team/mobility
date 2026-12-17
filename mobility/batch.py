"""Plan and compute named outputs together."""

from dataclasses import dataclass

import networkx as nx

import polars as pl

from mobility.outputs import Output
from mobility.runtime.assets.asset import Asset
from mobility.runtime.assets.external_file import ExternalFile, bound_sources
from mobility.runtime.assets.context import asset_binding_context
from mobility.runtime.assets.cache_policy import CachePolicy, tracks_routing_cost_lifetime
from mobility.runtime.assets.planning import PreviewRequiresExecution, asset_planning_context
from mobility.runtime.assets.owned_path import OwnedPath
from mobility.runtime.assets.graph import (
    asset_graph_key, build_asset_graph, build_asset_graph_from_roots, iter_asset_dependencies,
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
    cache_actions: tuple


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


def build_execution_plan(roots, *, include_descriptions=True):
    """Bind outputs and inspect the shared graph without computing assets."""
    nodes = []
    visited = set()

    def visit(node):
        if not isinstance(node, Output):
            raise TypeError("Batch values must be Mobility output declarations.")
        if id(node) in visited:
            return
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
        planner._validate_requests(requests)
    planned = [getattr(request, "metric", request)
               for requests in simulation_requests.values() for request in requests.values()]
    SimulationRunner.validate_dependencies(
        context.run for request in planned
        for context in (request.run_contexts if isinstance(request, ScopedRunTable)
                        else request.results.run_contexts)
    )
    graph_edges = []
    pooled_steps = []
    pooled_runs = []
    fallback_planners = set()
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
            fallback_planners.add(planner)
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

    if include_descriptions:
        for planner, requests in simulation_requests.items():
            description = planner._explain_requests(
                requests, pooled_plans=pooled_runs, validate_external=False,
            )
            for info in description["outputs"].values():
                if "shared_with" in info:
                    info["shared_with"] = [labels.get(name, name) for name in info["shared_with"]]
            description["outputs"] = {labels[name]: info for name, info in description["outputs"].items()}
            for lane in description["lanes"]:
                lane["step_outputs"] = {
                    step: [labels[name] for name in names]
                    for step, names in lane["step_outputs"].items()
                }
            if planner in fallback_planners:
                description["fallback_reason"] = (
                    "Some dependencies do not declare step requirements; "
                    "the affected cohort uses complete execution."
                )
                for lane in description["lanes"]:
                    lane["simulation_steps"] = lane["configured_steps"]
                    lane["computations"] = ["Use complete cohort execution because requirements are unknown"]
            descriptions[planner] = description

    unique_roots = {asset_graph_key(asset): asset for asset in graph_roots}
    graph = build_asset_graph_from_roots(list(unique_roots.values()), include_node_data=False)
    graph.add_nodes_from(pooled_steps)
    graph.add_edges_from(graph_edges)
    for node in nodes:
        graph.add_node(node)
        if node in standalone_assets:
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
        # Outputs consuming simulation tables must run after their planner.
        follows_simulation = any(
            isinstance(parent, (Metric, ScopedRunTable))
            for _, asset in assets for parent in nx.ancestors(graph, aliases.get(asset, asset))
        )
        model_key = id(None) if follows_simulation else id(node.model)
        standalone_by_model.setdefault(model_key, []).append((node, assets))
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
    # State handoffs and routing tables have finer-grained lifetimes inside
    # the simulation runner. Other temporary dependencies can use task counts.
    shared_assets.update({
        asset_graph_key(item): item for item in graph
        if isinstance(item, Asset)
        and getattr(item, "cache_policy", None) is not CachePolicy.PERSISTENT
        and not getattr(item, "is_execution_state", False)
        and not tracks_routing_cost_lifetime(item)
    })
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
    cache_actions = []
    stale_dependencies = {}
    for item in nx.topological_sort(graph) if include_descriptions else ():
        upstream_stale = any(stale_dependencies[parent] for parent in graph.predecessors(item))
        stale_dependencies[item] = upstream_stale
        if not isinstance(item, Asset):
            continue
        policy = getattr(item, "cache_policy", CachePolicy.TRANSIENT)
        if policy is CachePolicy.TRANSIENT:
            action = "use temporary value"
        else:
            stale = upstream_stale or item.is_update_needed()
            if not stale:
                action = "read persistent artifact"
            elif policy is CachePolicy.PERSISTENT:
                action = "build and save persistent artifact"
            else:
                action = "build temporary value"
            # A temporary handoff does not itself invalidate a durable output.
            if policy is CachePolicy.PERSISTENT:
                stale_dependencies[item] = stale
        cache_actions.append({
            "asset": item.__class__.__name__, "inputs_hash": item.inputs_hash,
            "policy": policy.value, "action": action,
        })
    return ExecutionPlan(dict(roots), nodes, simulation_requests, standalone_assets, graph, descriptions,
                         tuple(pooled_runs), tuple(tasks), shared_assets, consumer_counts, tuple(cache_actions))


def execute_plan(plan, resolver=None):
    """Execute a planned batch using one asset-resolution context."""
    values = {}
    opened_tables = []
    opened_paths = []

    def remember_owned_paths(value):
        if isinstance(value, OwnedPath):
            opened_paths.append(value)
        elif isinstance(value, dict):
            for item in value.values():
                remember_owned_paths(item)
        elif isinstance(value, (tuple, list)):
            for item in value:
                remember_owned_paths(item)

    try:
        with asset_resolution_context(resolver) as resolver:
            shared_assets = plan.shared_assets
            remaining = dict(plan.consumer_counts)
            requested_keys = {asset_graph_key(asset)
                              for assets in plan.standalone_assets.values() for _, asset in assets}
            in_memory_assets = [asset for key, asset in shared_assets.items()
                                if getattr(asset, "cache_policy", None) is not CachePolicy.PERSISTENT
                                and (remaining[key] > 1 or key in requested_keys)]
            with resolver.pin_in_memory_assets(in_memory_assets):
                for task in plan.tasks:
                    planner, requests = task.planner, task.requests
                    for node, assets in task.outputs:
                        value = node.resolve(assets)
                        if isinstance(value, pl.LazyFrame):
                            # A lazy scan can refer to execution-owned files.
                            # Materialize it into a result-owned table before
                            # the resolver releases those files.
                            table = ResultTable()
                            opened_tables.append(table)
                            table._append(value)
                            value = table
                        else:
                            value = resolver.own_returned_files(value)
                            remember_owned_paths(value)
                        if isinstance(value, ResultTable):
                            opened_tables.append(value)
                        values[id(node)] = value
                    if planner is not None:
                        planner._validate_requests(requests)
                        planned = {name: getattr(request, "metric", request) for name, request in requests.items()}
                        computed = SimulationRunner(
                            requests=list(planned.values()), resolver=resolver,
                            pooled_plans=plan.pooled_runs,
                        ).execute()
                        # Track every owned table before rendering:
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
                    for key in task.asset_keys:
                        if key not in remaining:
                            continue
                        remaining[key] -= 1
                        if remaining[key] == 0:
                            asset = shared_assets[key]
                            resolver.pinned_asset_keys.discard(key)
                            if tracks_routing_cost_lifetime(asset):
                                resolver._discard_execution_cost_asset(key)
                            elif getattr(asset, "cache_policy", None) is not CachePolicy.PERSISTENT:
                                resolver.discard_transient_asset(asset)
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
    except BaseException:
        for value in opened_tables:
            value.close()
        for value in opened_paths:
            value.close()
        raise


def _simulation_models(node):
    """Find models referenced directly or through an existing result asset."""
    if node.model is not None and node.kind not in {"transport_costs", "parameters", "survey_reference_population_coverage"}:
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
    metadata = {}
    if len(models) == 1:
        model = models[0]
        metadata = {
            "run_count": len(model.expanded_scenarios) * len(model.replications),
            "replication_seeds": [
                {"replication": replication, "seed": model.parameters.run.seed_for_replication(replication)}
                for replication in model.replications
            ],
        }
    return {
        **metadata,
        "outputs": {name: {"type": node.kind, "cache": "unknown until input is resolved"}
                    for name, node in outputs.items()},
        "lanes": lanes,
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
        self._source_versions = None

    def _coordinators(self):
        coordinators = {}
        for node in self.outputs.values():
            if not isinstance(node, Output):
                raise TypeError("Batch values must be Mobility output declarations.")
            for model in _simulation_models(node):
                coordinator = getattr(model, "_coordinator", None)
                if coordinator is not None:
                    coordinators[id(coordinator)] = coordinator
        return tuple(coordinators.values())

    @staticmethod
    def _coordinator_state(coordinators):
        return [(item, dict(item.pools), item._run_contexts, item._bound_input_identity,
                 getattr(item, "_bound_costs", None))
                for item in coordinators]

    @staticmethod
    def _restore_coordinators(states):
        for coordinator, pools, contexts, versions, costs in states:
            coordinator.pools.clear()
            coordinator.pools.update(pools)
            coordinator._run_contexts = contexts
            coordinator._bound_input_identity = versions
            coordinator._bound_costs = costs

    @staticmethod
    def _bind_sources(coordinators):
        versions = {}
        for coordinator in coordinators:
            for source in bound_sources(coordinator.bind_inputs()):
                versions[str(source.path)] = source.snapshot
        return versions

    def _describe_sources(self, versions):
        return [
            {"path": path, "version": version,
             **({"changed": self._source_versions.get(path) != version}
                if self._source_versions is not None else {})}
            for path, version in versions.items()
        ]

    def explain(self):
        # A failed preview must not leave a partially constructed cohort to
        # be reused later when its inputs can actually be resolved.
        coordinators = self._coordinators()
        states = self._coordinator_state(coordinators)
        source_versions = None
        preview_succeeded = False
        try:
            with asset_planning_context(), asset_binding_context():
                source_versions = self._bind_sources(coordinators)
                plan = build_execution_plan(self.outputs)
                source_versions.update({str(item.path): item.bind_for_execution().snapshot for item in plan.graph
                                        if isinstance(item, ExternalFile)})
                preview_succeeded = True
        except PreviewRequiresExecution as exc:
            # Existing pools can still identify local inputs even when a
            # different dependency needs execution before an exact plan.
            roots = [pool for _, pools, _, _, _ in states for pool in pools.values()
                     if isinstance(pool, Asset)]
            with asset_planning_context(), asset_binding_context():
                for coordinator in coordinators:
                    available = getattr(coordinator, "available_inputs", None)
                    if available is not None:
                        roots.extend(available())
                sources = [item.bind_for_execution() for item in bound_sources(roots)]
                versions = {str(item.path): item.snapshot for item in sources}
            preview = _conservative_preview(self.outputs, str(exc))
            preview["external_sources"] = self._describe_sources(versions)
            return preview
        finally:
            # A source-free preview can retain the ordinary lazy pools. A
            # source-bound preview must not commit a temporary rebind.
            replaced_existing_pool = any(
                pools and coordinator._bound_input_identity != versions
                for coordinator, pools, _, versions, _ in states
            )
            if not preview_succeeded or source_versions or replaced_existing_pool:
                self._restore_coordinators(states)
        labels = {id(node): name for name, node in plan.roots.items()}
        outputs = {}
        for name, node in plan.roots.items():
            detail = {"type": node.kind}
            if node.kind == "parameters":
                detail["simulation_steps"] = 0
            elif node.kind == "transport_costs":
                detail.update({
                    "scenario": node.options["scenario"],
                    "step": node.options["steps"],
                    "simulation_steps": 0,
                })
            outputs[name] = detail
        for description in plan.descriptions.values():
            for name, metadata in description["outputs"].items():
                if name in outputs:
                    outputs[name].update(metadata)
        for name, node in plan.roots.items():
            if node.kind == "parameters":
                outputs[name].update({"type": "parameters",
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
            "external_sources": self._describe_sources(source_versions),
            "asset_count": len(plan.graph),
            "cache_actions": list(plan.cache_actions),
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
        # Binding requests can resolve inputs, so it must share the same
        # execution context and cleanup as the actual calculations.
        coordinators = self._coordinators()
        states = self._coordinator_state(coordinators)
        try:
            with asset_resolution_context() as resolver, asset_binding_context():
                source_versions = self._bind_sources(coordinators)
                plan = build_execution_plan(self.outputs, include_descriptions=False)
                source_versions.update({str(item.path): item.bind_for_execution().snapshot for item in plan.graph
                                        if isinstance(item, ExternalFile)})
                for node in plan.nodes:
                    if (node.kind == "transition_waterfall" and
                            not node.model.parameters.outputs.cache_step_events):
                        raise ValueError("Transition waterfalls require parameters.outputs.cache_step_events=True.")
                result = execute_plan(plan, resolver=resolver)
        except BaseException:
            self._restore_coordinators(states)
            raise
        self._source_versions = source_versions
        return result


def batch(**outputs):
    """Declare named outputs for one shared execution."""
    return Batch(**outputs)
