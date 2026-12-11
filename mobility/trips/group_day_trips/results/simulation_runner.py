from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, replace

import polars as pl

from mobility.runtime.assets.file_asset import FileAsset
from mobility.runtime.assets.context import current_resolver
from mobility.runtime.assets.graph import asset_graph_key, build_asset_graph
from mobility.trips.group_day_trips.core.pooled_run_result import SimulationRequirements

from .assets.metric import Metric, MetricLaneResult
from .assets.scoped_tables import ScopedRunTable, release_scoped_run_tables
from .result_table import ResultTable


@dataclass(frozen=True)
class PooledRunPlan:
    """The step work and consumers for one pooled replication."""

    coordinator: object
    requests: tuple
    requirements: SimulationRequirements
    stop_step: int
    resume_step: int | None
    consumers_by_step: dict
    artifacts_by_step: dict
    restore_steps: tuple
    advance_steps: tuple



class SimulationRunner:
    """Resolve requested result assets together, advancing through iterations once."""

    def __init__(
        self,
        *,
        requests: Sequence[Metric | ScopedRunTable],
        resolver,
        pooled_plans=(),
    ) -> None:
        self.requests = self._unique_requests(requests)
        self.resolver = resolver
        self.pooled_plans = tuple(pooled_plans)

    @staticmethod
    def validate_external_inputs(runs) -> None:
        """Check every member of the cohort, even for filtered results."""
        resolver = current_resolver.get()
        checked = set()
        fingerprints = {} if resolver is None else resolver.external_file_fingerprints
        for run in runs:
            coordinator = getattr(run, "pooled_run", None)
            members = getattr(coordinator, "runs", {}).values() if coordinator else [run]
            for member in members:
                if id(member) in checked:
                    continue
                checked.add(id(member))
                if resolver is not None and id(member) in resolver.validated_run_ids:
                    continue
                validate = getattr(member, "_validate_external_inputs", None)
                if callable(validate):
                    if hasattr(member, "_timetable_hashes"):
                        validate(fingerprints=fingerprints)
                    else:
                        validate()
                    if resolver is not None:
                        resolver.validated_run_ids.add(id(member))

    @staticmethod
    def _unique_requests(
        requests: Sequence[Metric | ScopedRunTable],
    ) -> list[Metric | ScopedRunTable]:
        """Include declared metric inputs once, before the metrics that use them."""
        seen = set()
        ordered = []

        def add(request):
            key = asset_graph_key(request)
            if key in seen:
                return
            seen.add(key)
            if isinstance(request, Metric):
                for dependency in request.inputs["dependencies"]:
                    if isinstance(dependency, Metric):
                        add(dependency)
            ordered.append(request)

        for request in requests:
            add(request)
        return ordered

    @staticmethod
    def _requests_for_coordinator(requests, coordinator):
        """Select the simulation inputs owned by one pooled run."""
        return [request for request in requests if any(
            getattr(context.run, "pooled_run", None) is coordinator
            for context in (request.run_contexts if isinstance(request, ScopedRunTable)
                            else request.results.run_contexts)
        )]

    @staticmethod
    def _simulation_inputs(requests):
        """Find uncached, simulation-backed requests needed by these outputs."""
        inputs = {}
        for request in SimulationRunner._unique_requests(requests):
            if isinstance(request, Metric) and SimulationRunner._metric_is_cached(request):
                continue
            if SimulationRunner._uses_initial_state_only(request):
                continue
            if getattr(request, "simulation_demand", None) is not None:
                inputs[asset_graph_key(request)] = request
                continue
            if isinstance(request, ScopedRunTable) or request.compute_lane is not None:
                inputs[asset_graph_key(request)] = request
            elif isinstance(request, Metric):
                tables = SimulationRunner._capturable_tables(request)
                if tables is not None:
                    for table in tables:
                        if not SimulationRunner._uses_initial_state_only(table):
                            inputs[asset_graph_key(table)] = table
        return list(inputs.values())

    @staticmethod
    def _declared_result_inputs(metric: Metric) -> tuple[Metric | ScopedRunTable, ...] | None:
        """Find result inputs when the remaining dependencies are independent files."""
        inputs = []
        for asset in metric.inputs["dependencies"]:
            if isinstance(asset, Metric) or (
                isinstance(asset, ScopedRunTable) and asset.results in (None, metric.results)
            ):
                inputs.append(asset)
            elif not isinstance(asset, FileAsset) or any(
                isinstance(node, Metric) or not isinstance(node, FileAsset)
                for node in build_asset_graph(asset, include_node_data=False).nodes
            ):
                return None
        covered_outputs = {
            asset_graph_key(output)
            for item in inputs
            for output in item.planned_outputs
        }
        if any(asset_graph_key(output) not in covered_outputs for output in metric.planned_outputs):
            return None
        return tuple(inputs) if metric.inputs["dependencies"] else None

    @staticmethod
    def _capturable_tables(metric: Metric) -> tuple[ScopedRunTable, ...] | None:
        """Find declared tables when every other dependency is file-backed."""
        inputs = SimulationRunner._declared_result_inputs(metric)
        if inputs is None or any(isinstance(item, Metric) for item in inputs):
            return None
        return inputs

    @staticmethod
    def _metric_is_cached(metric: Metric) -> bool:
        """Check the metric and its file dependencies without rebuilding them."""
        graph = build_asset_graph(
            metric, include_root=True, file_assets_only=True, include_node_data=False,
        )
        return all(not asset.is_update_needed() for asset in graph.nodes)

    @staticmethod
    def _uses_initial_state_only(request) -> bool:
        """Whether a request is known to need no behavior simulation."""
        if isinstance(request, ScopedRunTable) and request.recorded_diagnostics is not None:
            return True
        if isinstance(request, Metric) and not request.requires_simulation:
            return True
        if isinstance(request, Metric) and request.compute_iteration is None:
            inputs = SimulationRunner._declared_result_inputs(request)
            return inputs is not None and all(
                isinstance(item, Metric) and SimulationRunner._metric_is_cached(item)
                or SimulationRunner._uses_initial_state_only(item)
                for item in inputs
            )
        return (
            isinstance(request, ScopedRunTable)
            and request.table_name in {"demand_groups", "opportunities"}
            and all(
                hasattr(getattr(context.run, "pooled_run", None), "_advance_pooled_run_step")
                for context in request.run_contexts
            )
        )

    @staticmethod
    def _final_requirements(requests, last_step: int) -> tuple[bool, bool]:
        """Find whether the requested results need final costs and inner flows."""
        required_requests = []
        remaining = list(requests)
        pending_keys = {asset_graph_key(request) for request in requests}
        seen = set()
        while remaining:
            request = remaining.pop()
            key = asset_graph_key(request)
            if key in seen:
                continue
            seen.add(key)
            if getattr(request, "simulation_demand", None) is not None:
                required_requests.append(request)
                continue
            inputs = (
                SimulationRunner._declared_result_inputs(request)
                if isinstance(request, Metric) and request.compute_iteration is None
                else None
            )
            if inputs is None:
                required_requests.append(request)
            else:
                for item in inputs:
                    if isinstance(item, Metric) and asset_graph_key(item) not in pending_keys:
                        if SimulationRunner._metric_is_cached(item):
                            continue
                    remaining.append(item)
        # Explicit demands avoid reinterpreting the implementation of migrated
        # outputs. Older requests keep the conservative compatibility rules.
        def needs_final(request):
            demand = getattr(request, "simulation_demand", None)
            if demand is not None:
                return demand.final_outputs
            return not (
                isinstance(request, ScopedRunTable)
                and (
                    request.table_name in {
                        "plans", "demand_groups", "opportunities", "iteration_metrics",
                        "mnl_od_mode_flows", "adaptive_search_diagnostics", "transitions",
                    }
                    or request.table_name in {"plan_steps", "costs"} and not request.uses_last_iteration
                )
                or isinstance(request, Metric)
                and request.compute_lane is not None
                and request.finish_lanes is not None
                and request.selected_iterations
                and (request.step_scoped or all(step < last_step for step in request.selected_iterations))
            )

        def needs_flows(request):
            demand = getattr(request, "simulation_demand", None)
            if demand is not None:
                return demand.mnl_flows
            return not (
                isinstance(request, ScopedRunTable)
                and request.table_name in {
                    "plans", "plan_steps", "costs", "demand_groups", "opportunities", "iteration_metrics",
                    "transitions", "adaptive_search_diagnostics", "mnl_od_mode_flows",
                }
                or isinstance(request, Metric)
                and request.compute_lane is not None
                and request.finish_lanes is not None
            ) or any(
                getattr(output, "table_name", None) == "mnl_od_mode_flows"
                for output in request.planned_outputs
            )

        needs_final_outputs = not requests or any(needs_final(request) for request in required_requests)
        needs_mnl_flows = not requests or any(needs_flows(request) for request in required_requests)
        return needs_final_outputs, needs_mnl_flows

    def _simulation_requirements(self, coordinator, *, required_iterations=None,
                                 needs_mnl_flows_override=None, requests=None) -> SimulationRequirements:
        """Describe the steps and final calculations needed by these results."""
        last_step = coordinator.parameters.run.n_steps
        requests = self.requests if requests is None else requests
        needs_final_outputs, needs_mnl_flows = self._final_requirements(requests, last_step)
        if needs_mnl_flows_override is not None:
            needs_mnl_flows = needs_mnl_flows_override
        track_flow_change = coordinator.parameters.outputs.checkpoint_each_step or not requests or any(
            isinstance(output, ScopedRunTable)
            and output.table_name == "adaptive_search_diagnostics"
            and (output.columns is None or any(column in output.columns for column in (
                "flow_change_index", "flow_change_by_mode", "flow_change_by_activity",
            )))
            for request in requests for output in (request, *request.planned_outputs)
        )
        return SimulationRequirements(
            steps=None if required_iterations is None else frozenset(required_iterations),
            final_outputs=needs_final_outputs, mnl_flows=needs_mnl_flows, flow_change=track_flow_change,
            record_diagnostics=any(
                isinstance(request, ScopedRunTable) and request.table_name == "iteration_metrics"
                for request in requests
            ),
            traffic_steps=frozenset(
                step for request in requests for step in getattr(request, "traffic_graph_steps", ())
            ),
        )

    def plan_pooled_run(self, coordinator, requests):
        """Combine consumer requirements for one cohort without advancing it."""
        requests = tuple(requests)
        consumers = {}
        for request in requests:
            demand = getattr(request, "simulation_demand", None)
            steps = demand.steps if demand is not None else request.selected_iterations
            for step in steps:
                consumers.setdefault(step, []).append(request)
        requirements = self._simulation_requirements(
            coordinator, required_iterations=set(consumers), requests=requests,
        )
        last_step = coordinator.parameters.run.n_steps
        if (consumers and not requirements.final_outputs and not requirements.mnl_flows
                and not getattr(coordinator.parameters.outputs, "cache_step_events", False)):
            last_step = min(last_step, max(consumers))
        find_checkpoint = getattr(coordinator, "_find_checkpoint_resume", None)
        resume_step = None
        if callable(find_checkpoint):
            resume_step = min(last_step, find_checkpoint(
                needs_mnl_flows=requirements.mnl_flows,
                record_diagnostics=(requirements.record_diagnostics
                                    or getattr(coordinator.parameters.outputs, "record_step_metrics", False)),
            ))
        artifacts = {}
        for step, items in consumers.items():
            names = set()
            for request in items:
                demand = getattr(request, "simulation_demand", None)
                if demand is not None:
                    names.update(demand.artifacts)
                else:
                    names.update(getattr(output, "table_name", output.__class__.__name__)
                                 for output in (request, *request.planned_outputs))
            artifacts[step] = tuple(sorted(names))
        checkpoint = resume_step or 0
        return PooledRunPlan(
            coordinator=coordinator, requests=requests, requirements=requirements,
            stop_step=last_step, resume_step=resume_step,
            consumers_by_step={step: tuple(items) for step, items in consumers.items()},
            artifacts_by_step=artifacts,
            restore_steps=tuple(step for step in sorted(consumers) if step <= checkpoint),
            advance_steps=tuple(range(checkpoint + 1, last_step + 1)),
        )

    def execute_final_state(self, run):
        """Run the complete cohort while retaining the requested final state."""
        coordinator = run.pooled_run
        self.validate_external_inputs([run])
        self.resolver.shared_asset_keys.discard(asset_graph_key(coordinator))
        self.resolver.release_in_memory_asset(coordinator)
        requirements = self._simulation_requirements(coordinator, required_iterations=set(),
                                                      needs_mnl_flows_override=False)
        result = coordinator._get(requirements=requirements)
        self.resolver.shared_asset_keys.discard(asset_graph_key(coordinator))
        self.resolver.release_in_memory_asset(coordinator)
        return result.final_states_by_run_key[run.pooled_run_key]

    def execute(self) -> dict[tuple, pl.DataFrame | pl.LazyFrame | ResultTable]:
        """Cache-check result assets, run shared iteration work, and return values."""
        self.validate_external_inputs(
            context.run for request in self.requests
            if not (isinstance(request, Metric) and any(
                isinstance(dependency, Metric) for dependency in request.inputs["dependencies"]
            ))
            for context in (request.run_contexts if isinstance(request, ScopedRunTable) else request.results.run_contexts)
        )
        for request in self.requests:
            validate = getattr(request, "validate_resume_history", None)
            if callable(validate):
                validate()
        values_by_request: dict[tuple, pl.DataFrame | pl.LazyFrame | ResultTable] = {}
        pending = []

        # Check persistent metrics before loading iteration state. Raw tables
        # are always materialized because they are transient result assets.
        for request in self.requests:
            metric_dependencies = (
                isinstance(request, Metric)
                and any(isinstance(asset, Metric) for asset in request.inputs["dependencies"])
            )
            if metric_dependencies:
                # Preparing this graph now could execute a requested upstream
                # metric before its other consumers have joined the batch.
                # A completely valid graph can still be returned immediately.
                if self._metric_is_cached(request):
                    values_by_request[asset_graph_key(request)] = self.resolver.get(request)
                else:
                    pending.append(request)
                continue
            self.resolver.prepare_upstream_assets(request)
            if isinstance(request, Metric) and not request.is_update_needed():
                request_key = asset_graph_key(request)
                values_by_request[request_key] = self.resolver.get(request)
            else:
                pending.append(request)

        # A declared file-only metric has no simulation consumer. Resolve it
        # separately so it does not force other requests onto a fallback path.
        remaining = []
        for request in pending:
            if (isinstance(request, Metric) and request.compute_iteration is None
                    and (not request.requires_simulation or self._capturable_tables(request) == ())):
                values_by_request[asset_graph_key(request)] = self.resolver.get(request)
            else:
                remaining.append(request)
        pending = remaining
        if not pending:
            return values_by_request

        # Cached outputs have no remaining consumers in this execution. They
        # must not cause final costs or diagnostics to be built for other work.
        self.requests = pending

        # Capture declared tables when all other dependencies are independent
        # file assets. Other dependencies keep the conservative path.
        fallback_metrics = [
            request for request in pending
            if isinstance(request, Metric) and request.compute_iteration is None
        ]
        table_dependencies = {}
        for metric in fallback_metrics:
            dependencies = self._declared_result_inputs(metric)
            tables = (
                [item for item in dependencies if isinstance(item, ScopedRunTable)]
                if dependencies is not None else []
            )
            if tables:
                for asset in tables:
                    table_dependencies.setdefault(asset_graph_key(asset), asset)

        planned_outputs = [
            output
            for request in pending
            for output in request.planned_outputs
        ]
        self.resolver.retain_assets_shared_by_roots(planned_outputs)

        iteration_requests = [
            request
            for request in pending
            if request.compute_iteration is not None
        ]
        selected_iterations = sorted(
            {
                iteration
                for request in iteration_requests
                for iteration in request.selected_iterations
            }
        )
        metric_values: dict[tuple, list[pl.DataFrame]] = defaultdict(list)
        lane_values: dict[tuple, dict[int, list]] = defaultdict(lambda: defaultdict(list))
        table_values: dict[tuple, ResultTable] = {}
        dependency_values: dict[tuple, ResultTable] = {}
        installed_dependencies = set()
        live_consumed = set()
        scoped_tables = [
            request
            for request in pending
            if isinstance(request, ScopedRunTable)
        ]
        completed = False

        try:
            pre_simulation_tables = {
                asset_graph_key(request): request
                for request in [*scoped_tables, *table_dependencies.values()]
                if self._uses_initial_state_only(request)
            }
            direct_table_keys = {asset_graph_key(request) for request in scoped_tables}
            for key, request in pre_simulation_tables.items():
                table = ResultTable()
                if key in direct_table_keys:
                    table_values[key] = table
                    live_consumed.add(key)
                else:
                    dependency_values[key] = table
                for iteration in request.selected_iterations:
                    table._append(request.compute_iteration(iteration))
                if key in table_dependencies:
                    self.resolver.in_memory_values[key] = table._scan()
                    self.resolver.in_memory_assets[key] = request
                    installed_dependencies.add(key)
                    table_dependencies.pop(key)
            # Reduce each supported metric to per-seed totals while the lane
            # is live; raw tables write their selected rows at the same time.
            # Unknown dependencies are resolved separately and do not prevent
            # the supported requests from sharing their cohort execution.
            live_requests = [
                request for request in pending
                if asset_graph_key(request) not in live_consumed and (
                    (isinstance(request, ScopedRunTable)
                     and request.table_name in {
                         "plans", "plan_steps", "costs", "demand_groups", "opportunities", "iteration_metrics", "transitions",
                         "adaptive_search_diagnostics", "mnl_od_mode_flows",
                     })
                    or (isinstance(request, Metric)
                        and request.compute_lane is not None
                        and request.finish_lanes is not None)
                )
            ]
            simulation_inputs = self._simulation_inputs(pending)
            # Comparisons must distinguish an empty group from an unavailable
            # step. Record completion from the cohort callback, not table rows.
            strict_inputs = {
                asset_graph_key(item)
                for request in pending if getattr(request, "require_completed_steps", False)
                for item in self._simulation_inputs([request])
            }
            if simulation_inputs:
                contexts = [
                    context
                    for request in simulation_inputs
                    for context in (request.run_contexts if isinstance(request, ScopedRunTable) else request.results.run_contexts)
                ]
                coordinators = []
                for context in contexts:
                    coordinator = getattr(context.run, "pooled_run", None)
                    if not any(coordinator is item for item in coordinators):
                        coordinators.append(coordinator)
                if coordinators and all(
                    coordinator is not None
                    and hasattr(coordinator, "_advance_pooled_run_step")
                    and all(
                        1 <= iteration <= coordinator.parameters.run.n_steps
                        for request in self._requests_for_coordinator(simulation_inputs, coordinator)
                        for iteration in request.selected_iterations
                    )
                    for coordinator in coordinators
                ):
                    for coordinator in coordinators:
                        # A previous request in the same resolver must not
                        # turn this request into a read of discarded history.
                        self.resolver.shared_asset_keys.discard(asset_graph_key(coordinator))
                        self.resolver.release_in_memory_asset(coordinator)
                        completed_steps = set()
                        def consume_lane_step(iteration, step_result):
                            completed_steps.add(iteration)
                            previous_coordinator = getattr(self.resolver, "result_coordinator", None)
                            previous_tables = getattr(self.resolver, "lane_scoped_tables", None)
                            self.resolver.result_coordinator = coordinator
                            self.resolver.lane_scoped_tables = []
                            try:
                                for request in live_requests:
                                    request_contexts = (
                                        request.run_contexts if isinstance(request, ScopedRunTable)
                                        else request.results.run_contexts
                                    )
                                    if not any(context.run.pooled_run is coordinator for context in request_contexts):
                                        continue
                                    if iteration not in request.selected_iterations:
                                        continue
                                    request_key = asset_graph_key(request)
                                    if isinstance(request, ScopedRunTable):
                                        value = request.compute_iteration(
                                            iteration, coordinator=coordinator
                                        )
                                        if request_key not in table_values:
                                            table_values[request_key] = ResultTable()
                                        table_values[request_key]._append(value)
                                    else:
                                        value = request.compute_lane(iteration)
                                        if not isinstance(value, MetricLaneResult):
                                            raise TypeError("A replication result must contain metric partials.")
                                        lane_values[request_key][iteration].append(value)
                                for key, dependency in table_dependencies.items():
                                    if not any(context.run.pooled_run is coordinator for context in dependency.run_contexts):
                                        continue
                                    if iteration in dependency.selected_iterations:
                                        # A requested table with the same identity already
                                        # owns this fragment for the caller.
                                        if key in table_values:
                                            continue
                                        if key not in dependency_values:
                                            dependency_values[key] = ResultTable()
                                        dependency_values[key]._append(
                                            dependency.compute_iteration(iteration, coordinator=coordinator)
                                        )
                            finally:
                                used_tables = self.resolver.lane_scoped_tables
                                self.resolver.result_coordinator = previous_coordinator
                                self.resolver.lane_scoped_tables = previous_tables
                                release_scoped_run_tables(iteration, [*scoped_tables, *used_tables])

                        coordinator_requests = self._requests_for_coordinator(
                            simulation_inputs, coordinator,
                        )
                        request_keys = {asset_graph_key(request) for request in coordinator_requests}
                        pool_plan = next((item for item in self.pooled_plans
                                          if item.coordinator is coordinator
                                          and {asset_graph_key(request) for request in item.requests} == request_keys), None)
                        if pool_plan is None:
                            # Cache state may have changed since the batch was planned.
                            pool_plan = self.plan_pooled_run(coordinator, coordinator_requests)
                        requirements = replace(pool_plan.requirements, resume_step=pool_plan.resume_step)
                        coordinator._get(step_consumer=consume_lane_step, requirements=requirements)
                        strict_steps = {
                            iteration for request in coordinator_requests
                            if asset_graph_key(request) in strict_inputs
                            for iteration in request.selected_iterations
                        }
                        missing_steps = sorted(strict_steps - completed_steps)
                        if missing_steps:
                            raise ValueError(f"A comparison run did not complete required steps {missing_steps}.")
                        self.resolver.shared_asset_keys.discard(asset_graph_key(coordinator))
                        self.resolver.release_in_memory_asset(coordinator)
                    for request in live_requests:
                        if isinstance(request, Metric):
                            request_key = asset_graph_key(request)
                            metric_values[request_key].extend(
                                request.finish_lanes(lane_values[request_key][iteration])
                                for iteration in request.selected_iterations
                            )
                    live_consumed.update(asset_graph_key(request) for request in live_requests)
                    if table_dependencies.keys() - (dependency_values.keys() | table_values.keys()):
                        raise RuntimeError("The simulation runner produced no rows for a metric dependency.")
                elif strict_inputs and any(coordinator is not None for coordinator in coordinators):
                    raise RuntimeError(
                        "Cannot verify completed steps for this comparison: "
                        "a simulation cohort does not support step callbacks."
                    )

            for iteration in selected_iterations:
                try:
                    for request in iteration_requests:
                        if iteration not in request.selected_iterations:
                            continue

                        request_key = asset_graph_key(request)
                        if request_key in live_consumed:
                            continue
                        value = request.compute_iteration(iteration)
                        if isinstance(request, ScopedRunTable):
                            if request_key not in table_values:
                                table_values[request_key] = ResultTable()
                            table_values[request_key]._append(value)
                            continue

                        if isinstance(value, pl.LazyFrame):
                            value = value.collect(engine="streaming")
                        if not isinstance(value, pl.DataFrame):
                            raise TypeError(
                                "A result iteration must return a Polars "
                                "DataFrame or LazyFrame."
                            )
                        metric_values[request_key].append(value)
                finally:
                    # All metric and table consumers have used this iteration.
                    release_scoped_run_tables(iteration, scoped_tables)

            for key in table_dependencies.keys() & (dependency_values.keys() | table_values.keys()):
                table = table_values[key] if key in table_values else dependency_values[key]
                self.resolver.in_memory_values[key] = table._scan()
                self.resolver.in_memory_assets[key] = table_dependencies[key]
                installed_dependencies.add(key)

            for request in iteration_requests:
                request_key = asset_graph_key(request)
                if isinstance(request, ScopedRunTable):
                    if request_key not in table_values:
                        raise RuntimeError(
                            "The simulation runner produced no values for "
                            f"{request.__class__.__name__}."
                        )
                    values_by_request[request_key] = table_values[request_key]
                    continue

                values = metric_values[request_key]
                if not values:
                    raise RuntimeError(
                        "The simulation runner produced no values for "
                        f"{request.__class__.__name__}."
                    )
                request.set_precomputed_value(
                    values[0]
                    if len(values) == 1
                    else pl.concat(values, how="diagonal_relaxed")
                )

                values_by_request[request_key] = self.resolver.get(request)

            # Derived metrics can depend on the iteration metrics above. Write
            # those first so resolving a derived metric does not rerun them.
            for key, request in pre_simulation_tables.items():
                if key in installed_dependencies:
                    table = table_values[key] if key in table_values else dependency_values[key]
                    self.resolver.in_memory_values[key] = table._scan()
                    self.resolver.in_memory_assets[key] = request
            for metric in fallback_metrics:
                try:
                    values_by_request[asset_graph_key(metric)] = self.resolver.get(metric)
                finally:
                    metric.clear_precomputed_value()

            completed = True
            return values_by_request
        finally:
            for key in installed_dependencies:
                self.resolver.in_memory_values.pop(key, None)
                self.resolver.in_memory_assets.pop(key, None)
            for table in dependency_values.values():
                table.close()
            if not completed:
                for table in table_values.values():
                    table.close()
            for request in iteration_requests:
                if isinstance(request, Metric):
                    request.clear_precomputed_value()
