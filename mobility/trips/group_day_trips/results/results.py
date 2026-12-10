from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

import pandas as pd

from mobility.runtime.assets.graph import asset_graph_key, build_asset_graph
from mobility.runtime.assets.resolver import (
    asset_resolution_context,
)
from mobility.runtime.scenarios import Scenario
from mobility.runtime.temporary import managed_temporary_disk_usage, temporary_disk_limit
from mobility.trips.group_day_trips.core.pooled_run_result import current_pooled_run_result

from .artifacts import publish_artifacts
from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable
from .rendered_request import RenderedRequest
from .result_table import ResultTable
from .selection import last_iteration_for_run, validate_iterations
from .simulation_runner import SimulationRunner
from .metrics import GroupDayTripsResultMetrics
from .tables import GroupDayTripsResultTables

IterationSelector = str | int | list[int] | range


@dataclass(frozen=True)
class ResultRun:
    """One expanded scenario in a day type and replication."""

    run: object
    scenario_context: Scenario
    day_type: str
    replication: int

    @property
    def scenario(self) -> str:
        return self.scenario_context.name

    @property
    def sensitivity_case_id(self) -> str:
        return self.scenario_context.sensitivity_case_id


class GroupDayTripsResultPlanner:
    """Internal planning scope for a fixed set of simulation members."""

    def __init__(
        self,
        *,
        run: Callable,
        day_type: str,
        n_replications: int,
        expanded_scenarios: tuple[Scenario, ...] | list[Scenario],
        replication: int | None = None,
        replications: list[int] | range | None = None,
    ) -> None:
        """Store the selected result scope and expose analysis namespaces."""
        if replication is not None and replications is not None:
            raise ValueError("Use either `replication` or `replications`, not both.")

        self._coordinator = None
        self._run = run
        self.day_type = str(day_type)
        self.expanded_scenarios = tuple(expanded_scenarios)
        if not self.expanded_scenarios:
            raise ValueError("The model needs at least one expanded scenario.")
        self.scenario_definitions = {item.name: item for item in self.expanded_scenarios}
        self.scenarios = list(self.scenario_definitions)
        cases = {item.sensitivity_case_id: item.sensitivity_case for item in self.expanded_scenarios}
        self.sensitivity_cases = list(cases.values())
        self.n_replications = int(n_replications)
        self.replications = self._validate_replications(
            replication=replication,
            replications=replications,
        )
        self._run_contexts: list[ResultRun] | None = None

        self._table_builder = GroupDayTripsResultTables(self)
        self._metric_builder = GroupDayTripsResultMetrics(self)

    def _execute_requests(self, requests: dict[str, Metric | ScopedRunTable | RenderedRequest], *, publish=True) -> dict[str, Any]:
        """Resolve named metrics, tables and plots together."""
        if not requests:
            return {}

        self._validate_requests(requests)
        planned = {name: request.metric if isinstance(request, RenderedRequest) else request
                   for name, request in requests.items()}

        # A result batch owns its transient execution; it must not release
        # unrelated values held by a surrounding asset-resolution context.
        with asset_resolution_context() as resolver:
            try:
                values_by_request = SimulationRunner(
                    requests=list(planned.values()),
                    resolver=resolver,
                ).execute()
            finally:
                resolver.release_transient_values()

        try:
            rendered = {
                name: (request.render(values_by_request[asset_graph_key(planned[name])])
                       if isinstance(request, RenderedRequest)
                       else values_by_request[asset_graph_key(planned[name])])
                for name, request in requests.items()
            }
            return publish_artifacts(rendered) if publish else rendered
        except Exception:
            for value in values_by_request.values():
                if isinstance(value, ResultTable):
                    value.close()
            raise

    def _validate_requests(self, requests: dict[str, Metric | ScopedRunTable | RenderedRequest]) -> None:
        """Check that all named requests belong to this result scope."""
        for name, request in requests.items():
            if not isinstance(request, (Metric, ScopedRunTable, RenderedRequest)):
                raise TypeError(
                    f"Request {name!r} should be a metric, table or plot request, "
                    f"received {request.__class__.__name__}."
                )
            if request.results is not self:
                raise ValueError(
                    f"Request {name!r} belongs to a different "
                    "configured model."
                )

    def explain(self, /, **requests: Metric | ScopedRunTable | RenderedRequest) -> dict[str, Any]:
        """Describe requested work and check existing files without running it."""
        return self._explain_requests(requests)

    def _explain_requests(self, requests: dict[str, Metric | ScopedRunTable | RenderedRequest]) -> dict[str, Any]:
        """Describe the named requests in this scope."""
        self._validate_requests(requests)
        rendered_types = {name: request.result_type for name, request in requests.items()
                          if isinstance(request, RenderedRequest)}
        rendered_metadata = {name: request.explain_metadata for name, request in requests.items()
                             if isinstance(request, RenderedRequest)}
        requests = {name: request.metric if isinstance(request, RenderedRequest) else request
                    for name, request in requests.items()}
        contexts = []
        seen_contexts = set()
        for request in SimulationRunner._unique_requests(list(requests.values())):
            if isinstance(request, Metric) and any(
                isinstance(dependency, Metric) for dependency in request.inputs["dependencies"]
            ):
                continue
            owner = request.results
            request_contexts = request.run_contexts if isinstance(request, ScopedRunTable) else owner.run_contexts
            for context in request_contexts:
                if id(context.run) not in seen_contexts:
                    contexts.append((context, owner))
                    seen_contexts.add(id(context.run))
        SimulationRunner.validate_external_inputs(context.run for context, _ in contexts)
        lanes = {}
        lane_coordinators = {}
        for context, owner in contexts:
            coordinator = getattr(context.run, "pooled_run", None)
            runs = getattr(coordinator, "runs", {}).values() if coordinator else [context.run]
            members = [
                {"scenario": getattr(run, "scenario", context.scenario),
                 "sensitivity_case": getattr(run, "sensitivity_case_id", context.sensitivity_case_id)}
                for run in runs
            ]
            if not members:
                members = [{"scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id}]
            lane_key = (id(coordinator) if coordinator is not None else id(owner), context.replication)
            lane = lanes.setdefault(lane_key, {
                "replication": context.replication,
                "seed": getattr(context.run.parameters.run, "seed", None),
                "cohort": members,
                "configured_steps": int(context.run.parameters.run.n_steps),
            })
            lane_coordinators[lane_key] = coordinator
            for member in members:
                if member not in lane["cohort"]:
                    lane["cohort"].append(member)

        def metric_keys(request):
            if not isinstance(request, Metric):
                return set()
            keys = {asset_graph_key(request)}
            for dependency in request.inputs["dependencies"]:
                if isinstance(dependency, Metric):
                    keys.update(metric_keys(dependency))
            return keys

        outputs = {}
        for name, request in requests.items():
            is_metric = isinstance(request, Metric)
            # Match the resolver's dependency check, but never rebuild a file.
            graph = build_asset_graph(
                request, include_root=is_metric, file_assets_only=True,
                include_node_data=False,
            )
            cached = is_metric and all(not asset.is_update_needed() for asset in graph.nodes)
            outputs[name] = {
                "type": rendered_types.get(name, "metric" if is_metric else "table"),
                "name": request.inputs["name"] if is_metric else request.table_name,
                "steps": list(request.selected_iterations),
                "columns": None if is_metric or request.columns is None else list(request.columns),
                "query": request.inputs.get("query") if is_metric else None,
                "cache": ("valid" if cached else "needs computation") if is_metric else "transient",
                "inputs": sorted({
                    getattr(asset, "table_name", asset.__class__.__name__)
                    for asset in request.planned_outputs
                }),
                "storage": "metric cache" if is_metric else "temporary files owned by the result",
            }
            outputs[name].update(rendered_metadata.get(name, {}))
            if rendered_types.get(name) == "plot":
                outputs[name]["rendering"] = "after metric resolution"
            if is_metric:
                outputs[name]["shared_with"] = [
                    other_name for other_name, other in requests.items()
                    if other_name != name and isinstance(other, Metric)
                    and bool(metric_keys(other) & metric_keys(request))
                ]
        needs_run = any(item["cache"] != "valid" for item in outputs.values())
        needs_simulation = any(
            outputs[name]["cache"] != "valid"
            and not SimulationRunner._uses_initial_state_only(request)
            for name, request in requests.items()
        )
        scheduled_by_output = {
            name: SimulationRunner._simulation_inputs([request])
            if outputs[name]["cache"] != "valid" else []
            for name, request in requests.items()
        }
        for lane_key, lane in lanes.items():
            coordinator = lane_coordinators[lane_key]
            lane_outputs = {
                name: SimulationRunner._requests_for_coordinator(inputs, coordinator)
                for name, inputs in scheduled_by_output.items()
            }
            lane_requests = SimulationRunner._unique_requests(
                [request for inputs in lane_outputs.values() for request in inputs]
            )
            lane_needs_simulation = bool(lane_requests)
            pool_plan = None
            if lane_needs_simulation and hasattr(coordinator, "_advance_pooled_run_step"):
                pool_plan = SimulationRunner(requests=lane_requests, resolver=None).plan_pooled_run(
                    coordinator, lane_requests,
                )
                final_costs = pool_plan.requirements.final_outputs
                inner_flows = pool_plan.requirements.mnl_flows
            else:
                final_costs, inner_flows = (
                    SimulationRunner._final_requirements(lane_requests, lane["configured_steps"])
                    if lane_needs_simulation else (False, False)
                )
            lane["final_costs"] = "planned" if final_costs else "not needed"
            lane["inner_flow_diagnostics"] = "planned" if inner_flows else "not needed"
            lane["computations"] = (
                [
                    "Prepare inputs and initial cohort state",
                    "Advance the cohort through configured steps, using valid checkpoints when available",
                ]
                if lane_needs_simulation else []
            )
            lane["step_outputs"] = {
                step: [
                    name for name, inputs in lane_outputs.items()
                    if any(step in request.selected_iterations for request in inputs)
                ]
                for step in sorted({
                    step for inputs in lane_outputs.values()
                    for request in inputs for step in request.selected_iterations
                })
            }
            output_parameters = getattr(getattr(coordinator, "parameters", None), "outputs", None)
            full_events = getattr(output_parameters, "cache_step_events", False)
            requested_steps = list(lane["step_outputs"])
            stop_step = (max(requested_steps) if requested_steps and not final_costs and not inner_flows
                         and not full_events else lane["configured_steps"])
            lane["simulation_steps"] = stop_step if lane_needs_simulation else 0
            if pool_plan is not None:
                lane["simulation_steps"] = pool_plan.stop_step
                lane["resume_step"] = pool_plan.resume_step
                lane["required_steps"] = sorted(pool_plan.consumers_by_step)
                stop_step = pool_plan.stop_step
            lane["record_step_metrics"] = bool(
                getattr(output_parameters, "record_step_metrics", False)
                or any(isinstance(request, ScopedRunTable) and request.table_name == "iteration_metrics"
                       for request in lane_requests)
            )
            if lane_needs_simulation:
                lane["computations"][1] = f"Advance the cohort through step {stop_step}, using valid checkpoints when available"
        return {
            "day_type": self.day_type,
            "lanes": list(lanes.values()),
            "outputs": outputs,
            "simulation": (
                "Required; valid checkpoints may supply saved steps. "
                "Each selected replication includes its complete scenario cohort."
                if needs_simulation else (
                    "No simulation is required; requested inputs are available without advancing the cohort."
                    if needs_run else "No simulation is required for these cached outputs."
                )
            ),
            "temporary_storage": {
                "managed_bytes": managed_temporary_disk_usage(),
                "limit_bytes": temporary_disk_limit(),
                "note": (
                    "Result sizes are not estimated. Polars spill and some external-tool files "
                    "are not tracked. Existing path-cost caches are outside the temporary limit. "
                    "Path-cost and shared congestion outputs are checked after R finishes writing; "
                    "map frames are checked after rendering."
                ),
            },
        }

    @property
    def run_contexts(self) -> list[ResultRun]:
        """Return the concrete runs included in this result set."""
        if self._coordinator is not None:
            return self._coordinator.run_contexts
        if self._run_contexts is None:
            self._run_contexts = [
                ResultRun(
                    run=self._run(
                        self.day_type, scenario=variant, replication=replication,
                    ),
                    scenario_context=variant,
                    day_type=self.day_type,
                    replication=replication,
                )
                for variant in self.expanded_scenarios
                for replication in self.replications
            ]
        return list(self._run_contexts)

    @property
    def first_run(self):
        """Return the first concrete run in the result set."""
        return self.run_contexts[0].run

    def uses_last_iteration(self, iterations: IterationSelector = "last") -> bool:
        """Return whether a result query uses normal final run outputs."""
        parsed_iterations = self._validate_iterations(iterations)
        return parsed_iterations == "last"

    def selected_iterations(self, iterations: IterationSelector = "last") -> list[int]:
        """Return concrete iteration numbers for one result query."""
        parsed_iterations = self._validate_iterations(iterations)
        if parsed_iterations == "last":
            return [self.last_iteration]
        if parsed_iterations == "all":
            return list(range(1, self.last_iteration + 1))
        return list(parsed_iterations)

    @property
    def last_iteration(self) -> int:
        """Return the configured maximum outer iteration count without running the model."""
        try:
            return max(
                int(run_context.run.parameters.run.n_steps)
                for run_context in self.run_contexts
            )
        except AttributeError as exc:
            raise TypeError(
                "Iteration-scoped results need runs with parameters.run.n_steps."
            ) from exc

    _last_iteration_for_run = staticmethod(last_iteration_for_run)

    def has_multiple_iterations(self, iterations: IterationSelector = "last") -> bool:
        """Return whether one result query contains several iterations."""
        return len(self.selected_iterations(iterations)) > 1

    @property
    def scenario_titles(self) -> dict[str, str]:
        """Return display titles for selected scenario members."""
        definitions = {item.name: item for item in self.expanded_scenarios}
        if not any(item.title is not None for item in definitions.values()):
            return {}
        return {name: item.display_title for name, item in definitions.items()}

    @property
    def survey_reference_plan_steps(self):
        """Return the survey-weighted plan-step asset for this result scope."""
        try:
            return self.first_run._get_expected_diagnostics_inputs().survey_reference_plan_steps
        except AttributeError as exc:
            raise TypeError(
                "Survey diagnostics need runs that expose population-weighted survey plan steps."
            ) from exc

    @property
    def unsupported_survey_demand_mass(self) -> float:
        """Return demand weight in segments with no supporting survey observations."""
        return self.survey_reference_plan_steps.unsupported_demand_mass

    @property
    def transport_zones(self):
        """Return the transport-zone asset used by this result scope."""
        try:
            return self.first_run.population.transport_zones
        except AttributeError as exc:
            raise TypeError("Survey diagnostics need runs with a population transport-zone asset.") from exc

    @property
    def surveys(self):
        """Return the surveys used by this result scope."""
        try:
            return self.first_run.surveys
        except AttributeError as exc:
            raise TypeError("Survey-based metrics need runs that expose their surveys.") from exc

    @property
    def is_weekday(self) -> bool:
        """Return whether this result scope is for weekday runs."""
        return self.day_type == "weekday"

    def _validate_replications(
        self,
        *,
        replication: int | None,
        replications: list[int] | range | None,
    ) -> list[int]:
        """Return a validated list of replication indices."""
        if replication is not None:
            replications = [replication]
        if replications is None:
            replications = range(self.n_replications)

        selected_replications = [int(replication) for replication in replications]
        if len(selected_replications) != len(set(selected_replications)):
            raise ValueError("replications should not contain duplicates.")
        invalid_replications = [
            replication
            for replication in selected_replications
            if replication < 0 or replication >= self.n_replications
        ]
        if invalid_replications:
            raise ValueError(
                "replications should contain replication "
                "indices between 0 and n_replications - 1. "
                f"Received {invalid_replications} with "
                f"n_replications={self.n_replications}."
            )
        if not selected_replications:
            raise ValueError("The model needs at least one replication.")
        return selected_replications

    def _validate_iterations(self, iterations: IterationSelector) -> str | list[int]:
        """Return a validated iteration selector."""
        last_iteration = 0 if isinstance(iterations, str) else self.last_iteration
        return validate_iterations(iterations, last_iteration)

    def _output_requests(self):
        """Bind declarations to the expanded scenarios."""
        self._validate_model_scope()
        builders = {
            "plan_steps": self._table_builder.plan_steps,
            "demand_groups": self._table_builder.demand_groups,
            "costs": self._table_builder.costs,
            "transitions": self._table_builder.transitions,
            "transition_waterfall": self._metric_builder.transition_waterfall,
            "modal_share_delta_animation": self._metric_builder.modal_share_delta_animation,
            "modal_share_evolution": self._metric_builder.modal_share_evolution,
            "calibration_loss": self._metric_builder.calibration_loss,
            "trip_pattern_entropy": self._metric_builder.trip_pattern_entropy,
            "trip_count_distribution": self._metric_builder.trip_count_distribution,
            "routing": self._metric_builder.routing,
            "travel_costs": self._metric_builder.travel_cost_comparison,
            "car_traffic": self._metric_builder.car_traffic,
            "public_transport_network": self._metric_builder.public_transport_network,
            "step_metrics": self._table_builder.step_metrics,
            "adaptive_search_diagnostics": self._table_builder.adaptive_search_diagnostics,
            "mnl_od_mode_flows": self._table_builder.mnl_od_mode_flows,
            "trip_count": self._metric_builder.trip_count,
            "mean_utility": self._metric_builder.mean_utility,
            "travel_distance": self._metric_builder.travel_distance,
            "travel_time": self._metric_builder.travel_time,
            "cost": self._metric_builder.cost,
            "ghg_emissions": self._metric_builder.ghg_emissions,
            "immobility": self._metric_builder.immobility,
            "trip_count_by_demand_group": self._metric_builder.trip_count_by_demand_group,
            "demand_group_metric": self._metric_builder.demand_group_metric,
            "zone_map": self._metric_builder.zone_map,
            "od_flows": self._metric_builder.od_flows,
            "travel_indicators": self._metric_builder.travel_indicators,
            "activity_duration_distribution": self._metric_builder.activity_duration_distribution,
            "activity_time_series": self._metric_builder.activity_time_series,
            "opportunity_occupation": self._metric_builder.opportunity_occupation,
            "parameters": None,
        }
        requests = {}
        for name, declaration in self.model.outputs.items():
            if declaration.name not in builders:
                raise ValueError(f"Unknown group day-trips output {declaration.name!r}.")
            builder = builders[declaration.name]
            if builder is not None:
                requests[name] = builder(**declaration.options)
        return requests

    def get_outputs(self):
        """Compute the configured outputs together for the expanded scenarios."""
        with self._validated_model_scope():
            requests = self._output_requests()
            if any(declaration.name == "transition_waterfall" for declaration in self.model.outputs.values()):
                if not self.parameters.outputs.cache_step_events:
                    raise ValueError(
                        "Transition waterfalls require parameters.outputs.cache_step_events=True."
                    )
            values = self._execute_requests(requests, publish=False)
            try:
                for name, declaration in self.model.outputs.items():
                    if declaration.name != "parameters":
                        continue
                    reports = []
                    for context in self.run_contexts:
                        report = context.run.parameters_dataframe(**declaration.options).copy()
                        report["scenario"] = context.scenario
                        report["sensitivity_case"] = context.sensitivity_case_id
                        report["day_type"] = context.day_type
                        report["replication"] = context.replication
                        reports.append(report)
                    values[name] = pd.concat(reports, ignore_index=True)
                values = publish_artifacts(values)
            except Exception:
                for value in values.values():
                    if isinstance(value, ResultTable):
                        value.close()
                raise
            return {name: values[name] for name in self.model.outputs}

    def explain_outputs(self):
        """Describe the expanded scenarios and output work without running it."""
        with self._validated_model_scope():
            requests = self._output_requests()
            plan = self._explain_requests(requests)
            plan["sensitivity_cases"] = [
                {"id": "base", "parameter": None, "variation": None}
                if case is None else {
                    "id": case.case_id,
                    "parameter": case.parameter_name,
                    "label": case.parameter_label,
                    "variation": case.variation_value,
                    "variation_type": case.variation_type,
                    "variation_label": case.variation_label,
                }
                for case in self.sensitivity_cases
            ]
            plan["replication_seeds"] = [
                {"replication": replication, "seed": self.parameters.run.seed_for_replication(replication)}
                for replication in self.replications
            ]
            plan["run_count"] = (
                len(self.expanded_scenarios) * len(self.replications)
            )
            for name, declaration in self.model.outputs.items():
                if declaration.name == "transition_waterfall":
                    plan["outputs"][name]["event_capture"] = {
                        "required": True,
                        "enabled": self.parameters.outputs.cache_step_events,
                    }
                if declaration.name == "parameters":
                    plan["outputs"][name] = {
                        "type": "parameters", "cache": "not cached",
                        "storage": "in memory", "recursive": declaration.options["recursive"],
                    }
            if not requests:
                plan["simulation"] = "No simulation is required for these outputs."
            return plan

    def _validate_model_scope(self):
        if self._coordinator is not None:
            self._coordinator.validate()

    def _validated_model_scope(self):
        return self._coordinator.validated()
