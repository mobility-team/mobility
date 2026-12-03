from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from mobility.runtime.assets.graph import asset_graph_key, build_asset_graph
from mobility.runtime.assets.resolver import (
    asset_resolution_context,
)
from mobility.runtime.parameter_values import DEFAULT_SCENARIO, SensitivityCase
from mobility.runtime.scenarios import Scenario
from mobility.runtime.temporary import managed_temporary_disk_usage, temporary_disk_limit
from mobility.trips.group_day_trips.core.coordinated_run_result import current_coordinated_result

from .assets.metric import Metric
from .assets.scoped_tables import ScopedRunTable
from .plot_request import PlotRequest
from .result_table import ResultTable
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
    def sensitivity_case(self) -> SensitivityCase | None:
        return self.scenario_context.sensitivity_case

    @property
    def sensitivity_case_id(self) -> str:
        return self.scenario_context.sensitivity_case_id


class _GroupDayTripsScope:
    """Internal planning scope for a fixed set of simulation members."""

    def __init__(
        self,
        *,
        run: Callable,
        day_type: str,
        scenarios: str | list[str] | tuple[str, ...] | list[Scenario] | None,
        n_replications: int,
        scenario_definitions: dict[str, Scenario] | None = None,
        sensitivity_cases: list[SensitivityCase | None] | None = None,
        replication: int | None = None,
        replications: list[int] | range | None = None,
        legacy_views: bool = True,
    ) -> None:
        """Store the selected result scope and expose analysis namespaces."""
        if replication is not None and replications is not None:
            raise ValueError("Use either `replication` or `replications`, not both.")

        self._run = run
        self.day_type = str(day_type)
        if isinstance(scenarios, list) and scenarios and all(isinstance(item, Scenario) for item in scenarios):
            scenario_definitions = {scenario.name: scenario for scenario in scenarios}
            scenarios = [scenario.name for scenario in scenarios if scenario.enabled]
        self.scenarios = self._validate_selected_scenarios(scenarios)
        self.scenario_definitions = scenario_definitions
        if scenario_definitions is not None:
            missing = sorted(set(self.scenarios) - set(scenario_definitions))
            if missing:
                raise ValueError(f"Missing scenarios: {missing}.")
        self.n_replications = int(n_replications)
        self.sensitivity_cases = (
            [None]
            if sensitivity_cases is None
            else list(sensitivity_cases)
        )
        if not self.sensitivity_cases:
            raise ValueError("GroupDayTripsResults needs at least one sensitivity case.")
        definitions = scenario_definitions or {name: Scenario(name=name) for name in self.scenarios}
        ordered_cases = sorted(
            self.sensitivity_cases, key=lambda case: (case is not None, "" if case is None else case.case_id),
        )
        self.expanded_scenarios = tuple(
            definitions[name]._for_case(case, index)
            for index, (case, name) in enumerate(
                (case, name) for case in ordered_cases for name in sorted(self.scenarios)
            )
        )
        self.replications = self._validate_replications(
            replication=replication,
            replications=replications,
        )
        self._run_contexts: list[ResultRun] | None = None

        self._table_builder = GroupDayTripsResultTables(self)
        self._metric_builder = GroupDayTripsResultMetrics(self)
        if legacy_views:
            self.tables = self._table_builder
            self.metrics = self._metric_builder
            # Step diagnostics and raw tables already use the same request path.
            self.diagnostics = self.tables

    def _execute_requests(self, requests: dict[str, Metric | ScopedRunTable | PlotRequest]) -> dict[str, Any]:
        """Resolve named metrics, tables and plots together."""
        if not requests:
            return {}

        self._validate_requests(requests)
        planned = {name: request.metric if isinstance(request, PlotRequest) else request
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
            return {
                name: (request.render(values_by_request[asset_graph_key(planned[name])])
                       if isinstance(request, PlotRequest)
                       else values_by_request[asset_graph_key(planned[name])])
                for name, request in requests.items()
            }
        except Exception:
            for value in values_by_request.values():
                if isinstance(value, ResultTable):
                    value.close()
            raise

    def _validate_requests(self, requests: dict[str, Metric | ScopedRunTable | PlotRequest]) -> None:
        """Check that all named requests belong to this result scope."""
        for name, request in requests.items():
            if not isinstance(request, (Metric, ScopedRunTable, PlotRequest)):
                raise TypeError(
                    f"Request {name!r} should be a metric, table or plot request, "
                    f"received {request.__class__.__name__}."
                )
            if request.results is not self:
                raise ValueError(
                    f"Request {name!r} belongs to a different "
                    "GroupDayTripsResults object."
                )

    def explain(self, /, **requests: Metric | ScopedRunTable | PlotRequest) -> dict[str, Any]:
        """Describe requested work and check existing files without running it."""
        return self._explain_requests(requests)

    def _explain_requests(self, requests: dict[str, Metric | ScopedRunTable | PlotRequest]) -> dict[str, Any]:
        """Describe the named requests in this scope."""
        self._validate_requests(requests)
        plot_names = {name for name, request in requests.items() if isinstance(request, PlotRequest)}
        requests = {name: request.metric if isinstance(request, PlotRequest) else request
                    for name, request in requests.items()}
        SimulationRunner.validate_external_inputs(context.run for context in self.run_contexts)
        lanes = {}
        for context in self.run_contexts:
            coordinator = getattr(context.run, "coordinated_run_asset", None)
            runs = getattr(coordinator, "runs", {}).values() if coordinator else [context.run]
            members = [
                {"scenario": getattr(run, "scenario", context.scenario),
                 "sensitivity_case": getattr(run, "sensitivity_case_id", context.sensitivity_case_id)}
                for run in runs
            ]
            if not members:
                members = [{"scenario": context.scenario, "sensitivity_case": context.sensitivity_case_id}]
            lane = lanes.setdefault(context.replication, {
                "replication": context.replication,
                "seed": getattr(context.run.parameters.run, "seed", None),
                "cohort": members,
                "configured_steps": int(context.run.parameters.run.n_steps),
            })
            for member in members:
                if member not in lane["cohort"]:
                    lane["cohort"].append(member)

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
                "type": "plot" if name in plot_names else "metric" if is_metric else "table",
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
            if name in plot_names:
                outputs[name]["rendering"] = "after metric resolution"
            if is_metric:
                outputs[name]["shared_with"] = [
                    other_name for other_name, other in requests.items()
                    if other_name != name and isinstance(other, Metric)
                    and asset_graph_key(other) == asset_graph_key(request)
                ]
        needs_run = any(item["cache"] != "valid" for item in outputs.values())
        needs_simulation = any(
            outputs[name]["cache"] != "valid"
            and not SimulationRunner._uses_initial_state_only(request)
            for name, request in requests.items()
        )
        pending = [request for name, request in requests.items() if outputs[name]["cache"] != "valid"]
        for lane in lanes.values():
            final_costs, inner_flows = (
                SimulationRunner._final_requirements(pending, lane["configured_steps"])
                if needs_simulation else (False, False)
            )
            lane["final_costs"] = "planned" if final_costs else "not needed"
            lane["inner_flow_diagnostics"] = "planned" if inner_flows else "not needed"
            lane["computations"] = (
                [
                    "Prepare inputs and initial cohort state",
                    "Advance the cohort through configured steps, using valid checkpoints when available",
                ]
                if needs_simulation else []
            )
            lane["step_outputs"] = {
                step: [
                    name for name, request in requests.items()
                    if outputs[name]["cache"] != "valid"
                    and step in request.selected_iterations
                ]
                for step in sorted({
                    step for name, request in requests.items()
                    if outputs[name]["cache"] != "valid"
                    for step in request.selected_iterations
                })
            }
        return {
            "day_type": self.day_type,
            "lanes": list(lanes.values()),
            "outputs": outputs,
            "simulation": (
                "Required; valid checkpoints may supply saved steps. "
                "All configured steps and cohort members are included."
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
        if self._run_contexts is None:
            # Preserve public result order independently of coordinator order.
            scenario_order = {name: index for index, name in enumerate(self.scenarios)}
            case_order = {"base" if case is None else case.case_id: index
                          for index, case in enumerate(self.sensitivity_cases)}
            display_order = sorted(
                self.expanded_scenarios,
                key=lambda item: (scenario_order[item.name], case_order[item.sensitivity_case_id]),
            )
            self._run_contexts = [
                ResultRun(
                    run=self._run(
                        self.day_type, scenario=variant.name,
                        sensitivity_case=variant.sensitivity_case, replication=replication,
                    ),
                    scenario_context=variant,
                    day_type=self.day_type,
                    replication=replication,
                )
                for variant in display_order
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

    @staticmethod
    def _last_iteration_for_run(run) -> int:
        """Return the number of outer states completed by one run context."""
        coordinated_run_asset = getattr(run, "coordinated_run_asset", None)
        if coordinated_run_asset is not None:
            current = current_coordinated_result(coordinated_run_asset)
            if current is not None:
                return current.current_iteration
            if (
                hasattr(coordinated_run_asset, "_advance_cohort_step")
                and not getattr(coordinated_run_asset, "_is_running", False)
            ):
                return int(run.parameters.run.n_steps)
            result = coordinated_run_asset.get()
            return result.current_iteration
        return int(run.parameters.run.n_steps)

    def has_multiple_iterations(self, iterations: IterationSelector = "last") -> bool:
        """Return whether one result query contains several iterations."""
        return len(self.selected_iterations(iterations)) > 1

    @property
    def scenario_titles(self) -> dict[str, str]:
        """Return display titles for selected scenarios."""
        if self.scenario_definitions is None:
            return {}
        return {
            scenario: self.scenario_definitions[scenario].display_title
            for scenario in self.scenarios
        }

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
            raise ValueError("GroupDayTripsResults.replications should not contain duplicates.")
        invalid_replications = [
            replication
            for replication in selected_replications
            if replication < 0 or replication >= self.n_replications
        ]
        if invalid_replications:
            raise ValueError(
                "GroupDayTripsResults.replications should contain replication "
                "indices between 0 and n_replications - 1. "
                f"Received {invalid_replications} with "
                f"n_replications={self.n_replications}."
            )
        if not selected_replications:
            raise ValueError("GroupDayTripsResults needs at least one replication.")
        return selected_replications

    def _validate_selected_scenarios(
        self,
        scenarios: str | list[str] | tuple[str, ...] | None,
    ) -> list[str]:
        """Return validated scenario names included in this result set."""
        if scenarios is None:
            selected_scenarios = [DEFAULT_SCENARIO]
        elif isinstance(scenarios, str):
            selected_scenarios = [scenarios]
        elif isinstance(scenarios, (list, tuple)):
            selected_scenarios = list(scenarios)
        else:
            raise TypeError(
                "GroupDayTripsResults.scenarios should be None, one scenario name, "
                "or a list of scenario names."
            )

        if not selected_scenarios:
            raise ValueError("GroupDayTripsResults needs at least one scenario.")
        if not all(isinstance(scenario, str) for scenario in selected_scenarios):
            raise TypeError("GroupDayTripsResults.scenarios should only contain scenario names.")

        duplicate_scenarios = sorted(
            scenario
            for scenario in set(selected_scenarios)
            if selected_scenarios.count(scenario) > 1
        )
        if duplicate_scenarios:
            raise ValueError(
                "GroupDayTripsResults.scenarios should not contain duplicate names. "
                f"Received duplicates: {duplicate_scenarios}."
            )

        return selected_scenarios

    def _validate_iterations(
        self,
        iterations: IterationSelector,
    ) -> str | list[int]:
        """Return a validated iteration selector."""
        if isinstance(iterations, str):
            if iterations in {"last", "all"}:
                return iterations
            raise ValueError(
                'steps should be "last", "all", one step number, '
                "or a list/range of step numbers."
            )
        if isinstance(iterations, int):
            selected_iterations = [iterations]
        elif isinstance(iterations, range):
            selected_iterations = list(iterations)
        elif isinstance(iterations, list):
            selected_iterations = list(iterations)
        else:
            raise TypeError(
                'steps should be "last", "all", one step number, '
                "or a list/range of step numbers."
            )

        if not selected_iterations:
            raise ValueError("GroupDayTripsResults needs at least one step.")
        if not all(type(iteration) is int for iteration in selected_iterations):
            raise TypeError("steps should only contain integer step numbers.")
        invalid_iterations = [
            iteration
            for iteration in selected_iterations
            if iteration < 1
        ]
        if invalid_iterations:
            raise ValueError(
                "steps should contain positive step numbers. "
                f"Received {invalid_iterations}."
            )
        duplicate_iterations = sorted(
            iteration
            for iteration in set(selected_iterations)
            if selected_iterations.count(iteration) > 1
        )
        if duplicate_iterations:
            raise ValueError(
                "steps should not contain duplicate values. "
                f"Received duplicates: {duplicate_iterations}."
            )
        unavailable = [
            iteration for iteration in selected_iterations
            if iteration > self.last_iteration
        ]
        if unavailable:
            raise ValueError(
                f"steps cannot exceed the configured maximum of {self.last_iteration}. "
                f"Received {unavailable}."
            )
        return selected_iterations


class GroupDayTripsResults(_GroupDayTripsScope):
    """Legacy result view used by direct-run analyses during migration."""

    def get_all(self, /, **requests):
        return self._execute_requests(requests)
