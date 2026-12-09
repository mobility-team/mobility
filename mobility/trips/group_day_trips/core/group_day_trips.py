from enum import StrEnum
from contextlib import contextmanager
from contextvars import ContextVar
import logging
import warnings
import pandas as pd
from pydantic import BaseModel

from mobility.runtime.parameter_values import (
    DEFAULT_SCENARIO, SensitivityCase, SensitivityValue, collect_sensitivity_values,
)
from mobility.countries import normalize_country_codes
from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.runtime.assets.asset import Asset
from mobility.runtime.scenarios import Scenario, collect_parameter_value_changes
from mobility.transport.costs.transport_costs import TransportCosts
from ..results.results import _GroupDayTripsScope
from ..results.artifacts import publish_artifacts
from ..results.result_table import ResultTable
from .parameters import GroupDayTripsParameters
from .run import Run, _road_geometry_hashes, _timetable_file_hashes
from .pooled_run import PooledRunAsset
from mobility.activities import Activity, HomeActivity, OtherActivity
from mobility.surveys import SurveyPlanAssets
from mobility.surveys.mobility_survey import MobilitySurvey
from mobility.population import Population
from mobility.transport.modes.core.transport_mode import TransportMode
from mobility.group_day_trips.outputs import Output


class DayType(StrEnum):
    """Day type supported by grouped day-trip runs."""

    WEEKDAY = "weekday"
    WEEKEND = "weekend"


def _shared_search_inputs_hash(scenario_inputs, activities, modes):
    """Identify all shared-search inputs that can change a member's state."""
    return hash_inputs({
        "members": scenario_inputs,
        "activities": [activity.inputs for activity in activities],
        "modes": [mode.inputs for mode in modes],
    })


def _build_pooled_run(setup, parameters, day_type, scenarios, replication):
    """Build all expanded scenario members sharing one seed."""
    expanded_scenarios_identity = tuple(scenario.computational_identity() for scenario in scenarios)
    scenario_inputs = tuple(
        (
            scenario,
            _timetable_file_hashes(setup.modes, scenario, parameters.run.n_steps),
            _road_geometry_hashes(setup.modes, scenario, parameters.run.n_steps),
        )
        for scenario in scenarios
    )
    shared_search_inputs_hash = _shared_search_inputs_hash(
        tuple((scenario.computational_identity(), timetable, road)
              for scenario, timetable, road in scenario_inputs),
        setup.activities, setup.modes,
    )
    logging.info(
        "Pooled run | day_type=%s | scenarios=%s | replication=%s | seed=%s | steps=%s",
        day_type.value, [(item.name, item.sensitivity_case_id) for item in scenarios],
        replication, parameters.run.seed_for_replication(replication), parameters.run.n_steps,
    )
    survey_assets = SurveyPlanAssets(surveys=setup.surveys, activities=setup.activities, modes=setup.modes)
    costs = TransportCosts(setup.modes)
    runs = {}
    for scenario, timetable_hashes, road_hashes in scenario_inputs:
        run = Run(
            population=setup.population, transport_costs=costs, activities=setup.activities,
            modes=setup.modes, surveys=setup.surveys, survey_plan_assets=survey_assets,
            parameters=parameters.with_replication(replication), is_weekday=day_type is DayType.WEEKDAY,
            enabled=True, scenario=scenario,
            replication=replication, expanded_scenarios_identity=expanded_scenarios_identity,
            shared_search_inputs_hash=shared_search_inputs_hash,
            timetable_hashes=timetable_hashes, road_geometry_hashes=road_hashes,
        )
        runs[scenario.scenario_id] = run
    pooled_run = PooledRunAsset(runs)
    for run in runs.values():
        run.pooled_run = pooled_run
    return pooled_run


class PopulationGroupDayTrips(_GroupDayTripsScope):
    """Configure grouped day trips and the outputs to calculate together."""

    def __init__(
        self,
        population: Population,
        modes: list[TransportMode] | None = None,
        activities: list[Activity] | None = None,
        surveys: list[MobilitySurvey] | None = None,
        parameters: GroupDayTripsParameters | None = None,
        scenarios: list[Scenario] | None = None,
        *,
        outputs: dict[str, Output],
        day_type: str = "weekday",
    ):
        """Create a grouped day-trips simulation setup.

        The setup checks required model inputs and stores the output requests.
        Expanded scenarios share work within each replication;
        model execution starts when the configured outputs are resolved.

        Args:
            population: Population object containing demand groups and transport
                zones.
            modes: Available transport modes. Must contain at least one
                `TransportMode`.
            activities: Activities used to build and spatialize schedules.
                Must contain at least one `Activity` and include `HomeActivity`
                and `OtherActivity`.
            surveys: Mobility surveys providing empirical activity programs. Must
                contain at least one `MobilitySurvey`.
            parameters: Grouped day-trip settings. If omitted, default settings
                are used.
            scenarios: For configured outputs, the exact list of scenarios to
                simulate together. Omitting it selects the default scenario.
            day_type: The type of day to simulate; defaults to weekdays.
            outputs: Non-empty dictionary of output declarations to resolve together with `get()`.

        Raises:
            ValueError: If modes, activities, or surveys are empty, or if required
                activities are missing.
            TypeError: If any element of modes, activities, or surveys has an
                incorrect type.
        """
        self.population = population
        self.surveys = self._prepare_surveys(population, surveys)
        self.modes = self._prepare_modes(modes)
        self.activities = self._prepare_activities(activities)
        self.outputs = self._prepare_outputs(outputs)
        self.parameters = self._prepare_parameters(parameters)
        scenarios, expanded_scenarios = self._prepare_scenarios(
            scenarios, self.modes, self.activities, self.parameters
        )

        self.day_type = DayType(day_type)
        self._pooled_runs_by_replication = {}
        _GroupDayTripsScope.__init__(
            self, run=self._run_for_scenario, day_type=self.day_type.value,
            expanded_scenarios=expanded_scenarios,
            n_replications=self.parameters.run.n_replications,
        )
        # Keep all declarations available on the model, including disabled ones.
        self.scenario_definitions = {item.name: item for item in scenarios}
        self._fixed_parameters_hash = hash_inputs({"parameters": self.parameters})
        self._fixed_scenarios = tuple(self.scenarios)
        self._fixed_scenario_definitions = hash_inputs({"scenarios": self.scenario_definitions})
        self._fixed_day_type = self.day_type
        self._fixed_replications = tuple(self.replications)
        self._fixed_sensitivities = hash_inputs({"cases": self.sensitivity_cases})
        self._fixed_expanded_scenarios = self._expanded_scenarios_hash()
        self._fixed_inputs = self._input_state()
        self._scope_validated = ContextVar("group_day_trips_scope_validated", default=False)

    def _input_state(self):
        """Record model inputs and their current dependency values."""
        roots = [self.population, *self.modes, *self.activities, *self.surveys, self.parameters]
        assets = {}
        seen = set()

        def visit(value):
            if not isinstance(value, (Asset, BaseModel, dict, list, tuple, set)):
                return
            if id(value) in seen:
                return
            seen.add(id(value))
            if isinstance(value, Asset):
                assets[id(value)] = value.compute_inputs_hash()
                visit(value.inputs)
            elif isinstance(value, BaseModel):
                for field in type(value).model_fields:
                    visit(getattr(value, field))
            elif isinstance(value, dict):
                for key, item in value.items():
                    visit(key)
                    visit(item)
            else:
                for item in value:
                    visit(item)

        for root in roots:
            visit(root)
        identities = (
            id(self.population), tuple(map(id, self.modes)), tuple(map(id, self.activities)),
            tuple(map(id, self.surveys)), id(self.parameters),
        )
        return identities, assets

    def _expanded_scenarios_hash(self):
        return hash_inputs({"members": tuple(
            (item.scenario_id, item.computational_identity()) for item in self.expanded_scenarios
        )})

    def _validate_model_scope(self):
        """Reject changes that would leave a previously built pooled run stale."""
        if self._scope_validated.get():
            return
        if (hash_inputs({"parameters": self.parameters}) != self._fixed_parameters_hash
                or tuple(self.scenarios) != self._fixed_scenarios
                or hash_inputs({"scenarios": self.scenario_definitions}) != self._fixed_scenario_definitions
                or self.day_type != self._fixed_day_type
                or tuple(self.replications) != self._fixed_replications
                or hash_inputs({"cases": self.sensitivity_cases}) != self._fixed_sensitivities
                or self._expanded_scenarios_hash() != self._fixed_expanded_scenarios
                or self._input_state() != self._fixed_inputs):
            raise ValueError("The simulation scope has changed. Create a new PopulationGroupDayTrips.")

    @contextmanager
    def _validated_model_scope(self):
        """Validate once for one public operation, including its nested requests."""
        if self._scope_validated.get():
            yield
            return
        self._validate_model_scope()
        token = self._scope_validated.set(True)
        try:
            yield
        finally:
            self._scope_validated.reset(token)

    @property
    def run_contexts(self):
        with self._validated_model_scope():
            return _GroupDayTripsScope.run_contexts.fget(self)

    @property
    def surveys(self):
        """Surveys selected for the population."""
        return self._surveys

    @surveys.setter
    def surveys(self, value):
        self._surveys = value

    def _run_for_scenario(self, day_type, *, scenario=None, replication=0):
        """Return one expanded scenario in the configured joint simulation."""
        self._validate_model_scope()
        if scenario is None:
            scenario = DEFAULT_SCENARIO
        if isinstance(scenario, str):
            scenario = next((item for item in self.expanded_scenarios
                             if item.name == scenario and item.sensitivity_case is None), None)
        elif not isinstance(scenario, Scenario):
            scenario = None
        if (DayType(day_type) != self.day_type or scenario is None
                or not any(item is scenario for item in self.expanded_scenarios)):
            raise ValueError("The requested run is not part of this simulation.")
        return self._pooled_run_for_replication(replication).runs[scenario.scenario_id]

    def _pooled_run_for_replication(self, replication):
        if replication not in self._pooled_runs_by_replication:
            self._pooled_runs_by_replication[replication] = _build_pooled_run(
                self, self.parameters, DayType(self.day_type),
                sorted(self.expanded_scenarios, key=lambda item: item.scenario_id), replication,
            )
        return self._pooled_runs_by_replication[replication]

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
        for name, declaration in self.outputs.items():
            if declaration.name not in builders:
                raise ValueError(f"Unknown group day-trips output {declaration.name!r}.")
            builder = builders[declaration.name]
            if builder is not None:
                requests[name] = builder(**declaration.options)
        return requests

    def get(self):
        """Compute the configured outputs together for the expanded scenarios."""
        with self._validated_model_scope():
            requests = self._output_requests()
            if any(declaration.name == "transition_waterfall" for declaration in self.outputs.values()):
                if not self.parameters.outputs.cache_step_events:
                    raise ValueError(
                        "Transition waterfalls require parameters.outputs.cache_step_events=True."
                    )
            values = self._execute_requests(requests, publish=False)
            try:
                for name, declaration in self.outputs.items():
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
            return {name: values[name] for name in self.outputs}

    def explain(self):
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
            for name, declaration in self.outputs.items():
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

    def remove(self):
        """Remove restart checkpoints belonging to these pooled runs."""
        self._validate_model_scope()
        for replication in self.replications:
            for run in self._pooled_run_for_replication(replication).runs.values():
                run.remove()
        self._pooled_runs_by_replication.clear()
        self._run_contexts = None

    def _prepare_surveys(self, population: Population, surveys: list[MobilitySurvey] | None) -> list[MobilitySurvey]:
        """Validate surveys and select those covering the population countries."""
        if not surveys:
            raise ValueError("PopulationGroupDayTrips needs at least one survey in `surveys`.")

        for survey in surveys:
            if not isinstance(survey, MobilitySurvey):
                raise TypeError(
                    "PopulationGroupDayTrips surveys argument should be a list of `MobilitySurvey` "
                    f"instances, but received one object of class {type(survey)}."
                )

        zones = population.transport_zones
        countries = normalize_country_codes(getattr(zones, "countries", None))
        if not countries and hasattr(zones, "study_area"):
            countries = normalize_country_codes(getattr(zones.study_area, "countries", None))
        if not countries:
            raise ValueError("Population transport zones should expose a country list.")

        population_countries = set(countries)
        survey_countries = {survey.inputs["parameters"].country for survey in surveys}
        missing_countries = sorted(population_countries - survey_countries)
        if missing_countries:
            raise ValueError(
                "PopulationGroupDayTrips requires at least one survey for each population country. "
                f"Missing survey coverage for: {', '.join(missing_countries)}. "
                f"Provided survey countries: {', '.join(sorted(survey_countries))}."
            )
        unused_countries = sorted(survey_countries - population_countries)
        if unused_countries:
            warnings.warn(
                "Some provided surveys will not be used because their countries are absent from the population: "
                + ", ".join(unused_countries) + ".",
                stacklevel=2,
            )
        return [survey for survey in surveys if survey.inputs["parameters"].country in population_countries]

    def _collect_sensitivity_cases(self, modes, activities, parameters) -> list[SensitivityCase | None]:
        """Return the unique, deterministic sensitivity cases available in a setup."""
        sensitivity_values = collect_sensitivity_values(
            {
                "modes": modes,
                "activities": activities,
                "parameters": parameters,
            }
        )
        by_name: dict[str, SensitivityValue] = {}
        unnamed_sources = []
        for value in sensitivity_values:
            if value.name is None and not value.enabled:
                continue
            if value.name is None:
                raise ValueError(
                    "An unnamed sensitivity value occurs in a parameter that does not "
                    "yet provide a stable automatic name. Give it an explicit name."
                )
            if value._unnamed_source is not None:
                for source, previous_name in unnamed_sources:
                    if source is value._unnamed_source and previous_name != value.name:
                        raise ValueError(
                            f"The same unnamed sensitivity value occurs at {previous_name!r} "
                            f"and {value.name!r}. Give it an explicit name to vary both together."
                        )
                unnamed_sources.append((value._unnamed_source, value.name))
            existing = by_name.get(value.name)
            if existing is None:
                by_name[value.name] = value
                continue
            if (
                existing.enabled != value.enabled
                or existing.label != value.label
                or existing.variation_type != value.variation_type
                or existing.variation_values != value.variation_values
                or existing.variation_labels != value.variation_labels
            ):
                raise ValueError(
                    "SensitivityValue names should be unique unless all "
                    f"settings match. Conflicting name: {value.name!r}."
                )

        cases: list[SensitivityCase | None] = [None]
        for name in sorted(by_name):
            cases.extend(by_name[name].cases())
        return cases


    def _prepare_parameters(self, parameters: GroupDayTripsParameters | None) -> GroupDayTripsParameters:
        """Warn when a behavior phase starts after the simulation ends."""
        if parameters is None:
            parameters = GroupDayTripsParameters()
        for phase in parameters.behavior_change.phases or []:
            if phase.start_step > parameters.run.n_steps:
                warnings.warn(
                    f"Behavior phase {phase.scope.value!r} starts at step {phase.start_step}, "
                    f"after the final simulation step {parameters.run.n_steps}.",
                    stacklevel=3,
                )

        return parameters

    def _prepare_scenarios(self, scenarios: list[Scenario] | None, modes, activities, parameters) -> tuple[list[Scenario], tuple[Scenario, ...]]:
        """Validate declarations and expand enabled scenarios with stable IDs."""
        if scenarios is None:
            scenarios = [Scenario(name=DEFAULT_SCENARIO, title="Reference")]
        if not isinstance(scenarios, list):
            raise TypeError("scenarios should be a list of Scenario objects or None.")
        if not all(isinstance(scenario, Scenario) for scenario in scenarios):
            raise TypeError("scenarios should contain Scenario objects.")
        if not scenarios:
            raise ValueError("At least one scenario must be declared and enabled.")
        names = [scenario.name for scenario in scenarios]
        duplicates = sorted(name for name in set(names) if names.count(name) > 1)
        if duplicates:
            raise ValueError(f"scenarios should not contain duplicate names: {duplicates}.")
        enabled = {scenario.name for scenario in scenarios if scenario.enabled}
        if not enabled:
            raise ValueError("At least one scenario must be enabled.")
        missing_references = sorted({
            scenario.reference for scenario in scenarios
            if scenario.reference is not None and scenario.reference not in names
        })
        if missing_references:
            raise ValueError(f"Scenario.reference should point to a declared scenario. Missing references: {missing_references}.")
        disabled_references = sorted({
            scenario.reference for scenario in scenarios
            if scenario.enabled and scenario.reference is not None and scenario.reference not in enabled
        })
        if disabled_references:
            raise ValueError(f"Enabled scenarios must reference enabled scenarios. Disabled references: {disabled_references}.")

        changes = collect_parameter_value_changes({
            "modes": modes, "activities": activities, "parameters": parameters,
        })
        used = {name for change in changes for name in change.scenario_names}
        undeclared = sorted(used - set(names) - {DEFAULT_SCENARIO})
        if undeclared:
            raise ValueError(f"Scenario-varying ParameterValue objects use undeclared scenarios. Missing declarations: {undeclared}.")
        unused = sorted(enabled - used - {DEFAULT_SCENARIO})
        if unused:
            warnings.warn(
                "Some declared scenarios do not change any ParameterValue in this "
                f"setup: {unused}.", stacklevel=2,
            )
        for change in changes:
            for name in enabled:
                points = change.iteration_points_by_scenario.get(name, ())
                unreachable = [step for step in points if step > parameters.run.n_steps]
                if unreachable:
                    warnings.warn(
                        f"Scenario {name!r} changes {change.path} at steps {unreachable}, "
                        f"after the final simulation step {parameters.run.n_steps}.",
                        stacklevel=2,
                    )

        cases = self._collect_sensitivity_cases(modes, activities, parameters)
        definitions = {scenario.name: scenario for scenario in scenarios if scenario.enabled}
        ordered_cases = sorted(cases, key=lambda case: (case is not None, "" if case is None else case.case_id))
        expanded_scenarios = tuple(
            definitions[name]._for_case(case, index)
            for index, (case, name) in enumerate(
                (case, name) for case in ordered_cases for name in sorted(definitions)
            )
        )
        return scenarios, expanded_scenarios

    def _prepare_outputs(self, outputs: dict[str, Output]) -> dict[str, Output]:
        """Check that outputs have names and valid declarations."""
        if not isinstance(outputs, dict):
            raise TypeError("outputs must be a dictionary of named output declarations.")
        if not outputs:
            raise ValueError("outputs must contain at least one output declaration.")
        for name, declaration in outputs.items():
            if not isinstance(name, str) or not name:
                raise ValueError("Output names must be non-empty strings.")
            if not isinstance(declaration, Output):
                raise TypeError(f"Output {name!r} must be a group day-trips output declaration.")

        return outputs

    def _prepare_activities(self, activities: list[Activity] | None) -> list[Activity]:
        """Check that activity inputs are present and usable."""
        if not activities:
            raise ValueError("PopulationGroupDayTrips needs at least one activity in `activities`.")

        for activity in activities:
            if not isinstance(activity, Activity):
                raise TypeError(
                    "PopulationGroupDayTrips activities argument should be a list of `Activity` "
                    f"instances, but received one object of class {type(activity)}."
                )

        if not any(isinstance(a, OtherActivity) for a in activities):
            raise ValueError("PopulationGroupDayTrips `activities` argument should contain an `OtherActivity`.")

        if not any(isinstance(a, HomeActivity) for a in activities):
            raise ValueError("PopulationGroupDayTrips `activities` argument should contain a `HomeActivity`.")

        return activities

    def _prepare_modes(self, modes: list[TransportMode] | None) -> list[TransportMode]:
        """Check that transport mode inputs are present and usable."""
        if not modes:
            raise ValueError("PopulationGroupDayTrips needs at least one mode in `modes`.")

        for mode in modes:
            if not isinstance(mode, TransportMode):
                raise TypeError(
                    "PopulationGroupDayTrips modes argument should be a list of `TransportMode` "
                    f"instances, but received one object of class {type(mode)}."
                )

        return modes
