from enum import StrEnum
import logging
import warnings

from mobility.runtime.parameter_values import DEFAULT_SCENARIO
from mobility.countries import normalize_country_codes
from mobility.runtime.assets.input_hashing import hash_inputs
from mobility.runtime.assets.graph import effective_inputs_hash
from mobility.runtime.assets.context import current_bindings
from mobility.runtime.scenarios import Scenario, collect_parameter_value_changes, prepare_scenarios
from mobility.transport.costs.transport_costs import TransportCosts
from ..results.results import GroupDayTripsResultPlanner
from .parameters import GroupDayTripsParameters
from .coordinator import GroupDayTripsCoordinator
from .run import Run
from .pooled_run import PooledRunAsset
from mobility.activities import Activity, HomeActivity, OtherActivity
from mobility.surveys import SurveyPlanAssets
from mobility.surveys.mobility_survey import MobilitySurvey
from mobility.population import Population
from mobility.transport.modes.core.transport_mode import TransportMode


class DayType(StrEnum):
    """Day type supported by grouped day-trip runs."""

    WEEKDAY = "weekday"
    WEEKEND = "weekend"


def _shared_search_inputs_hash(scenario_inputs, activities, modes):
    """Identify all shared-search inputs that can change a member's state."""
    inputs = {
        "members": scenario_inputs,
        "activities": [activity.inputs for activity in activities],
        "modes": [mode.inputs for mode in modes],
    }
    versions = tuple((identity, tuple(effective_inputs_hash(cost) for cost in costs))
                     for identity, costs in scenario_inputs)
    if any(version != cost.inputs_hash
           for (_, costs), (_, hashes) in zip(scenario_inputs, versions)
           for cost, version in zip(costs, hashes)):
        inputs["cost_versions"] = versions
    return hash_inputs(inputs)


def _build_pooled_run(setup, parameters, day_type, scenarios, replication):
    """Build all expanded scenario members sharing one seed."""
    expanded_scenarios_identity = tuple(scenario.computational_identity() for scenario in scenarios)
    costs = setup._coordinator._bound_costs
    if costs is None:
        modes = [mode.bind_for_execution() if hasattr(mode, "bind_for_execution") else mode
                 for mode in setup.modes]
        costs = setup._transport_costs if all(a is b for a, b in zip(modes, setup.modes)) else TransportCosts(modes)
    else:
        modes = costs.modes
    bindings = current_bindings.get()
    schedules = bindings.get(("group_day_trips_cost_schedules", id(setup))) if bindings is not None else None
    if schedules is None:
        schedules = setup._coordinator.select_cost_schedules(costs)
        if bindings is not None:
            bindings[("group_day_trips_cost_schedules", id(setup))] = schedules

    scenario_inputs = [(scenario, schedules[scenario.scenario_id])
                       for scenario in scenarios]
    shared_key = ("group_day_trips_shared_search_hash", id(setup))
    shared_search_inputs_hash = bindings.get(shared_key) if bindings is not None else None
    if shared_search_inputs_hash is None:
        shared_search_inputs_hash = _shared_search_inputs_hash(
            tuple((scenario.computational_identity(), costs)
                  for scenario, costs in scenario_inputs),
            setup.activities, modes,
        )
        if bindings is not None:
            bindings[shared_key] = shared_search_inputs_hash
    checkpoint_search_hashes = None
    if parameters.outputs.checkpoint_each_step:
        key = ("group_day_trips_checkpoint_hashes", id(setup))
        checkpoint_search_hashes = bindings.get(key) if bindings is not None else None
        if checkpoint_search_hashes is None:
            prefix = hash_inputs({
                "version": 2,
                "members": expanded_scenarios_identity,
                "activities": [activity.inputs for activity in setup.activities],
            })
            checkpoint_search_hashes = {}
            for step in range(1, parameters.run.n_steps + 1):
                selected = [schedules[scenario.scenario_id][step - 1] for scenario in scenarios]
                prefix = hash_inputs({
                    "previous": prefix,
                    "costs": tuple((effective_inputs_hash(cost),
                                    tuple(effective_inputs_hash(mode) for mode in cost.modes))
                                   for cost in selected),
                })
                checkpoint_search_hashes[step] = prefix
            if bindings is not None:
                bindings[key] = checkpoint_search_hashes
    logging.info(
        "Pooled run | day_type=%s | scenarios=%s | replication=%s | seed=%s | steps=%s",
        day_type.value, [(item.name, item.sensitivity_case_id) for item in scenarios],
        replication, parameters.run.seed_for_replication(replication), parameters.run.n_steps,
    )
    selected_surveys = setup._prepare_surveys(setup.population, setup.surveys)
    survey_assets = SurveyPlanAssets(surveys=selected_surveys, activities=setup.activities, modes=modes)
    runs = {}
    for scenario, _ in scenario_inputs:
        run = Run(
            population=setup.population, transport_costs=costs, activities=setup.activities,
            modes=modes, surveys=selected_surveys, survey_plan_assets=survey_assets,
            parameters=parameters.with_replication(replication), is_weekday=day_type is DayType.WEEKDAY,
            enabled=True, scenario=scenario,
            replication=replication, expanded_scenarios_identity=expanded_scenarios_identity,
            shared_search_inputs_hash=shared_search_inputs_hash,
            checkpoint_search_hashes=checkpoint_search_hashes,
            iteration_cost_schedule=schedules[scenario.scenario_id],
        )
        runs[scenario.scenario_id] = run
    pooled_run = PooledRunAsset(runs)
    for run in runs.values():
        run.pooled_run = pooled_run
    return pooled_run


class PopulationGroupDayTrips:
    """Configure the inputs and scenarios for grouped day trips."""

    def __init__(
        self,
        population: Population,
        modes: list[TransportMode] | None = None,
        activities: list[Activity] | None = None,
        surveys: list[MobilitySurvey] | None = None,
        parameters: GroupDayTripsParameters | None = None,
        scenarios: list[Scenario] | None = None,
        *,
        day_type: str = "weekday",
    ):
        """Create a grouped day-trips simulation setup.

        The setup checks required model inputs. Expanded scenarios share work
        within each replication. Declare outputs separately and compute them
        together with ``mobility.batch(...)``.

        Args:
            population: Population object containing demand groups and transport
                zones.
            modes: Available transport modes. Must contain at least one
                `TransportMode`.
            activities: Activities used to build and spatialize schedules.
                Must contain at least one `Activity` and include `HomeActivity`
                and `OtherActivity`.
            surveys: Mobility surveys providing empirical activity programs. Must
                contain exactly one `MobilitySurvey` for each population country.
            parameters: Grouped day-trip settings. If omitted, default settings
                are used.
            scenarios: The scenarios to simulate together. Omitting them selects
                the default scenario.
            day_type: The type of day to simulate; defaults to weekdays.

        Raises:
            ValueError: If modes, activities, or surveys are empty, or if required
                activities are missing.
            TypeError: If any element of modes, activities, or surveys has an
                incorrect type.
        """
        self.population = population
        self.surveys = self._validate_surveys(surveys)
        self.modes = self._prepare_modes(modes)
        self._transport_costs_asset = None
        self.activities = self._prepare_activities(activities)
        self.parameters = self._prepare_parameters(parameters)
        scenarios, expanded_scenarios = self._prepare_scenarios(
            scenarios, self.modes, self.activities, self.parameters
        )

        self.day_type = DayType(day_type)
        self._planner = GroupDayTripsResultPlanner(
            run=self._run_for_scenario, day_type=self.day_type.value,
            expanded_scenarios=expanded_scenarios,
            n_replications=self.parameters.run.n_replications,
        )
        # Keep disabled declarations available for validation and reporting.
        self._planner.scenario_definitions = {item.name: item for item in scenarios}
        self._planner.parameters = self.parameters
        self._planner.model = self
        self._planner.population = self.population
        self._coordinator = GroupDayTripsCoordinator(self, _build_pooled_run, DayType)
        self._planner._coordinator = self._coordinator

    @property
    def expanded_scenarios(self):
        return self._planner.expanded_scenarios

    @property
    def scenario_definitions(self):
        return self._planner.scenario_definitions

    @property
    def scenarios(self):
        return self._planner.scenarios

    @property
    def sensitivity_cases(self):
        return self._planner.sensitivity_cases

    @property
    def n_replications(self):
        return self._planner.n_replications

    @property
    def replications(self):
        return self._planner.replications

    @property
    def _metric_builder(self):
        return self._planner._metric_builder

    @property
    def _table_builder(self):
        return self._planner._table_builder

    @property
    def _transport_costs(self):
        """Share the configured free-flow inputs with standalone outputs."""
        if self._transport_costs_asset is None:
            self._transport_costs_asset = TransportCosts(self.modes)
        return self._transport_costs_asset

    def _validate_model_scope(self):
        self._coordinator.validate()

    def _validated_model_scope(self):
        return self._coordinator.validated()

    @property
    def run_contexts(self):
        return self._coordinator.run_contexts

    @property
    def surveys(self):
        """Surveys declared for the population."""
        return self._surveys

    @surveys.setter
    def surveys(self, value):
        self._surveys = value

    def _run_for_scenario(self, day_type, *, scenario=None, replication=0):
        return self._coordinator.run_for_scenario(
            day_type, scenario=scenario, replication=replication
        )

    def remove(self):
        """Remove restart checkpoints belonging to these pooled runs."""
        self._coordinator.remove()

    @staticmethod
    def _validate_surveys(surveys: list[MobilitySurvey] | None) -> list[MobilitySurvey]:
        """Check declarations without resolving the population study area."""
        if not surveys:
            raise ValueError("PopulationGroupDayTrips needs at least one survey in `surveys`.")
        for survey in surveys:
            if not isinstance(survey, MobilitySurvey):
                raise TypeError(
                    "PopulationGroupDayTrips surveys argument should be a list of `MobilitySurvey` "
                    f"instances, but received one object of class {type(survey)}."
                )
        return list(surveys)

    def _prepare_surveys(self, population: Population, surveys: list[MobilitySurvey]) -> list[MobilitySurvey]:
        """Select survey countries after the study-area inputs are resolved."""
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
        for country in sorted(population_countries):
            country_surveys = [survey for survey in surveys if survey.inputs["parameters"].country == country]
            if len(country_surveys) > 1:
                names = ", ".join(survey.inputs["parameters"].survey_name for survey in country_surveys)
                raise ValueError(
                    f"PopulationGroupDayTrips received multiple surveys for country {country}: {names}. "
                    "Provide exactly one survey for each population country."
                )
        unused_countries = sorted(survey_countries - population_countries)
        if unused_countries:
            warnings.warn(
                "Some provided surveys will not be used because their countries are absent from the population: "
                + ", ".join(unused_countries) + ".",
                stacklevel=2,
            )
        return [survey for survey in surveys if survey.inputs["parameters"].country in population_countries]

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

    def _prepare_scenarios(self, scenarios, modes, activities, parameters):
        inputs = {"modes": modes, "activities": activities, "parameters": parameters}
        scenarios, variants = prepare_scenarios(scenarios, inputs)
        enabled = {scenario.name for scenario in scenarios if scenario.enabled}
        for change in collect_parameter_value_changes(inputs):
            for name in enabled:
                points = change.iteration_points_by_scenario.get(name, ())
                unreachable = [step for step in points if step > parameters.run.n_steps]
                if unreachable:
                    warnings.warn(
                        f"Scenario {name!r} changes {change.path} at steps {unreachable}, "
                        f"after the final simulation step {parameters.run.n_steps}.",
                        stacklevel=2,
                    )
        return scenarios, variants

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
